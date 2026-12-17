package engine

import (
	"context"
	"fmt"
	"maps"
	"slices"

	"github.com/uhstray-io/stream/internal/catalog"
	"github.com/uhstray-io/stream/internal/dataflow"
	"github.com/uhstray-io/stream/lineage"
	"github.com/uhstray-io/stream/plan"
	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/table"
	"github.com/uhstray-io/stream/zset"
)

// contractAudit checks each contracted table's output against what it
// promises, before the epoch commits.
type contractAudit struct {
	// contracts holds the contract of each contracted table, by name.
	contracts map[string]*plan.Contract
	// guards holds the key guard of each table whose contract declares
	// keys. A table that declares none has no guard and pays nothing.
	guards map[string]*plan.KeyGuard
	// ingest maps a source name to the contracted tables that read it
	// directly, so that a source's data is checked as it is read.
	ingest map[string][]string
	// seeded records which guards have folded in the table's committed
	// rows. Seeding runs once, lazily, so a pipeline with no declared keys
	// never reads a table it would not otherwise read.
	seeded map[string]bool
	// newDataOnly are the tables with that refresh_policy. Their owner said
	// that the stored rows stay, so a contract is held to new rows only.
	newDataOnly map[string]bool
	// recorded are the tables whose contract the catalog had already when
	// the pipeline started. A run with nothing to do does not read them.
	recorded map[string]bool
	// locations is where each contracted table is stored, for seeding.
	locations map[string]string
	// read reads the rows the named table at location held before the
	// epoch being audited. The runner sets it; it is nil in a test that
	// builds the audit on its own.
	read func(ctx context.Context, name, location string) (*row.Schema, zset.Batch[row.Row], error)
}

// newContractAudit returns the audit for prog, or nil when no table of the
// pipeline declares a contract. A pipeline without contracts runs exactly
// as it did before contracts existed, down to the absence of this object.
func newContractAudit(prog *program) *contractAudit {
	if prog == nil || !prog.dynamic {
		return nil
	}
	audit := &contractAudit{contracts: map[string]*plan.Contract{}, guards: map[string]*plan.KeyGuard{},
		ingest: map[string][]string{}, seeded: map[string]bool{}, newDataOnly: map[string]bool{}, recorded: map[string]bool{},
		locations: map[string]string{}}
	byName := map[string]bool{}
	for _, table := range prog.tables {
		byName[table.Name] = true
	}
	for _, table := range prog.tables {
		if table.Contract == nil {
			continue
		}
		audit.contracts[table.Name] = table.Contract
		audit.locations[table.Name] = table.Location
		if plan.RefreshPolicy(table.Properties[plan.RefreshPolicyProperty]) == plan.RefreshNewDataOnly {
			audit.newDataOnly[table.Name] = true
		}
		if guard := plan.NewKeyGuard(table.Name, table.Contract); guard != nil {
			audit.guards[table.Name] = guard
		}
		for _, input := range table.Inputs {
			if !byName[input] { // not a pipeline table, so an external source
				audit.ingest[input] = append(audit.ingest[input], table.Name)
			}
		}
	}
	if len(audit.contracts) == 0 {
		return nil
	}
	return audit
}

// checkIngest checks a source's batch against the contracts of the tables
// that read it directly, as the data is read. It is the ingestion check:
// a missing required column, a bad type or an undeclared column never
// silently changes the table.
func (audit *contractAudit) checkIngest(source string, batch any) error {
	if audit == nil {
		return nil
	}
	tables := audit.ingest[source]
	if len(tables) == 0 {
		return nil
	}
	rows, ok := batch.(dataflow.RowBatch)
	if !ok || rows.Schema == nil {
		return nil
	}
	for _, name := range tables {
		contract := audit.contracts[name]
		violations := contract.CheckIngest(name+" <- "+source, rows.Schema)
		if len(violations) == 0 {
			continue
		}
		// Every mode stops here. The ingestion check is about the shape of
		// the data, not about single rows, so there is nothing to drop or
		// to quarantine: every row of the batch is equally wrong.
		return contractFailure(violations.Err())
	}
	return nil
}

// Name identifies the contract audit in errors and in the event log.
func (audit *contractAudit) Name() string { return "contract" }

// Audit checks one table's staged output against its contract, inside the
// data-quality gates' pre-commit hook: the epoch is computed and nothing
// of it is written, so a refusal leaves the offsets, the checkpoints and
// every table version where they were.
//
// What happens to a row that breaks the promise is the contract's failure
// mode. FAIL refuses the epoch here. A table that is recomputed is checked
// over all it will hold, so a new contract does not start over a row that
// breaks it. DROP and QUARANTINE never let the row into the table in the
// first place (plan.Program.NewGraph), so here they have nothing left to find.
//
// The declared keys are checked here in every mode. The first check of a run
// is about every row the table will hold, whatever the epoch changes. After it
// no two rows share a key, so the changes are enough.
//
// A table with new_data_only is checked over its changes only. It can hold
// rows that share a key, and an epoch may not make them more.
func (audit *contractAudit) Audit(ctx context.Context, staged *Staged) error {
	if staged.Schema == nil || !audit.audits(staged.Table) {
		return nil // a typed table, whose rows have no columns, or nothing to check
	}
	contract, guard := audit.contracts[staged.Table], audit.guards[staged.Table]
	// Each part is checked as it comes. The key and the verdict wait for the
	// end: it is the epoch that duplicates a key, not a part of it.
	var keys *plan.KeyEpoch
	var found plan.Violations
	var unnamed int
	check := func(schema *row.Schema, rows zset.Batch[row.Row]) error {
		if contract.Mode == plan.ContractFail {
			_, violations := contract.CheckRows(staged.Table, schema, rows)
			// A row that breaks the contract may leave.
			violations = slices.DeleteFunc(violations, func(one plan.Violation) bool { return one.Change >= 0 && rows[one.Change].Weight < 0 })
			if len(violations) > 0 {
				// The error names the first and counts the rest.
				if len(found) == 0 {
					found, violations = violations[:1:1], violations[1:]
				}
				unnamed += len(violations)
			}
		}
		return permanent(keys.Add(schema, rows))
	}
	var err error
	stored := audit.newDataOnly[staged.Table] // whether rows that share a key may be there
	first := !stored && !audit.seeded[staged.Table]
	if staged.recomputed() && !stored {
		// The contract may be new, and the rows it is about unchanged. So it
		// is the whole table that has to keep it, not only the difference.
		guard.Reset()
		delete(audit.seeded, staged.Table)
		keys = guard.Epoch()
		err = staged.eachHeld(ctx, check)
	} else {
		if err := audit.seed(ctx, staged.Table, staged.Schema); err != nil {
			return permanent(err)
		}
		keys = guard.Epoch()
		err = staged.Each(ctx, func(rows zset.Batch[row.Row]) error { return check(staged.Schema, rows) })
	}
	if err != nil {
		return err
	}
	// A key duplicated across rows fails whatever the mode: no single row
	// is the one at fault.
	found = append(found, keys.Violations()...)
	if len(found) > 0 {
		return contractFailure(found.ErrWith(unnamed))
	}
	if first {
		if shared := keys.Shared(); len(shared) > 0 {
			return contractFailure(storedKeyError(shared))
		}
	}
	// Fold the rows in. A refusal above returned already. An epoch that
	// fails after this has its guards read again (see forget).
	keys.Commit()
	audit.seeded[staged.Table] = true
	return nil
}

// audits reports whether the named table's contract has something to check
// in what an epoch would commit.
func (audit *contractAudit) audits(name string) bool {
	if audit == nil || audit.contracts[name] == nil {
		return false
	}
	return audit.contracts[name].Mode == plan.ContractFail || audit.guards[name] != nil
}

// seed folds a table's committed rows into its key guard. It runs once per
// table, before the first epoch that could break the key, so that a
// duplicate a later change creates is caught against everything the table
// already holds, not only against the epoch in hand.
//
// A table whose contract declares no key has no guard and is never read.
// bound is the schema of the epoch's rows, nil if it has none.
func (audit *contractAudit) seed(ctx context.Context, name string, bound *row.Schema) error {
	if audit.seeded[name] {
		return nil
	}
	guard := audit.guards[name]
	audit.seeded[name] = true
	if guard == nil || audit.read == nil {
		return nil
	}
	schema, rows, err := audit.read(ctx, name, audit.locations[name])
	if err != nil {
		return fmt.Errorf("contract: read table %s to check its declared key: %w", name, err)
	}
	// A whole number that the epoch makes a float is the same key as before.
	stored := grown(dataflow.RowBatch{Schema: schema, Rows: rows}, bound)
	return guard.Seed(stored.Schema, stored.Rows)
}

// unchecked reports whether the stored rows of a table still have to be
// checked for rows that share a declared key, before the catalog may say that
// the table is under its contract.
func (audit *contractAudit) unchecked(name string) bool {
	return audit != nil && audit.guards[name] != nil && !audit.newDataOnly[name] && !audit.recorded[name] && !audit.seeded[name]
}

// checkStored checks the declared keys of the stored rows in a run that has
// nothing else to do. A table whose contract the catalog has is not read: the
// next epoch of the pipeline checks it before it commits.
func (audit *contractAudit) checkStored(ctx context.Context) error {
	if audit == nil {
		return nil
	}
	for _, name := range slices.Sorted(maps.Keys(audit.guards)) {
		if !audit.unchecked(name) {
			continue
		}
		if err := audit.seed(ctx, name, nil); err != nil {
			audit.forget()
			return err
		}
		if shared := audit.guards[name].Epoch().Shared(); len(shared) > 0 {
			audit.forget()
			return contractFailure(fmt.Errorf("table %s: %w", name, storedKeyError(shared)))
		}
	}
	return nil
}

// storedKeyError says what to do about rows that shared a key before the epoch.
func storedKeyError(shared plan.Violations) error {
	return fmt.Errorf("%w. The table held such rows already. Nothing was written. Correct the source and run a full refresh, remove KEYS from the contract, "+
		"or set %s = %s on the table to keep its stored rows and check only new ones", shared.Err(), plan.RefreshPolicyProperty, plan.RefreshNewDataOnly)
}

// forget drops what the guards learned. An epoch that failed after its
// audit has been folded into them and never committed, so before it runs
// again they have to be read back from the tables.
func (audit *contractAudit) forget() {
	if audit == nil {
		return
	}
	for _, guard := range audit.guards {
		guard.Reset()
	}
	clear(audit.seeded)
}

// rowsBefore reads what the named table held before the epoch being run.
//
// A table can already hold that epoch: an attempt committed it and then
// failed before the pipeline's commit record. The epoch's rows must not be
// counted as rows it adds to, so the table is read as the epoch before left
// it. That is also what the delta of a recompute is the difference with
// (see table.Staged.Replace), whether the table is recomputed or kept.
func (runner *runner) rowsBefore(ctx context.Context, name, location string) (*row.Schema, zset.Batch[row.Row], error) {
	if writer := runner.writers[name]; writer != nil && runner.pending != nil {
		last, found, err := writer.LastEpoch(ctx)
		if err != nil {
			return nil, nil, err
		}
		if found && last >= runner.pending.Epoch {
			return runner.e.cfg.tables.snapshotAt(ctx, location, runner.def.name, name, runner.pending.Epoch-1)
		}
	}
	return runner.e.cfg.tables.snapshot(ctx, location)
}

// keyed reports whether any contract declares keys, so the runner only
// pays for seeding when a key is actually declared.
func (audit *contractAudit) keyed() bool { return audit != nil && len(audit.guards) > 0 }

// contractFailure marks what was violated as the error that stops the epoch.
// It is permanent: replaying the same data gives the same violation, so a
// retry would only repeat it.
func contractFailure(violated error) error {
	return permanent(orKind(ErrorKindContract, violated))
}

// contractNote is a contract that the catalog has still to be told about.
type contractNote struct {
	table *plan.TableInfo
	// after is the version the table had when the pipeline started under
	// this contract: the last one that is not under it.
	after int64
}

// recordContracts writes each table's contract version to the catalog,
// keyed by the table's lineage reference. It runs when the pipeline starts,
// so it never touches the epoch's commit path: a contract version is a note
// about what the table promises, not part of the data it commits.
//
// Recording is idempotent. A restart with the same contract writes
// nothing. A changed contract appends one version, with how it compares
// with the one before and the table version it took effect after, which is
// what joins a table version to its contract.
//
// A table that declares no contract is looked up too, at the cost of one
// small read: if it declared one before, the catalog must say when that
// stopped, or the versions written from now on would seem to be under it.
//
// A record that cannot be written stops nothing; writeContracts tries it
// again after each epoch. The error is for a table whose version cannot be
// read. No epoch could commit to it either, so the start is tried again.
func (runner *runner) recordContracts(ctx context.Context) error {
	if runner.prog == nil || !runner.prog.dynamic || runner.prog.storage == "" {
		return nil
	}
	store := catalog.Open(runner.prog.storage)
	var notes []contractNote
	for _, info := range runner.prog.tables {
		if declares := info.Contract != nil; !declares || runner.contracts.unchecked(info.Name) {
			history, found, err := store.ReadContracts(ctx, lineage.TableRef(runner.def.name, info.Name))
			if !declares && err == nil && !found {
				continue
			}
			if latest, some := history.Latest(); declares && err == nil && some && latest.ContractFingerprint == info.Contract.Fingerprint() {
				runner.contracts.recorded[info.Name] = true
			}
		}
		after, err := table.LatestVersion(ctx, info.Location)
		if err != nil {
			return fmt.Errorf("contract: read the version of table %s: %w", info.Name, err)
		}
		// A start inside a run that still has this to write: the versions
		// in between are under the contract too. A full refresh in between
		// numbers the table from the start again, which is lower still.
		for _, earlier := range runner.contractNotes {
			if earlier.table.Name == info.Name {
				after = min(after, earlier.after)
			}
		}
		notes = append(notes, contractNote{table: info, after: after})
	}
	runner.contractNotes = notes
	runner.writeContracts(ctx)
	return nil
}

// writeContracts writes the contract records that are still to be written,
// and keeps the ones that fail for the next epoch. A contract with keys waits
// until the stored rows have been checked for them.
//
// The catalog is a description of the lake, not part of its data. Failing
// to write it must never stop a pipeline that is otherwise sound.
func (runner *runner) writeContracts(ctx context.Context) {
	if len(runner.contractNotes) == 0 {
		return
	}
	store := catalog.Open(runner.prog.storage)
	var failed []contractNote
	for _, note := range runner.contractNotes {
		if runner.contracts.unchecked(note.table.Name) {
			failed = append(failed, note) // the check can still refuse it
			continue
		}
		ref := lineage.TableRef(runner.def.name, note.table.Name)
		record, wrote, err := store.RecordContract(ctx, ref, note.table.Contract, note.after)
		if err != nil {
			runner.log.Warn("contract: record the contract version in the catalog; the next epoch tries again",
				"pipeline", runner.def.name, "table", note.table.Name, "error", err)
			failed = append(failed, note)
			continue
		}
		if wrote {
			runner.log.Info("contract: recorded a new contract version",
				"pipeline", runner.def.name, "table", note.table.Name, "version", record.Version.String(),
				"compatibility", record.Compatibility, "changes", record.Changes)
		}
	}
	runner.contractNotes = failed
}
