package engine

import (
	"context"
	"fmt"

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
	// dropped counts the changes each table's contract dropped, for the
	// log.
	dropped map[string]int
	// locations is where each contracted table is stored, for seeding.
	locations map[string]string
	// read reads a table's committed rows. The runner sets it; it is nil
	// in a test that builds the audit on its own.
	read func(context.Context, string) (*row.Schema, zset.Batch[row.Row], error)
}

// newContractAudit returns the audit for prog, or nil when no table of the
// pipeline declares a contract. A pipeline without contracts runs exactly
// as it did before contracts existed, down to the absence of this object.
func newContractAudit(prog *program) *contractAudit {
	if prog == nil || !prog.dynamic {
		return nil
	}
	audit := &contractAudit{contracts: map[string]*plan.Contract{}, guards: map[string]*plan.KeyGuard{},
		ingest: map[string][]string{}, seeded: map[string]bool{}, dropped: map[string]int{},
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
		return contractFailure(violations)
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
// mode. FAIL refuses the epoch. DROP leaves the row out of the table.
// QUARANTINE leaves it out and writes it to the table's quarantine table,
// with the part of the promise it broke.
func (audit *contractAudit) Audit(ctx context.Context, staged *Staged) error {
	if audit == nil {
		return nil
	}
	contract := audit.contracts[staged.Table]
	if contract == nil || staged.Schema == nil {
		return nil // no contract, or a typed table, whose rows have no columns
	}
	if err := audit.seed(ctx, staged.Table); err != nil {
		return permanent(err)
	}
	_, violations := contract.CheckRows(staged.Table, staged.Schema, staged.Rows)
	// The rows that would commit: everything no violation named, which is
	// everything when the contract fails the epoch instead.
	kept := staged.Rows
	if len(violations) > 0 && contract.Mode != plan.ContractFail {
		kept = violations.Keep(staged.Rows)
	}
	guard := audit.guards[staged.Table]
	if guard != nil {
		// The key is checked against the rows that would commit, so that
		// a row the contract already took out cannot break it.
		keyViolations, err := guard.Check(staged.Schema, kept)
		if err != nil {
			return permanent(err)
		}
		violations = append(violations, keyViolations...)
	}
	if len(violations) > 0 {
		// A violation of the batch rather than of one row - a key
		// duplicated across rows, a schema that does not match - fails
		// whatever the mode: no single row is the one at fault.
		if contract.Mode == plan.ContractFail || violations.WholeBatch() {
			return contractFailure(violations)
		}
		if contract.Mode == plan.ContractQuarantine {
			if err := audit.quarantine(staged, violations); err != nil {
				return err
			}
		}
		audit.dropped[staged.Table] += len(staged.Rows) - len(kept)
		staged.Keep(kept)
	}
	if guard != nil {
		// Fold the kept rows in. A refusal above returned already, and a
		// refusal by any other table's rules fails the pipeline, which
		// rebuilds the guard from the committed table when it runs again.
		if err := guard.Commit(staged.Schema, kept); err != nil {
			return permanent(err)
		}
	}
	return nil
}

// quarantine sends every change that broke the promise to the table's
// quarantine table, naming the columns it broke.
//
// The quarantine table stores a row as it entered the table, so a contract
// may only quarantine where the rows it checked have that same shape. For
// an AUTO CDC table they differ - the rows entering it are change events,
// the rows it holds are the stored ones - and the epoch is refused rather
// than a row written under the wrong schema.
func (audit *contractAudit) quarantine(staged *Staged, violations plan.Violations) error {
	if staged.heldSchema != nil && !staged.Schema.Equal(staged.heldSchema) {
		return permanent(withKind(ErrorKindContract, fmt.Errorf(
			"table %s: ON VIOLATION QUARANTINE cannot be used here: the rows this table stores do not have "+
				"the shape of the rows entering it, which is what its quarantine table holds. Use FAIL or DROP",
			staged.Table)))
	}
	rules := violations.Rules()
	for index, change := range staged.Rows {
		if broken := rules[index]; len(broken) > 0 {
			staged.Hold(change.Row, change.Weight, broken...)
		}
	}
	return nil
}

// dropCounts returns how many changes each table's contract dropped, and
// forgets them.
func (audit *contractAudit) dropCounts() map[string]int {
	if audit == nil || len(audit.dropped) == 0 {
		return nil
	}
	out := audit.dropped
	audit.dropped = map[string]int{}
	return out
}

// seed folds a table's committed rows into its key guard. It runs once per
// table, before the first epoch that could break the key, so that a
// duplicate a later change creates is caught against everything the table
// already holds, not only against the epoch in hand.
//
// A table whose contract declares no key has no guard and is never read.
func (audit *contractAudit) seed(ctx context.Context, name string) error {
	if audit.seeded[name] {
		return nil
	}
	guard := audit.guards[name]
	audit.seeded[name] = true
	if guard == nil || audit.read == nil {
		return nil
	}
	schema, rows, err := audit.read(ctx, audit.locations[name])
	if err != nil {
		return fmt.Errorf("contract: read table %s to check its declared key: %w", name, err)
	}
	return guard.Seed(schema, rows)
}

// forget drops what the guards learned from committed data, for a full
// refresh: the table is empty again, so every key is free again.
func (audit *contractAudit) forget() {
	if audit == nil {
		return
	}
	for _, guard := range audit.guards {
		guard.Reset()
	}
	clear(audit.seeded)
}

// keyed reports whether any contract declares keys, so the runner only
// pays for seeding when a key is actually declared.
func (audit *contractAudit) keyed() bool { return audit != nil && len(audit.guards) > 0 }

// contractFailure wraps the violations as the error that stops the epoch.
// It is permanent: replaying the same data gives the same violation, so a
// retry would only repeat it.
func contractFailure(violations plan.Violations) error {
	return permanent(orKind(ErrorKindContract, violations.Err()))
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
		if info.Contract == nil {
			_, found, err := store.ReadContracts(ctx, lineage.TableRef(runner.def.name, info.Name))
			if err == nil && !found {
				continue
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
// and keeps the ones that fail for the next epoch.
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
