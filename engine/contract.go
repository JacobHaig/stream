package engine

import (
	"context"
	"fmt"

	"github.com/uhstray-io/stream/internal/catalog"
	"github.com/uhstray-io/stream/internal/dataflow"
	"github.com/uhstray-io/stream/plan"
	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/table"
	"github.com/uhstray-io/stream/zset"
)

// preCommitAudit is the audit of one epoch, run after compute and before
// any table commits.
//
// The data-quality gates (issue #5) own the single audit hook that every
// pre-commit check will run through: stage, audit, commit. Contracts run
// through this interface until that hook lands, and it is deliberately the
// same shape, so moving contracts behind the gates' hook is a matter of
// calling audit from there instead of from the runner.
//
// An audit that refuses the epoch must leave nothing behind: the offsets,
// the checkpoints and the table versions all stay where they were, because
// the epoch is replayed.
type preCommitAudit interface {
	// audit is given each table's delta and returns the deltas to commit,
	// which may leave out rows the audit refuses. An error stops the epoch.
	audit(tables []dataflow.Table, delta func(dataflow.Table) any) (func(dataflow.Table) any, error)
	// committed runs once the epoch's tables have committed, so that state
	// which may only advance with the commit log advances with it. It is
	// given the commit events, and folds in only what actually committed:
	// a table whose commit was already done (a replay) is already counted.
	committed(tables []dataflow.Table, events []TableEvent, delta func(dataflow.Table) any) error
	// reset forgets everything the audit learned from committed data, for
	// a full refresh.
	reset()
}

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
}

// newContractAudit returns the audit for prog, or nil when no table of the
// pipeline declares a contract. A pipeline without contracts runs exactly
// as it did before contracts existed, down to the absence of this object.
func newContractAudit(prog *program) *contractAudit {
	if prog == nil || !prog.dynamic {
		return nil
	}
	audit := &contractAudit{contracts: map[string]*plan.Contract{}, guards: map[string]*plan.KeyGuard{},
		ingest: map[string][]string{}, seeded: map[string]bool{}, dropped: map[string]int{}}
	byName := map[string]bool{}
	for _, table := range prog.tables {
		byName[table.Name] = true
	}
	for _, table := range prog.tables {
		if table.Contract == nil {
			continue
		}
		audit.contracts[table.Name] = table.Contract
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

// audit checks every contracted table's delta. In ContractDrop mode the
// violating changes are left out of the delta that commits; in every other
// mode a violation stops the epoch before any table commits.
func (audit *contractAudit) audit(tables []dataflow.Table, delta func(dataflow.Table) any) (func(dataflow.Table) any, error) {
	if audit == nil {
		return delta, nil
	}
	kept := map[string]dataflow.RowBatch{}
	for _, table := range tables {
		contract := audit.contracts[table.Name()]
		if contract == nil {
			continue
		}
		batch, ok := delta(table).(dataflow.RowBatch)
		if !ok {
			continue // a typed table: contracts are declared on dynamic ones
		}
		rows, violations := contract.CheckRows(table.Name(), batch.Schema, batch.Rows)
		if guard := audit.guards[table.Name()]; guard != nil {
			keyViolations, err := guard.Check(batch.Schema, rows)
			if err != nil {
				return nil, permanent(err)
			}
			violations = append(violations, keyViolations...)
		}
		if len(violations) == 0 {
			continue
		}
		if contract.Mode != plan.ContractDrop {
			return nil, contractFailure(violations)
		}
		audit.dropped[table.Name()] += len(batch.Rows) - len(rows)
		kept[table.Name()] = dataflow.RowBatch{Schema: batch.Schema, Rows: rows}
	}
	if len(kept) == 0 {
		return delta, nil
	}
	return func(table dataflow.Table) any {
		if batch, ok := kept[table.Name()]; ok {
			return batch
		}
		return delta(table)
	}, nil
}

// committed folds the epoch's committed rows into the key guards, once the
// tables have committed. A guard may only advance with the commit log: a
// key that was counted for an epoch that never committed would reject the
// replay of that same epoch.
func (audit *contractAudit) committed(tables []dataflow.Table, events []TableEvent, delta func(dataflow.Table) any) error {
	if audit == nil {
		return nil
	}
	wrote := make(map[string]bool, len(events))
	for _, event := range events {
		wrote[event.Name] = event.Committed
	}
	for _, table := range tables {
		guard := audit.guards[table.Name()]
		if guard == nil || !wrote[table.Name()] {
			continue
		}
		batch, ok := delta(table).(dataflow.RowBatch)
		if !ok {
			continue
		}
		if err := guard.Commit(batch.Schema, batch.Rows); err != nil {
			return err
		}
	}
	return nil
}

// reset forgets the committed keys, for a full refresh: the table is empty
// again, so every key is free again.
func (audit *contractAudit) reset() {
	if audit == nil {
		return
	}
	for _, guard := range audit.guards {
		guard.Reset()
	}
	clear(audit.seeded)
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
func (audit *contractAudit) seed(ctx context.Context, read func(context.Context, string) (*row.Schema, zset.Batch[row.Row], error),
	name, location string) error {
	if audit == nil || audit.seeded[name] {
		return nil
	}
	guard := audit.guards[name]
	audit.seeded[name] = true
	if guard == nil {
		return nil
	}
	schema, rows, err := read(ctx, location)
	if err != nil {
		return fmt.Errorf("contract: read table %s to check its declared key: %w", name, err)
	}
	return guard.Seed(schema, rows)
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

// auditContracts seeds the key guards from the tables' committed rows,
// then runs the pre-commit audit. Seeding reads a table only when its
// contract declares keys, and only once per run.
func (runner *runner) auditContracts(ctx context.Context, delta func(dataflow.Table) any) (func(dataflow.Table) any, error) {
	if runner.contracts == nil {
		return delta, nil
	}
	if runner.contracts.keyed() {
		for _, table := range runner.g.Tables() {
			if err := runner.contracts.seed(ctx, runner.e.cfg.tables.snapshot, table.Name(), table.Location()); err != nil {
				return nil, permanent(err)
			}
		}
	}
	out, err := runner.contracts.audit(runner.g.Tables(), delta)
	if err != nil {
		return nil, err
	}
	for name, count := range runner.contracts.dropCounts() {
		if count > 0 {
			runner.log.Warn("contract: dropped rows that broke the contract",
				"pipeline", runner.def.name, "table", name, "rows", count)
		}
	}
	return out, nil
}

// recordContracts writes each contracted table's contract version to the
// catalog, beside the table itself. It runs when the pipeline starts, so
// it never touches the epoch's commit path: a contract version is a note
// about what the table promises, not part of the data it commits.
//
// Recording is idempotent. A restart with the same contract writes
// nothing, and a changed contract appends one version, with how it
// compares with the one before and the table version it took effect after.
//
// The lineage graph (issue #4) will key these records by a stable table
// identity; until then they are keyed by the pipeline, the table name and
// the contract's own fingerprint.
func (runner *runner) recordContracts(ctx context.Context) {
	if runner.contracts == nil || runner.prog == nil || runner.prog.storage == "" {
		return
	}
	store := catalog.Open(runner.prog.storage)
	for _, info := range runner.prog.tables {
		if info.Contract == nil {
			continue
		}
		record, wrote, err := store.RecordContract(ctx, runner.def.name, info.Name, info.Contract, runner.tableVersionOf(ctx, info))
		if err != nil {
			// The catalog is a description of the lake, not part of its
			// data. Failing to write it must never stop a pipeline that
			// is otherwise sound.
			runner.log.Warn("contract: record the contract version in the catalog",
				"pipeline", runner.def.name, "table", info.Name, "error", err)
			continue
		}
		if !wrote {
			continue
		}
		runner.log.Info("contract: recorded a new contract version",
			"pipeline", runner.def.name, "table", info.Name, "version", record.Version.String(),
			"compatibility", record.Compatibility, "changes", record.Changes)
	}
}

// tableVersionOf returns the table's current version, or -1 when it has
// none yet. The contract takes effect after it.
func (runner *runner) tableVersionOf(ctx context.Context, info *plan.TableInfo) int64 {
	commits, err := table.Log(ctx, info.Location)
	if err != nil || len(commits) == 0 {
		return -1
	}
	return commits[len(commits)-1].Version
}
