package engine

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/uhstray-io/stream/internal/dataflow"
	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/zset"
)

// Write, audit, publish.
//
// An epoch is a transaction. The graph computes the epoch's output, the
// audit inspects that output, and only then is anything written: the table
// versions, the extra sinks, the operator state and last of all the commit
// record, which is what marks the epoch done.
//
// The audit runs between the two. It is the single point where a rule may
// refuse an epoch:
//
//   - the table-level gates declared on each table (stream.Gate, SQL GATE);
//   - any Auditor the engine was given (engine.Audit), which is how other
//     declared guarantees - a contract on a table's output, a budget - stop
//     an epoch without building a second commit path.
//
// A refusal is not retried. A gate measures the epoch's own output, so the
// same input gives the same answer however many times it runs; retrying
// would only hide the reason. The pipeline fails with the rule that
// refused it, no table version and no commits/<epoch>.json are written,
// and the offsets stay where they were, so fixing the rule or the data and
// running again reads the same input.
//
// Rows an expectation held back (stream.Quarantine) are written to the
// table's quarantine table in the same epoch, before the table's own
// commit, so that a reader never sees the rows that were let through
// without the rows that were kept out.

// Staged is one table's output of an epoch, as it stands before anything
// of the epoch is written. An Auditor sees it and may refuse the epoch by
// returning an error, or hold rows back by calling Hold.
type Staged struct {
	// Pipeline, Table and Epoch say what this is.
	Pipeline string
	Table    string
	Epoch    uint64
	// Kind is the table kind: streaming_table, materialized_view,
	// auto_cdc or auto_cdc_history.
	Kind string
	// Schema is the schema of the rows. It is nil for a typed pipeline,
	// whose rows are Go values and not row.Row.
	Schema *row.Schema
	// Expectations and Gates are what the table's own declared rules
	// measured in this epoch.
	Expectations []ExpectationEvent
	Gates        []GateEvent

	// rows is the delta the epoch computed for the table: the changes it
	// would commit. It is nil for a typed pipeline, and for an epoch read
	// in pieces, whose delta is in parts.
	rows  zset.Batch[row.Row]
	parts *splitTable
	// failed is why a delta in parts could not be read or written. That
	// is not a verdict on the data, so the epoch may be tried again.
	failed error

	// gated is the table's node, for its gates; nil for a typed table.
	gated *dataflow.RowTable

	// held are the rows kept out of the table, from the table's own
	// Quarantine expectations and from Hold. In an epoch read in pieces
	// they are only those not yet staged.
	held []QuarantineRow
	// heldSchema is the schema the held rows are read against: the schema
	// of the rows entering the table, which for an AUTO CDC table is the
	// change events and not the stored rows.
	heldSchema *row.Schema
	// kept says that an auditor left rows out with Filter, so that the epoch
	// commits what the audit left rather than what the graph computed.
	kept bool
}

// QuarantineRow is one row an epoch kept out of a table, with the names of
// the rules it broke.
type QuarantineRow struct {
	// Row is the row as it entered the table.
	Row row.Row
	// Weight is how many copies of it were kept out. It is negative when the
	// table took back a row that a rule had kept out before.
	Weight int64
	// Rules names every rule the row broke, in the order they were
	// declared.
	Rules []string

	// origin is the record the row was read from, if it is one.
	origin dataflow.Origin
}

// Each calls visit with the delta the epoch computed for the table: the
// changes it would commit. It calls it once with all of them, unless the
// epoch read more than memory holds; then the delta is given in parts, one
// after another. A rule about the epoch as a whole therefore adds up what
// it sees, and decides when Each returns. A delta with no changes, and the
// table of a typed pipeline, give no call.
//
// The batch may not be changed or kept after visit returns.
func (staged *Staged) Each(ctx context.Context, visit func(rows zset.Batch[row.Row]) error) error {
	return staged.Filter(ctx, func(rows zset.Batch[row.Row]) (zset.Batch[row.Row], error) { return rows, visit(rows) })
}

// recomputed reports whether the epoch computes the whole table again, so
// that its delta is only the difference with what the table holds.
func (staged *Staged) recomputed() bool {
	return staged.parts != nil && staged.parts.epoch.recomputes(staged.parts)
}

// eachHeld calls visit with the rows the table holds once the epoch is
// committed, a part at a time. It is for a table that is recomputed.
func (staged *Staged) eachHeld(ctx context.Context, visit func(schema *row.Schema, rows zset.Batch[row.Row]) error) error {
	var refused error
	err := staged.parts.rows.contents(ctx, recomputeChunk, func(schema *row.Schema, rows zset.Batch[row.Row]) error {
		refused = visit(schema, rows)
		return refused
	})
	if refused == nil {
		staged.failed = err
	}
	return err
}

// Filter is Each for an auditor that keeps rows out of the table: the table
// commits the rows visit returns, which must be the batch it was given or
// a new one with some of its changes left out. It is how an auditor acts on
// what it holds: Hold writes a row to the quarantine table, and Filter is
// what takes it out of the table itself.
func (staged *Staged) Filter(ctx context.Context, visit func(rows zset.Batch[row.Row]) (kept zset.Batch[row.Row], err error)) error {
	if staged.parts != nil {
		var refused error
		err := staged.parts.rows.review(ctx, func(rows zset.Batch[row.Row]) (kept zset.Batch[row.Row], err error) {
			if kept, refused = visit(rows); refused != nil {
				return nil, refused
			}
			return kept, staged.flushHeld(ctx)
		})
		if refused == nil {
			staged.failed = err
		}
		return err
	}
	if len(staged.rows) == 0 {
		return nil
	}
	kept, err := visit(staged.rows)
	if err != nil {
		return err
	}
	if len(kept) != len(staged.rows) {
		staged.rows, staged.kept = kept, true
	}
	return nil
}

// Hold writes a row to the table's quarantine table with the epoch. It is
// how an Auditor quarantines a row of its own; rules is why.
//
// Hold does not take the row out of the table: an auditor that holds a row
// it was shown by Filter leaves it out of what it returns. The engine's
// own Quarantine expectations do both before the audit runs.
//
// The quarantine table says where a row was read from only for rows a rule
// of the table itself held back. An auditor sees what the table would
// store, which does not say, so the source columns of its rows are NULL.
func (staged *Staged) Hold(held row.Row, weight int64, rules ...string) {
	staged.held = append(staged.held, QuarantineRow{Row: held, Weight: weight, Rules: rules})
}

// flushHeld stages the held rows of an epoch read in pieces, so that they
// are not all in memory at once.
func (staged *Staged) flushHeld(ctx context.Context) error {
	if staged.parts == nil || len(staged.held) == 0 {
		return nil
	}
	held := staged.held
	staged.held = nil
	return staged.parts.hold(ctx, held)
}

// changes is how many changes the table would commit.
func (staged *Staged) changes() int {
	if staged.parts != nil {
		changes, _, _ := staged.parts.rows.counts()
		return changes
	}
	return len(staged.rows)
}

// heldWeight is how many added rows are kept out of the table.
func (staged *Staged) heldWeight() int64 {
	total := weightAdded(staged.held)
	if staged.parts != nil {
		total += staged.parts.heldWeight
	}
	return total
}

// weightAdded is how many rows were held back, not counting those that the
// table took back.
func weightAdded(held []QuarantineRow) int64 {
	var total int64
	for _, one := range held {
		total += max(one.Weight, 0)
	}
	return total
}

// delta returns what the table should commit: the delta the graph computed,
// unless an auditor left part of it out.
func (staged *Staged) delta(computed any) any {
	if staged == nil || !staged.kept {
		return computed
	}
	return dataflow.RowBatch{Schema: staged.Schema, Rows: staged.rows}
}

// An Auditor inspects an epoch's staged output before any of it is
// committed. It runs once per table per epoch, after the graph has run and
// before the first byte of the epoch is written.
//
// A non-nil error refuses the epoch: no table version and no commit record
// are written, the offsets stay where they were, and the pipeline fails
// with that error without retrying. Return a *dataflow.GateError to report
// a named rule.
//
// Audit must not depend on wall-clock time, on the size of the epoch or on
// the number of cores: two runs over the same input must decide the same
// way.
type Auditor interface {
	// Name identifies the auditor in errors and in the event log.
	Name() string
	// Audit inspects one table's staged output.
	Audit(ctx context.Context, staged *Staged) error
}

// Audit adds auditors that run on every table of every pipeline, after the
// declared gates of the table itself. They run in the order they are
// given.
func Audit(auditors ...Auditor) Option {
	return func(cfg *config) { cfg.auditors = append(cfg.auditors, auditors...) }
}

// auditEpoch runs the audit over every table of the epoch. It returns one
// TableEvent per table, holding what each table's rules measured and the
// rows it held back, and an error if any rule refused the epoch.
//
// It is called from commitTables before any writer is touched, so a
// refusal leaves the epoch with nothing written at all.
func (run *runner) auditEpoch(ctx context.Context, epoch uint64, tables []dataflow.Table, out func(dataflow.Table) any) ([]*Staged, error) {
	staged := make([]*Staged, len(tables))
	for i, table := range tables {
		staged[i] = run.stage(epoch, table, out(table))
	}
	return staged, run.auditAll(ctx, staged)
}

// auditAll runs the audit over every table of an epoch, however it was
// computed. Every refusal is reported, not just the first: a reader of the
// failure wants to fix the epoch once.
//
// A refusal is about the data and is not retried. Failing to read what the
// epoch staged is not a refusal, and may be.
func (run *runner) auditAll(ctx context.Context, staged []*Staged) error {
	var refusals []error
	for _, one := range staged {
		err := auditOne(ctx, one, run.auditors())
		if one.failed != nil {
			return withKind(ErrorKindTable, fmt.Errorf("table %s: audit: %w", one.Table, one.failed))
		}
		if err != nil {
			refusals = append(refusals, &tableFailure{table: one.Table, err: err})
		}
	}
	if len(refusals) == 0 {
		return nil
	}
	return permanent(withKind(ErrorKindGate, joinErrors(refusals)))
}

// auditors returns the auditors of this run: the declared data contracts
// of the pipeline itself, which are a promise the table makes about its
// own output, and then whatever the engine was given.
func (run *runner) auditors() []Auditor {
	if run.contracts == nil {
		return run.e.cfg.auditors
	}
	return append([]Auditor{run.contracts}, run.e.cfg.auditors...)
}

// audits reports whether anything but the named table's own gates looks at
// its rows before they commit.
func (run *runner) audits(name string) bool {
	return len(run.e.cfg.auditors) > 0 || run.contracts.audits(name)
}

// stage collects one table's output and what its own rules measured.
func (run *runner) stage(epoch uint64, table dataflow.Table, delta any) *Staged {
	staged := run.measured(epoch, table)
	if batch, ok := delta.(dataflow.RowBatch); ok {
		staged.Schema, staged.rows = batch.Schema, batch.Rows
	}
	staged.held = quarantinedRows(table)
	return staged
}

// measured returns what a table's own rules measured over the epoch.
func (run *runner) measured(epoch uint64, table dataflow.Table) *Staged {
	staged := &Staged{Pipeline: run.def.name, Table: table.Name(), Epoch: epoch, Kind: table.TableKind().String(),
		heldSchema: inputSchemaOf(table)}
	for _, measured := range table.Expectations() {
		event := ExpectationEvent{Name: measured.Name, Policy: measured.Policy.String(), Passed: measured.Passed, Failed: measured.Failed}
		switch measured.Policy {
		case dataflow.Drop:
			event.Dropped = measured.Failed
		case dataflow.Quarantine:
			event.Quarantined = measured.Failed
		}
		staged.Expectations = append(staged.Expectations, event)
	}
	staged.Gates = nodeGateEvents(table)
	if gated, ok := table.(*dataflow.RowTable); ok && gated.Gated() {
		staged.gated = gated
	}
	return staged
}

// inputSchemaOf is the schema of the rows entering a table, nil for a
// typed one.
func inputSchemaOf(table dataflow.Table) *row.Schema {
	if rowTable, ok := table.(*dataflow.RowTable); ok {
		return rowTable.InputSchema()
	}
	return nil
}

// quarantinedRows returns the rows the table's own expectations kept out in
// its latest Step.
func quarantinedRows(table dataflow.Table) []QuarantineRow {
	var kept []QuarantineRow
	for _, held := range table.Quarantined() {
		stored, ok := held.Row.(row.Row)
		if !ok {
			continue // a typed table: its rows have no columns to store
		}
		kept = append(kept, QuarantineRow{Row: stored, Weight: held.Weight, Rules: held.Rules, origin: held.Origin})
	}
	return kept
}

// auditOne checks one table's declared gates and then runs the auditors.
// The gates go first: those the engine measures are measured, the rows a
// gate quarantines are taken out, and then a gate whose level fails the
// update refuses the epoch.
func auditOne(ctx context.Context, staged *Staged, auditors []Auditor) error {
	staged.measureSchemaGates()
	if err := staged.quarantineGates(ctx); err != nil {
		return err
	}
	if err := staged.refusingGate(); err != nil {
		return err
	}
	for _, auditor := range auditors {
		if err := auditor.Audit(ctx, staged); err != nil {
			return fmt.Errorf("audit %s: %w", auditor.Name(), err)
		}
	}
	// Rows held outside Filter are not staged yet.
	if err := staged.flushHeld(ctx); err != nil {
		staged.failed = err
		return err
	}
	return nil
}

// joinErrors returns one error that reads as a list. errors.Join would do,
// but its message puts each error on its own line, and a failure event is
// one line of JSON.
func joinErrors(errs []error) error {
	if len(errs) == 1 {
		return errs[0]
	}
	texts := make([]string, len(errs))
	for i, err := range errs {
		texts[i] = err.Error()
	}
	return fmt.Errorf("%s", strings.Join(texts, "; "))
}

// QuarantineName is the name of the quarantine table of the table named
// table: the table's own name with "_quarantine" after it.
func QuarantineName(table string) string { return table + "_quarantine" }

// QuarantineLocation is where the quarantine table of a table at location
// is stored: a sibling of the table, so that nothing that reads or
// maintains the table walks into it. Read it as any other table, for
// example with stream.ReadSnapshot. It returns "" for "".
func QuarantineLocation(location string) string {
	if location == "" {
		return ""
	}
	path, query, hasQuery := strings.Cut(location, "?")
	path = strings.TrimRight(path, "/") + "_quarantine"
	if hasQuery {
		return path + "?" + query
	}
	return path
}

// The columns a quarantine table puts in front of the row's own.
//
// The first names the rules the row broke, comma separated. The other three
// say which record the row was read from: the source by the name it was
// declared with, the file by its key under the source's location, and the
// byte of the file the record starts at, counted from 0. In JSON that is the
// start of the line, in CSV the first byte of the record. They are NULL for
// a row that is not one record of one file: one that a join, an aggregate or
// a DISTINCT made, one read from a stored table, and one an Auditor held.
//
// The epoch that held a row is not a column. It is recorded where the
// engine records every other epoch: the quarantine table commits once per
// epoch, so its own log names the epoch of every row it gained or lost, and
// the epoch's event carries the count and the version it wrote. Keeping the
// epoch in the row would make the table's contents depend on where the
// epoch boundaries fell, and a recompute by difference, which replays the
// whole history under the current rules, would rewrite every row of it.
// The source columns have no such trouble, because they are the same
// however the input was cut into epochs.
const (
	QuarantineRulesColumn  = "_rules"
	QuarantineSourceColumn = "_source"
	QuarantineFileColumn   = "_source_file"
	QuarantineOffsetColumn = "_source_offset"
)

// quarantineColumns are those columns, in order. Rows are stored by the
// position of their columns, so these are also the version of the layout:
// a table that starts with anything else is refused (isQuarantineLayout).
// A change to them must change a name or a kind.
var quarantineColumns = []row.Column{
	{Name: QuarantineRulesColumn, Kind: row.KindString},
	{Name: QuarantineSourceColumn, Kind: row.KindString, Nullable: true},
	{Name: QuarantineFileColumn, Kind: row.KindString, Nullable: true},
	{Name: QuarantineOffsetColumn, Kind: row.KindInt, Nullable: true},
}

// isQuarantineLayout reports whether a stored quarantine table has the
// columns this version puts in front.
func isQuarantineLayout(stored *row.Schema) bool {
	if stored.Len() < len(quarantineColumns) {
		return false
	}
	for position, column := range quarantineColumns {
		if found := stored.Column(position); found.Name != column.Name || found.Kind != column.Kind {
			return false
		}
	}
	return true
}

// quarantineSchema returns the schema of the quarantine table of a table
// whose rows have schema in: the columns above, then the row's own columns
// unchanged.
func quarantineSchema(stored *row.Schema) (*row.Schema, error) {
	columns := slices.Clone(quarantineColumns)
	if stored != nil {
		for _, column := range stored.Columns() {
			if slices.ContainsFunc(quarantineColumns, func(added row.Column) bool { return added.Name == column.Name }) {
				return nil, fmt.Errorf("a table that quarantines rows may not have a column named %s, because its quarantine table adds one: rename it", column.Name)
			}
			// The full type: a DECIMAL needs its precision and scale, and an
			// array, struct or map its nested type, or the schema is invalid.
			copied := column
			copied.ID, copied.Nullable = 0, false
			columns = append(columns, copied)
		}
	}
	return row.NewSchema(columns...)
}

// quarantineBatch turns the rows a table held back into the changes its
// quarantine table stores. The order is the order the rows arrived, which
// depends on the data alone, so two runs over the same input write the
// same file.
func quarantineBatch(held []QuarantineRow) zset.Batch[row.Row] {
	batch := make(zset.Batch[row.Row], 0, len(held))
	for _, one := range held {
		values := make([]row.Value, 0, one.Row.Len()+len(quarantineColumns))
		values = append(values, row.String(strings.Join(one.Rules, ",")))
		if file := one.origin.File; file != nil {
			values = append(values, row.String(file.Source), row.String(file.Key), row.Int(one.origin.Offset))
		} else {
			values = append(values, row.Null(), row.Null(), row.Null())
		}
		for _, value := range one.Row.All() {
			values = append(values, value)
		}
		batch = append(batch, zset.Change[row.Row]{Row: row.Make(values...), Weight: one.Weight})
	}
	return batch
}
