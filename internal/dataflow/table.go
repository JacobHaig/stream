package dataflow

import (
	"context"
	"errors"
	"fmt"
	"io"
	"iter"

	"github.com/uhstray-io/stream/zset"
)

// Policy is what a table does with a row that fails an expectation.
type Policy int

// The expectation policies, from the least a policy does about a failed
// row to the most. No number is stored anywhere: the event log, the
// fingerprints and the definitions name a policy by String.
const (
	// Warn keeps the row and counts it as failed.
	Warn Policy = iota + 1
	// Drop removes the row and counts it as failed.
	Drop
	// Quarantine removes the row, counts it as failed, and keeps it in
	// the table's quarantine table with the names of the rules it broke.
	Quarantine
	// Fail stops the epoch with an *ExpectationError.
	Fail
)

// String returns "warn", "drop", "quarantine" or "fail".
func (p Policy) String() string {
	switch p {
	case Warn:
		return "warn"
	case Drop:
		return "drop"
	case Quarantine:
		return "quarantine"
	case Fail:
		return "fail"
	}
	return fmt.Sprintf("Policy(%d)", int(p))
}

// Expectation is a named rule that the rows entering a table must follow.
type Expectation[T any] struct {
	Name   string
	Check  func(T) bool
	Policy Policy
}

// ExpectationResult counts the rows that passed and failed one expectation
// during one epoch. Rows are counted by weight, and only added rows
// (positive weights) are counted: a retraction of a row is not a new record.
// Drop applies to retractions too, so that a dropped row is never retracted.
type ExpectationResult struct {
	Name   string
	Policy Policy
	Passed int64
	Failed int64
}

// Quarantined is one row an epoch kept out of a table because it broke at
// least one rule whose policy is Quarantine, with the names of every rule
// it broke, in the order the rules were declared. The weight is negative
// when the input takes back a row that the same rules kept out before.
type Quarantined struct {
	Row    any
	Weight int64
	Rules  []string
	// Origin is where the row was read from, if that is known (see
	// Graph.TrackOrigins).
	Origin Origin

	input int // its position in the batch that entered the table
}

// ExpectationError is returned (wrapped) by Step when a row fails an
// expectation whose policy is Fail.
type ExpectationError struct {
	Table       string // table name
	Expectation string // expectation name
	Failed      int64  // number of failing rows in the epoch
	Row         any    // the first failing row
}

// Error implements error. It does not name the table: the graph already
// prefixes every node error with the node's label, which for a table node
// is "table <name>". Table stays on the struct for callers that use
// errors.As.
func (e *ExpectationError) Error() string {
	return fmt.Sprintf("expectation %s failed for %d row(s), first: %+v", e.Expectation, e.Failed, e.Row)
}

// ErrNotAppendOnly is returned (wrapped) by Step when a table whose input
// must be append-only (a streaming table or an AUTO CDC table) receives a
// change with a negative weight.
var ErrNotAppendOnly = errors.New("retraction in an append-only input")

// TableConfig holds the settings shared by all table nodes.
type TableConfig struct {
	Name     string // unique inside the pipeline
	Location string // resolved storage location, may be ""
	Sinks    []Sink // extra targets
}

// Stage is the per-table transformation between the input (after
// expectations) and the stored delta: identity for streaming tables and
// materialized views, AUTO CDC state for the CDC tables. Its methods are
// unexported; build one with SCD1Stage, SCD2Stage or Project.
type Stage[I, O any] interface {
	step(zset.Batch[I]) (zset.Batch[O], error)
	stateful() bool
	snapshot(io.Writer) error
	restore(io.Reader) error
	stateSize() int
	stateChanges() (updated, removed int64)
}

// TableNode is the node of a stored table. It applies the expectations to its
// input, checks the append-only rule, lets in the rows its Admission allows,
// runs its stage (identity or AUTO CDC),
// and outputs the table's delta. It implements Table.
type TableNode[I, O comparable] struct {
	nodeBase
	cfg        TableConfig
	kind       TableKind
	expects    []Expectation[I]
	appendOnly bool
	stage      Stage[I, O]
	gates      *gateState[O]
	last       []ExpectationResult
	dropped    int64 // rows the last epoch's Drop expectations kept out
	heldBack   int64 // rows the last epoch's Quarantine expectations kept out
	held       []Quarantined
	continues  bool // the next Step is a further part of the last one's epoch

	// Set by Graph.Admit, at most one of them: judgeEntering decides on the
	// rows the expectations let through, and judgeStored on what the stage
	// makes of them.
	judgeEntering func(zset.Batch[I]) (zset.Batch[I], map[int][]string)
	judgeStored   func(zset.Batch[O]) zset.Batch[O]
	// passedAt is the position in the input of each row the expectations
	// let through, for judgeEntering. It is nil when all of them were.
	passedAt []int
	// late, when it is set, says which rows came too late for the table's
	// watermark: they are held back under LateRule before any expectation
	// sees them (QuarantineLate).
	late func(I) bool
	// mark is the table's watermark on markColumn, nil when the table
	// declares none (KeepWatermark).
	mark       *Watermark
	markColumn string
}

// KeepWatermark says that the table declares a watermark on column, which
// mark holds. The engine records it with each commit of the table, so a
// pipeline that reads the table can bound its state with it (ADR-0041).
func (tableNode *TableNode[I, O]) KeepWatermark(column string, mark *Watermark) {
	tableNode.mark, tableNode.markColumn = mark, column
}

// Watermark returns the column and the value, in microseconds, of the
// table's watermark, and false when it declares none or has none yet.
func (tableNode *TableNode[I, O]) Watermark() (column string, micros int64, known bool) {
	if tableNode.mark == nil {
		return "", 0, false
	}
	micros, known = tableNode.mark.Load()
	return tableNode.markColumn, micros, known
}

// WatermarkKeeper is implemented by the table nodes whose table may
// declare a watermark: TableNode.Watermark.
type WatermarkKeeper interface {
	Watermark() (column string, micros int64, known bool)
}

// LateRule is the rule a row that came too late for its table's watermark
// is held back under, in the table's quarantine table.
const LateRule = "watermark"

// lateRules is the rules of a late row.
var lateRules = []string{LateRule}

// QuarantineLate makes the table hold back the rows late says came too
// late for its watermark, and write them to its quarantine table under
// LateRule. Such a row does not reach the expectations, as a late row the
// watermark drops does not. The watermark node must pass late rows on
// (WatermarkNode.PassLate).
func (tableNode *TableNode[I, O]) QuarantineLate(late func(I) bool) {
	tableNode.late = late
}

// HoldsLate reports whether the table holds back late rows.
func (tableNode *TableNode[I, O]) HoldsLate() bool { return tableNode.late != nil }

func newTable[I, O comparable](kind TableKind, cfg TableConfig, input NodeID, expects []Expectation[I], st Stage[I, O]) *TableNode[I, O] {
	return &TableNode[I, O]{
		nodeBase:   newBase("table "+cfg.Name, input),
		cfg:        cfg,
		kind:       kind,
		expects:    expects,
		appendOnly: kind != MaterializedView,
		stage:      st,
	}
}

// NewStreamingTable returns a streaming table node. Its input must be
// append-only; a negative weight fails the epoch with ErrNotAppendOnly.
func NewStreamingTable[T comparable](cfg TableConfig, input NodeID, expects []Expectation[T]) *TableNode[T, T] {
	return newTable(StreamingTable, cfg, input, expects, identity[T]{})
}

// NewMaterializedView returns a materialized view node. Its delta is
// consolidated.
func NewMaterializedView[T comparable](cfg TableConfig, input NodeID, expects []Expectation[T]) *TableNode[T, T] {
	return newTable(MaterializedView, cfg, input, expects, identity[T]{consolidate: true})
}

// Kind returns KindTable.
func (n *TableNode[I, O]) Kind() Kind { return KindTable }

// Name implements Table.
func (n *TableNode[I, O]) Name() string { return n.cfg.Name }

// TableKind implements Table.
func (n *TableNode[I, O]) TableKind() TableKind { return n.kind }

// Location implements Table.
func (n *TableNode[I, O]) Location() string { return n.cfg.Location }

// Sinks implements Table.
func (n *TableNode[I, O]) Sinks() []Sink { return n.cfg.Sinks }

// Expectations implements Table.
func (n *TableNode[I, O]) Expectations() []ExpectationResult { return n.last }

// Checks returns the table's expectations with the condition each one
// tests, in the order they were declared. A watcher uses them to say which
// rule kept a row out; the epoch's own path never calls it.
func (tableNode *TableNode[I, O]) Checks() []Expectation[I] { return tableNode.expects }

// DroppedRows is the added rows the last epoch's Drop expectations kept
// out of the table, counted once per row however many rules rejected it.
// Summing the rules' own Failed counts instead would count a row that
// broke two rules twice. A row a Quarantine rule kept out is counted by
// QuarantinedRows instead.
func (tableNode *TableNode[I, O]) DroppedRows() int64 { return tableNode.dropped }

// QuarantinedRows is the added rows the last epoch's Quarantine
// expectations kept out of the table, counted once per row.
func (tableNode *TableNode[I, O]) QuarantinedRows() int64 { return tableNode.heldBack }

// Quarantined implements Table: the rows the last epoch held back, and those
// it no longer does, in the order they arrived.
func (tableNode *TableNode[I, O]) Quarantined() []Quarantined { return tableNode.held }

// Gates implements Table: what each gate measured over the table the last
// epoch leaves behind.
func (tableNode *TableNode[I, O]) Gates() []GateResult {
	if tableNode.gates == nil {
		return nil
	}
	return tableNode.gates.measured()
}

// SetGates gives the table its table-level rules. It must be called before
// the node runs; the graph builder does it right after the node is made.
func (tableNode *TableNode[I, O]) SetGates(gates []Gate[O]) {
	tableNode.gates = newGateState(gates)
}

// Changes implements Table. It panics if delta is not a zset.Batch[O].
func (n *TableNode[I, O]) Changes(delta any) iter.Seq2[any, int64] {
	b, err := batchOf[O](delta)
	if err != nil {
		panic(fmt.Sprintf("table %s: %v", n.cfg.Name, err))
	}
	return func(yield func(any, int64) bool) {
		for _, c := range b {
			if !yield(c.Row, c.Weight) {
				return
			}
		}
	}
}

// Stateful implements Node. A table with gates is stateful even when its
// stage is not: the gates' running figures must be checkpointed with the
// epoch, so that a restart measures the table that the storage holds.
func (n *TableNode[I, O]) Stateful() bool { return n.stage.stateful() || n.gates != nil }

func (n *TableNode[I, O]) gateFigures() *gateState[O] { return n.gates }

func (n *TableNode[I, O]) stageStateful() bool { return n.stage.stateful() }

// StateSize implements StateSizer: the keys held by an AUTO CDC table,
// plus the keys the table's unique gates count.
func (n *TableNode[I, O]) StateSize() int { return n.stage.stateSize() + n.gates.keyCount() }

// StateChanges implements StateChanger: what the last Step did to the keys
// of an AUTO CDC table. A table with no state reports 0 and 0.
func (tableNode *TableNode[I, O]) StateChanges() (updated, removed int64) {
	return tableNode.stage.stateChanges()
}

// Snapshot implements Node. With gates, the running figures are written
// first, in this package's binary state format, and the stage's own
// snapshot follows it.
func (n *TableNode[I, O]) Snapshot(w io.Writer) error {
	if n.gates == nil {
		return n.stage.snapshot(w)
	}
	if err := writeGateState(w, n.gates); err != nil {
		return err
	}
	return n.stage.snapshot(w)
}

// Restore implements Node.
func (n *TableNode[I, O]) Restore(r io.Reader) error {
	if n.gates == nil {
		return n.stage.restore(r)
	}
	if err := readGateState(r, n.gates); err != nil {
		return err
	}
	return n.stage.restore(r)
}

// restoreGated runs restore with the number of gates the saved state has
// figures of, which the table has no use for any more. The gates it has now
// start with nothing.
func (n *TableNode[I, O]) restoreGated(saved int, restore func() error) error {
	gates := n.gates
	n.gates = newGateState(make([]Gate[O], saved))
	defer func() { n.gates = gates }()
	return restore()
}

// deltaStage is implemented by stages that can save the change of their
// state since it was last saved (see deltaNode). deltas returns nil when
// the stage cannot (its types have no binary codec).
type deltaStage interface {
	deltas() deltaNode
}

func (n *TableNode[I, O]) stageDeltas() deltaNode {
	if d, ok := n.stage.(deltaStage); ok {
		return d.deltas()
	}
	return nil
}

// canDelta is false for a table with gates: the gates' figures are part of
// the node's snapshot, and a delta of the stage alone would not carry them.
func (n *TableNode[I, O]) canDelta() bool                  { return n.gates == nil && n.stageDeltas() != nil }
func (n *TableNode[I, O]) snapshotDelta(w io.Writer) error { return n.stageDeltas().snapshotDelta(w) }
func (n *TableNode[I, O]) restoreDelta(r io.Reader) error  { return n.stageDeltas().restoreDelta(r) }
func (n *TableNode[I, O]) clearDelta() {
	if d := n.stageDeltas(); d != nil {
		d.clearDelta()
	}
}

// Step implements Node.
func (n *TableNode[I, O]) Step(_ context.Context, inputs []any) (any, error) {
	in, err := batchOf[I](inputs[0])
	if err != nil {
		return nil, err
	}
	n.held, n.passedAt = nil, nil
	in, err = n.expect(in)
	if err != nil {
		return nil, err
	}
	if n.appendOnly {
		for _, c := range in {
			if c.Weight < 0 {
				return nil, fmt.Errorf("%w: %s %s got weight %d for row %+v", ErrNotAppendOnly, n.kind, n.cfg.Name, c.Weight, c.Row)
			}
		}
	}
	out, err := n.stage.step(n.admit(in))
	if err != nil {
		return nil, err
	}
	if n.judgeStored != nil && len(out) > 0 {
		out = n.judgeStored(out)
	}
	if n.gates != nil {
		n.gates.apply(out)
	}
	return out, nil
}

// expect applies the expectations to in and records their counts.
func (n *TableNode[I, O]) expect(in zset.Batch[I]) (zset.Batch[I], error) {
	if len(n.expects) == 0 && n.late == nil {
		return in, nil
	}
	res := make([]ExpectationResult, len(n.expects))
	for j, e := range n.expects {
		res[j] = ExpectationResult{Name: e.Name, Policy: e.Policy}
	}
	if n.continues {
		copy(res, n.last)
	} else {
		n.dropped, n.heldBack = 0, 0
	}
	n.last = res
	var out zset.Batch[I]
	dropped := false
	failed := -1 // index of the first Fail expectation that failed
	var failedRow any
	for i, c := range in {
		keep := true
		var broke []string
		late := n.late != nil && n.late(c.Row)
		if late {
			keep, broke = false, lateRules
		}
		for j, e := range n.expects {
			if late {
				break
			}
			ok := e.Check(c.Row)
			if c.Weight > 0 {
				if ok {
					res[j].Passed += c.Weight
				} else {
					res[j].Failed += c.Weight
				}
			}
			if ok {
				continue
			}
			switch e.Policy {
			case Drop:
				keep = false
			case Quarantine:
				keep = false
				broke = append(broke, e.Name)
			case Fail:
				if c.Weight > 0 && failed < 0 {
					failed, failedRow = j, c.Row
				}
			}
		}
		// A row any quarantine rule rejected is held, not dropped. When the
		// input takes it back it breaks the same rules, and leaves the rows
		// that are held.
		if len(broke) > 0 {
			n.held = append(n.held, Quarantined{Row: c.Row, Weight: c.Weight, Rules: broke, input: i})
		}
		if !keep && c.Weight > 0 {
			// Once per row, however many rules rejected it, so that the two
			// counts add up to the rows kept out.
			if len(broke) > 0 {
				n.heldBack += c.Weight
			} else {
				n.dropped += c.Weight
			}
		}
		switch {
		case !keep && !dropped:
			dropped = true
			out = append(make(zset.Batch[I], 0, len(in)), in[:i]...)
			if n.judgeEntering != nil {
				n.passedAt = make([]int, i, len(in))
				for position := range n.passedAt {
					n.passedAt[position] = position
				}
			}
		case keep && dropped:
			out = append(out, c)
			if n.judgeEntering != nil {
				n.passedAt = append(n.passedAt, i)
			}
		}
	}
	if failed >= 0 {
		return nil, &ExpectationError{Table: n.cfg.Name, Expectation: n.expects[failed].Name, Failed: res[failed].Failed, Row: failedRow}
	}
	if !dropped {
		return in, nil
	}
	return out, nil
}

// NewCDCTable returns an AUTO CDC table node. kind must be AutoCDC or
// AutoCDCHistory; st is built from SCD1Stage or SCD2Stage, optionally
// wrapped by Project. Its input must be append-only.
func NewCDCTable[I, O comparable](kind TableKind, cfg TableConfig, input NodeID, expects []Expectation[I], st Stage[I, O]) *TableNode[I, O] {
	if kind != AutoCDC && kind != AutoCDCHistory {
		panic(fmt.Sprintf("dataflow: NewCDCTable with kind %s", kind))
	}
	return newTable(kind, cfg, input, expects, st)
}

// Project returns a stage that runs st and then applies f to every output
// row. A projection is linear, so applying it to the deltas gives the
// projection of the table; changes whose projections cancel are dropped.
// The state stays in st.
func Project[I, M any, O comparable](st Stage[I, M], f func(M) O) Stage[I, O] {
	return projectStage[I, M, O]{inner: st, f: f}
}

type projectStage[I, M any, O comparable] struct {
	inner Stage[I, M]
	f     func(M) O
}

func (s projectStage[I, M, O]) step(b zset.Batch[I]) (zset.Batch[O], error) {
	m, err := s.inner.step(b)
	if err != nil || len(m) == 0 {
		return nil, err
	}
	out := make(zset.Batch[O], len(m))
	for i, c := range m {
		out[i] = zset.Change[O]{Row: s.f(c.Row), Weight: c.Weight}
	}
	return zset.Consolidate(out), nil
}
func (s projectStage[I, M, O]) stateful() bool                   { return s.inner.stateful() }
func (s projectStage[I, M, O]) snapshot(w io.Writer) error       { return s.inner.snapshot(w) }
func (s projectStage[I, M, O]) restore(r io.Reader) error        { return s.inner.restore(r) }
func (s projectStage[I, M, O]) stateSize() int                   { return s.inner.stateSize() }
func (stage projectStage[I, M, O]) stateChanges() (int64, int64) { return stage.inner.stateChanges() }
func (s projectStage[I, M, O]) deltas() deltaNode {
	if d, ok := s.inner.(deltaStage); ok {
		return d.deltas()
	}
	return nil
}

// identity is the stage of streaming tables and materialized views.
type identity[T comparable] struct{ consolidate bool }

func (s identity[T]) step(b zset.Batch[T]) (zset.Batch[T], error) {
	if s.consolidate {
		return zset.Consolidate(b), nil
	}
	return b, nil
}
func (identity[T]) stateful() bool               { return false }
func (identity[T]) snapshot(io.Writer) error     { return nil }
func (identity[T]) restore(io.Reader) error      { return nil }
func (identity[T]) stateSize() int               { return 0 }
func (identity[T]) stateChanges() (int64, int64) { return 0, 0 }
