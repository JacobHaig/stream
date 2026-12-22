package dataflow

import (
	"context"
	"errors"
	"fmt"
	"io"
	"iter"
	"slices"

	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/zset"
)

// RowBatch is the value that crosses every dynamic (row.Row) edge of a
// graph, boxed in `any`: one epoch's delta plus the schema its rows are read
// against. Schemas only grow, so Rows encoded against an older schema are
// valid under Schema. A dynamic table's delta (Result.Output of its node) is
// a RowBatch; type-assert it to get the schema that goes with the delta.
type RowBatch struct {
	Schema *row.Schema
	Rows   zset.Batch[row.Row]
	// Origins says where each change of Rows was read from, one for each.
	// It is nil unless something below needs it (see Graph.TrackOrigins).
	Origins []Origin
	// Watermarks are the watermarks that the change feed of another
	// pipeline's table read with the batch, nil from other sources. Only
	// the source node uses them (RowSourceNode.WithWatermark).
	Watermarks *FeedWatermarks
}

// Len returns the number of changes, so Result.Rows works for row batches.
func (b RowBatch) Len() int { return len(b.Rows) }

// Describer is implemented by nodes that can describe their work in more
// detail than Label, such as the expression text of a filter.
type Describer interface {
	Detail() string
}

// RowNode adapts a node that works on zset.Batch[row.Row] to dynamic edges,
// which carry RowBatch values. It unwraps its inputs, runs the inner node,
// and wraps the output with the output schema, computed from the latest
// input schemas. The inner node keeps all operator state.
type RowNode struct {
	nodeBase
	inner  Node
	fresh  bool   // every output row has storage of its own
	detach []bool // which inputs to copy before the inner node keeps state
	tracks bool   // it carries origins; see TrackOrigins
	last   []*row.Schema
	schema func(in []*row.Schema) *row.Schema
	detail string

	cacheIn  []*row.Schema
	cacheOut *row.Schema
}

// NewRowNode wraps inner, which must not be added to a graph itself. bound
// holds the schema of each input at compile time; schema computes the
// output schema from the current input schemas (each at least as wide as
// its bound schema). detail is the text Detail returns.
func NewRowNode(inner Node, bound []*row.Schema, schema func(in []*row.Schema) *row.Schema, detail string) *RowNode {
	return &RowNode{
		nodeBase: newBase(inner.Label(), inner.Inputs()...),
		inner:    inner,
		last:     append([]*row.Schema(nil), bound...),
		schema:   schema,
		detail:   detail,
	}
}

// FreshRows tells the graph that the node builds every result in storage
// of its own. A projection that can return the input unchanged must not
// make this promise.
func (node *RowNode) FreshRows() { node.fresh = true }

// sharedOutput follows source storage through filters, unions, ordinary
// tables and projections that can return an input row. At the first
// stateful consumer we give that branch independent rows. Doing this
// before computing keys or extracting values covers identity keys and
// substrings kept by accumulators too. Other branches keep their batch.
func (graph *Graph) sharedOutput(node Node) bool {
	if source, ok := node.(*RowSourceNode); ok {
		origin, ok := source.Origin().(interface{ SharesRows() bool })
		return ok && origin.SharesRows()
	}
	var dynamic *RowNode
	switch current := node.(type) {
	case *RowNode:
		dynamic = current
	case *RowTable:
		dynamic = current.RowNode
	}
	for index, input := range node.Inputs() {
		if !graph.shared[input] {
			continue
		}
		if dynamic == nil || !node.Stateful() {
			return dynamic == nil || !dynamic.fresh
		}
		if table, ok := node.(*RowTable); ok && table.copyWinners() {
			return false
		}
		if dynamic.detach == nil {
			dynamic.detach = make([]bool, len(node.Inputs()))
		}
		dynamic.detach[index] = true
	}
	return false
}

// copyWinners lets plain SCD1 copy just the final event for each changed
// key. It already owns its keys. Merge and history stages can retain more
// than the winners, so they take independent input rows as usual.
func (table *RowTable) copyWinners() bool {
	inner, ok := table.table.(*TableNode[row.Row, row.Row])
	if !ok {
		return false
	}
	stage := inner.stage
	if projected, ok := stage.(projectStage[row.Row, row.Row, row.Row]); ok {
		stage = projected.inner
	}
	latest, ok := stage.(*scd1[row.Row, row.Row])
	if ok {
		latest.copyRow = row.Row.Clone
	}
	return ok
}

// Kind implements Node.
func (n *RowNode) Kind() Kind { return n.inner.Kind() }

// Detail implements Describer.
func (n *RowNode) Detail() string { return n.detail }

// Stateful implements Node.
func (n *RowNode) Stateful() bool { return n.inner.Stateful() }

// Snapshot implements Node.
func (n *RowNode) Snapshot(w io.Writer) error { return n.inner.Snapshot(w) }

// Restore implements Node.
func (n *RowNode) Restore(r io.Reader) error { return n.inner.Restore(r) }

// StateSize implements StateSizer when the inner node does.
func (n *RowNode) StateSize() int {
	if s, ok := n.inner.(StateSizer); ok {
		return s.StateSize()
	}
	return 0
}

// StateChanges implements StateChanger when the inner node does.
func (node *RowNode) StateChanges() (updated, removed int64) {
	if changer, ok := node.inner.(StateChanger); ok {
		return changer.StateChanges()
	}
	return 0, 0
}

// StateExpired implements StateExpirer when the inner node does.
func (node *RowNode) StateExpired() int64 {
	if expirer, ok := node.inner.(StateExpirer); ok {
		return expirer.StateExpired()
	}
	return 0
}

// LateRows implements LateCounter when the inner node does.
func (node *RowNode) LateRows() int64 {
	if counter, ok := node.inner.(LateCounter); ok {
		return counter.LateRows()
	}
	return 0
}

// Step implements Node.
func (n *RowNode) Step(ctx context.Context, inputs []any) (any, error) {
	ins := make([]any, len(inputs))
	var origins [][]Origin
	if n.tracks {
		origins = make([][]Origin, len(inputs))
	}
	for i, v := range inputs {
		b, err := rowBatchOf(v)
		if err != nil {
			return nil, err
		}
		if n.tracks {
			if err := checkOrigins(b); err != nil {
				return nil, err
			}
			origins[i] = b.Origins
		}
		if b.Schema != nil && b.Schema.Len() >= n.last[i].Len() {
			n.last[i] = b.Schema
		}
		if b.Rows != nil {
			if n.detach != nil && n.detach[i] {
				b.Rows = slices.Clone(b.Rows)
				for index := range b.Rows {
					b.Rows[index].Row = b.Rows[index].Row.Clone()
				}
			}
			ins[i] = b.Rows
		}
	}
	var out any
	var from []Origin
	var err error
	if n.tracks {
		out, from, err = n.inner.(originCarrier).carry(ctx, ins, origins)
	} else {
		out, err = n.inner.Step(ctx, ins)
	}
	if err != nil {
		return nil, err
	}
	rows, err := batchOf[row.Row](out)
	if err != nil {
		return nil, err
	}
	return RowBatch{Schema: n.outSchema(), Rows: rows, Origins: from}, nil
}

// OutputSchema returns the output schema for the latest input schemas.
func (n *RowNode) OutputSchema() *row.Schema { return n.outSchema() }

func (n *RowNode) outSchema() *row.Schema {
	if n.cacheOut != nil && slices.Equal(n.cacheIn, n.last) {
		return n.cacheOut
	}
	n.cacheIn = append(n.cacheIn[:0], n.last...)
	n.cacheOut = n.schema(n.last)
	return n.cacheOut
}

func rowBatchOf(v any) (RowBatch, error) {
	switch b := v.(type) {
	case nil:
		return RowBatch{}, nil
	case RowBatch:
		return b, nil
	}
	return RowBatch{}, fmt.Errorf("dataflow: input is %T, want dataflow.RowBatch", v)
}

// ErrSchemaChanged is the error (wrapped) of an epoch in which a dynamic
// source delivers a schema that changes a column the pipeline was compiled
// against (a widened or changed kind, a renamed column). Appended columns
// are not a change. Compile the pipeline again to read the new schema.
var ErrSchemaChanged = errors.New("dataflow: source schema changed a compiled column")

// RowSourceNode is the node of a dynamic source. It implements Source; Read
// returns a RowBatch.
type RowSourceNode struct {
	nodeBase
	stateless
	name   string
	origin any
	latest func(ctx context.Context, from []byte) ([]byte, error)
	read   func(ctx context.Context, from, to []byte) (RowBatch, error)
	chunks chunkReader[RowBatch]
	bound  *row.Schema
	last   *row.Schema
	tracks bool // its batches need Origins; see TrackOrigins
	// upstream is the watermark of another pipeline's table that the
	// source carries, nil when it carries none; see WithWatermark.
	upstream *feedMark
	late     int64
}

// WithChunks records how the source reads a range in pieces (see
// plan.ChunkedSource). It returns the node.
func (source *RowSourceNode) WithChunks(split func(ctx context.Context, from, upto []byte) (bool, error),
	read func(ctx context.Context, from, upto []byte, each func(RowBatch) error) error) *RowSourceNode {
	source.chunks = chunkReader[RowBatch]{split, read}
	return source
}

// ReadsInPieces implements ChunkedSource.
func (source *RowSourceNode) ReadsInPieces(ctx context.Context, from, upto []byte) (bool, error) {
	return source.chunks.readsInPieces(ctx, source.name, from, upto)
}

// ReadChunked implements ChunkedSource.
func (source *RowSourceNode) ReadChunked(ctx context.Context, from, upto []byte, each func(any) error) error {
	return source.chunks.readChunked(ctx, source.name, from, upto, each, source.Read)
}

// NewRowSource returns a dynamic source node. bound is the schema known at
// compile time; origin is the user's source value (see Source.Origin).
func NewRowSource(name string, bound *row.Schema, origin any,
	latest func(ctx context.Context, from []byte) ([]byte, error),
	read func(ctx context.Context, from, to []byte) (RowBatch, error),
) *RowSourceNode {
	return &RowSourceNode{nodeBase: newBase("source " + name), name: name, origin: origin,
		latest: latest, read: read, bound: bound, last: bound}
}

// Kind returns KindSource.
func (n *RowSourceNode) Kind() Kind { return KindSource }

// Name implements Source.
func (n *RowSourceNode) Name() string { return n.name }

// Origin implements Source.
func (n *RowSourceNode) Origin() any { return n.origin }

// Latest implements Source.
func (n *RowSourceNode) Latest(ctx context.Context, from []byte) ([]byte, error) {
	to, err := n.latest(ctx, from)
	if err != nil {
		return nil, fmt.Errorf("source %s: latest: %w", n.name, err)
	}
	return to, nil
}

// Read implements Source; the result is a RowBatch.
func (n *RowSourceNode) Read(ctx context.Context, from, to []byte) (any, error) {
	b, err := n.read(ctx, from, to)
	if err != nil {
		return nil, fmt.Errorf("source %s: read: %w", n.name, err)
	}
	return b, nil
}

// Step implements Node: it passes the batch read for this epoch on, with
// the latest schema when the batch has none.
func (n *RowSourceNode) Step(_ context.Context, inputs []any) (any, error) {
	var v any
	if len(inputs) > 0 {
		v = inputs[0]
	}
	b, err := rowBatchOf(v)
	if err != nil {
		return nil, err
	}
	if b.Schema != nil && b.Schema != n.last {
		if err := n.check(b.Schema); err != nil {
			return nil, err
		}
		if b.Schema.Len() >= n.last.Len() {
			n.last = b.Schema
		}
	}
	b.Schema = n.last
	if !n.tracks {
		b.Origins = nil
	}
	n.late = 0
	if n.upstream != nil {
		b = n.upstream.pass(b, &n.late)
	}
	b.Watermarks = nil
	return b, checkOrigins(b)
}

// check reports ErrSchemaChanged when s changes a bound column.
func (n *RowSourceNode) check(s *row.Schema) error {
	if s.Len() < n.bound.Len() {
		return fmt.Errorf("%w: source %s has %d columns, the pipeline was compiled for %d", ErrSchemaChanged, n.name, s.Len(), n.bound.Len())
	}
	for i := range n.bound.Len() {
		b, c := n.bound.Column(i), s.Column(i)
		if b.Name != c.Name || b.Kind != c.Kind {
			return fmt.Errorf("%w: source %s column %d is %s %s, the pipeline was compiled for %s %s",
				ErrSchemaChanged, n.name, i+1, c.Name, c.Kind, b.Name, b.Kind)
		}
	}
	return nil
}

// RowTable is a dynamic table node: a RowNode around a TableNode over
// row.Row. It implements Table; its deltas are RowBatch values.
type RowTable struct {
	*RowNode
	table Table
	bound *row.Schema

	// holds says that a rule of the table may hold rows back. It is set by
	// Admit and TrackOrigins.
	holds bool
}

// NewRowTable wraps a table node over row.Row. bound is the table's schema
// at compile time.
func NewRowTable(inner Table, inputBound []*row.Schema, bound *row.Schema, schema func(in []*row.Schema) *row.Schema, detail string) *RowTable {
	return &RowTable{RowNode: NewRowNode(inner, inputBound, schema, detail), table: inner, bound: bound}
}

// Name implements Table.
func (t *RowTable) Name() string { return t.table.Name() }

// TableKind implements Table.
func (t *RowTable) TableKind() TableKind { return t.table.TableKind() }

// Location implements Table.
func (t *RowTable) Location() string { return t.table.Location() }

// Sinks implements Table. The sinks receive RowBatch deltas.
func (t *RowTable) Sinks() []Sink { return t.table.Sinks() }

// Expectations implements Table.
func (t *RowTable) Expectations() []ExpectationResult { return t.table.Expectations() }

// DroppedRows forwards the wrapped table's count of the rows its Drop
// expectations kept out, so the engine sees it through the wrapper.
func (rowTable *RowTable) DroppedRows() int64 { return rowTable.table.DroppedRows() }

// Watermark forwards the wrapped table's watermark (WatermarkKeeper).
func (rowTable *RowTable) Watermark() (column string, micros int64, known bool) {
	if keeper, ok := rowTable.table.(WatermarkKeeper); ok {
		return keeper.Watermark()
	}
	return "", 0, false
}

// QuarantinedRows forwards the wrapped table's count of the rows its
// Quarantine expectations kept out.
func (rowTable *RowTable) QuarantinedRows() int64 { return rowTable.table.QuarantinedRows() }

// Quarantined forwards the wrapped table's held-back rows. The rows are
// row.Row values of the table's input schema (InputSchema).
func (rowTable *RowTable) Quarantined() []Quarantined { return rowTable.table.Quarantined() }

// KeepsState reports whether the table keeps state beside the figures of
// its gates, which is what an AUTO CDC table knows of each key.
func (rowTable *RowTable) KeepsState() bool {
	inner, ok := rowTable.table.(interface{ stageStateful() bool })
	return !ok || inner.stageStateful()
}

// Gated reports whether the table has gates, which measure what it holds.
func (rowTable *RowTable) Gated() bool { return rowTable.gateFigures() != nil }

func (rowTable *RowTable) gateFigures() *gateState[row.Row] {
	inner, ok := rowTable.table.(interface{ gateFigures() *gateState[row.Row] })
	if !ok {
		return nil
	}
	return inner.gateFigures()
}

// RestoreGated runs restore, which restores this table from a state saved
// when it had another number of gates. The figures of those gates are read
// and dropped. Call MeasureStored before the table runs.
func (rowTable *RowTable) RestoreGated(saved int, restore func() error) error {
	inner, ok := rowTable.table.(interface {
		restoreGated(saved int, restore func() error) error
	})
	if !ok {
		return restore()
	}
	return inner.restoreGated(saved, restore)
}

// MeasureStored makes the gates measure the rows that each visits, in any
// number of parts, in place of what passed the table before. It is for a
// table that keeps stored rows its definition would not give. Call it
// before the Step of the epoch that those rows are from before.
func (rowTable *RowTable) MeasureStored(each func(visit func(zset.Batch[row.Row]) error) error) error {
	figures := rowTable.gateFigures()
	if figures == nil {
		return nil
	}
	figures.reset()
	err := each(func(rows zset.Batch[row.Row]) error {
		figures.apply(rows)
		return nil
	})
	clear(figures.moved) // a message names only what the epoch itself did
	return err
}

// LeftOut tells the gates that the table does not commit these changes of
// the epoch that has just run.
func (rowTable *RowTable) LeftOut(changes zset.Batch[row.Row]) {
	figures := rowTable.gateFigures()
	if figures == nil || len(changes) == 0 {
		return
	}
	continues := figures.continues
	figures.continues = true // it is still the same epoch
	figures.apply(zset.Negate(changes))
	figures.continues = continues
}

// GateRules returns the table's gates as they were declared, nil when it
// has none. The engine measures from them the kinds this package does not
// (GateSchema, GateReconcile).
func (rowTable *RowTable) GateRules() []Gate[row.Row] {
	figures := rowTable.gateFigures()
	if figures == nil {
		return nil
	}
	return figures.gates
}

// GateBreaks returns the test of a row against the named gate, as the
// gate's last measure left it: for a range gate whether the value is out
// of range, for an outliers gate whether it is past the fences. It is nil
// for a gate that does not name the rows that break it.
func (rowTable *RowTable) GateBreaks(name string) func(row.Row) bool {
	figures := rowTable.gateFigures()
	if figures == nil {
		return nil
	}
	for at, gate := range figures.gates {
		if gate.Name == name {
			return figures.breaks(at)
		}
	}
	return nil
}

// Gates forwards what the wrapped table's gates measured.
func (rowTable *RowTable) Gates() []GateResult { return rowTable.table.Gates() }

// InputSchema returns the schema of the rows entering the table, which is
// the schema its quarantined rows are read against. For an AUTO CDC table
// that is the change events, not the stored rows.
func (rowTable *RowTable) InputSchema() *row.Schema {
	if len(rowTable.last) == 0 {
		return nil
	}
	return rowTable.last[0]
}

// RowSchema returns the table's schema at compile time. Each delta carries
// the current schema, which may be wider (live star).
func (t *RowTable) RowSchema() *row.Schema { return t.bound }

// RowChecks returns the table's expectations with the condition each one
// tests, so a watcher can name the rule that kept a row out. It is nil for
// a table whose rows are not row.Row.
func (rowTable *RowTable) RowChecks() []Expectation[row.Row] {
	checked, ok := rowTable.table.(interface{ Checks() []Expectation[row.Row] })
	if !ok {
		return nil
	}
	return checked.Checks()
}

// Changes implements Table: delta is a RowBatch; rows are row.Row values.
func (t *RowTable) Changes(delta any) iter.Seq2[any, int64] {
	b, err := rowBatchOf(delta)
	if err != nil {
		panic(fmt.Sprintf("table %s: %v", t.Name(), err))
	}
	return t.table.Changes(b.Rows)
}

// TypedRowSink has the method set of plan.Sink.
type TypedRowSink interface {
	Name() string
	Commit(ctx context.Context, epoch uint64, delta RowBatch) error
}

// EraseRowSink returns the erased form of a dynamic sink. The result
// implements Resetter if and only if s does.
func EraseRowSink(s TypedRowSink) Sink {
	if r, ok := s.(Resetter); ok {
		return resettableRowSink{rowSink{s}, r}
	}
	return rowSink{s}
}

type rowSink struct{ s TypedRowSink }

func (s rowSink) Name() string { return s.s.Name() }

// LastEpoch implements EpochSink.
func (sink rowSink) LastEpoch(ctx context.Context) (uint64, bool, error) {
	return sinkEpoch(ctx, sink.s)
}

// StageEpoch implements EpochStager.
func (sink rowSink) StageEpoch(ctx context.Context, epoch uint64) (StagedDelta, error) {
	return stageSink(ctx, sink.s, epoch)
}

func (s rowSink) Commit(ctx context.Context, epoch uint64, delta any) error {
	b, err := rowBatchOf(delta)
	if err != nil {
		return fmt.Errorf("sink %s: %w", s.s.Name(), err)
	}
	return s.s.Commit(ctx, epoch, b)
}

type resettableRowSink struct {
	rowSink
	r Resetter
}

func (s resettableRowSink) Reset(ctx context.Context) error { return s.r.Reset(ctx) }

// StateSizer is implemented by stateful nodes that can report how much state
// they hold: the number of keys (groups, join keys, CDC keys) in memory.
type StateSizer interface {
	StateSize() int
}

// StateChanger is implemented by stateful nodes that can report what their
// most recent Step did to the state that StateSize counts: the entries it
// added or wrote a new value into, and the entries it dropped. An entry
// written several times in one Step counts once in updated. The counts are
// of that Step alone; each Step starts them afresh. Restoring a snapshot
// changes no count: only a Step does.
//
// A node whose state never loses an entry (an AUTO CDC table keeps a
// tombstone for a deleted key) always reports removed as 0; its godoc says
// so.
type StateChanger interface {
	StateChanges() (updated, removed int64)
}
