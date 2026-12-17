package dataflow

import (
	"context"
	"fmt"
	"iter"

	"github.com/uhstray-io/stream/zset"
)

// Source is the erased form of a stream.Source[T]. The engine plans and
// reads every epoch through it. All Source nodes have Kind() == KindSource.
//
// Offsets are the bytes of a stream.Offset: opaque, source-defined positions
// that the engine stores in its offset log. A nil offset is the beginning.
type Source interface {
	Node
	// Name is stable across runs; it keys the source's offsets in
	// checkpoints. Names are unique inside one graph.
	Name() string
	// Latest returns an offset that covers the data available now after
	// from, within the source's own batch limits. It returns from when there
	// is nothing new.
	Latest(ctx context.Context, from []byte) ([]byte, error)
	// Read returns exactly the changes in (from, to] as a zset.Batch[T]
	// boxed in `any`. Pass the result unchanged to Graph.Exec. Read is
	// deterministic: the engine replays a range after a crash.
	Read(ctx context.Context, from, to []byte) (any, error)
	// Origin returns the typed source behind the node: the stream.Source[T]
	// value given to Pipeline.Read, or nil if unknown. Type-assert it against
	// optional interfaces, for example interface{ TableLocation() string } to
	// find a source that reads another pipeline's table.
	Origin() any
}

// ChunkedSource is an optional interface of a Source that can give one
// epoch's range in pieces instead of all at once, so that an epoch holding
// more data than the node can keep is still one epoch. Read gives the same
// changes as the pieces together.
type ChunkedSource interface {
	// ReadsInPieces reports whether the range has to be read with
	// ReadChunked. Most do not, and those are read with Read.
	ReadsInPieces(ctx context.Context, from, upto []byte) (bool, error)
	// ReadChunked gives the range to each, a piece at a time. It works for
	// every range: one that does not have to be read in pieces, or that is
	// the history of many epochs, comes in as many as the source likes.
	ReadChunked(ctx context.Context, from, upto []byte, each func(any) error) error
}

// chunkReader is how a source node reads a range in pieces, for a source
// that can. B is the type of one piece.
type chunkReader[B any] struct {
	split func(ctx context.Context, from, upto []byte) (bool, error)
	read  func(ctx context.Context, from, upto []byte, each func(B) error) error
}

func (reader chunkReader[B]) readsInPieces(ctx context.Context, name string, from, upto []byte) (bool, error) {
	if reader.split == nil {
		return false, nil
	}
	split, err := reader.split(ctx, from, upto)
	if err != nil {
		return false, fmt.Errorf("source %s: read: %w", name, err)
	}
	return split, nil
}

func (reader chunkReader[B]) readChunked(ctx context.Context, name string, from, upto []byte, each func(any) error,
	whole func(ctx context.Context, from, upto []byte) (any, error)) error {
	if reader.read == nil {
		// The source does not know how, so all of it is one piece.
		batch, err := whole(ctx, from, upto)
		if err != nil {
			return err
		}
		return each(batch)
	}
	if err := reader.read(ctx, from, upto, func(piece B) error { return each(piece) }); err != nil {
		return fmt.Errorf("source %s: read in pieces: %w", name, err)
	}
	return nil
}

// TableKind is the kind of a stored table.
type TableKind int

// The table kinds.
const (
	// StreamingTable stores an append-only stream: every delta has only
	// positive weights.
	StreamingTable TableKind = iota + 1
	// MaterializedView stores a query result kept up to date incrementally.
	// Its deltas can contain retractions.
	MaterializedView
	// AutoCDC is an SCD type 1 table: one current row per key.
	AutoCDC
	// AutoCDCHistory is an SCD type 2 table: every version of every key.
	AutoCDCHistory
)

// String returns "streaming_table", "materialized_view", "auto_cdc" or
// "auto_cdc_history".
func (k TableKind) String() string {
	switch k {
	case StreamingTable:
		return "streaming_table"
	case MaterializedView:
		return "materialized_view"
	case AutoCDC:
		return "auto_cdc"
	case AutoCDCHistory:
		return "auto_cdc_history"
	}
	return fmt.Sprintf("TableKind(%d)", int(k))
}

// AppendOnly reports whether every delta of a table of this kind has only
// positive weights.
func (k TableKind) AppendOnly() bool { return k == StreamingTable }

// Table is the erased form of a stored table. All Table nodes have
// Kind() == KindTable. The table's delta for an epoch is the node's output in
// the Result of Graph.Exec.
//
// The engine writes the delta to the table format at Location(), and then
// commits it to each extra sink in Sinks().
type Table interface {
	Node
	continueEpoch(continues bool)
	// Name is the table name, unique inside the pipeline.
	Name() string
	// TableKind tells how the table is maintained.
	TableKind() TableKind
	// Location is where the table is stored: the Location(url) option of
	// the table if it was given, otherwise the pipeline's Storage(url) joined
	// with the table name. It is "" when neither was given.
	Location() string
	// Changes yields each row of delta (the table's output for an epoch)
	// boxed in `any`, with its weight. Rows are the user's row type (or
	// stream.Versioned[T] for AutoCDCHistory); encode them with
	// encoding/json. A nil delta yields nothing.
	Changes(delta any) iter.Seq2[any, int64]
	// Sinks returns the extra targets added with stream.ExportTo, in the
	// order they were given.
	Sinks() []Sink
	// Expectations returns the counts of the current epoch, one entry per
	// expectation, in the order they were declared. Empty when the table has
	// no expectations.
	Expectations() []ExpectationResult
	// DroppedRows is how many rows the epoch's Drop
	// expectations kept out of the table, counted once per row. The
	// entries above count every row each rule rejected, so a row that
	// breaks two rules counts against both of them but once here.
	DroppedRows() int64
	// QuarantinedRows is how many added rows the epoch's
	// Quarantine expectations kept out of the table, counted once per row.
	QuarantinedRows() int64
	// Quarantined returns those rows with the rules they broke, and the
	// rows held before that the epoch took back, in the order they arrived. The engine writes them to the table's
	// quarantine table and commits them with the epoch.
	Quarantined() []Quarantined
	// Gates returns what each table-level rule measured over the table
	// the most recent Step leaves behind. Empty when the table has none.
	Gates() []GateResult
	// Gather returns an empty sum of this table's deltas, for a caller
	// that has the epoch's delta in parts (see SplitRun) and needs it
	// whole.
	Gather() Gathered
}

// Sink is the erased form of a stream.Sink[T].
type Sink interface {
	// Name identifies the sink in logs.
	Name() string
	// Commit stores delta (the table's output for epoch, a zset.Batch[T]
	// boxed in `any`) atomically. It must be idempotent: committing an epoch
	// that is already committed is a no-op.
	Commit(ctx context.Context, epoch uint64, delta any) error
}

// TypedSink has the same method set as stream.Sink[T]; any stream.Sink[T]
// satisfies it.
type TypedSink[T any] interface {
	Name() string
	Commit(ctx context.Context, epoch uint64, delta zset.Batch[T]) error
}

// EpochStager is an optional interface of an erased Sink that can take an
// epoch's delta in parts and still store it atomically. Every sink
// EraseSink and EraseRowSink return implements it, and StageEpoch returns
// nil when the typed sink inside cannot: such a sink has to be given the
// whole delta in one Commit.
type EpochStager interface {
	StageEpoch(ctx context.Context, epoch uint64) (StagedDelta, error)
}

// StagedDelta is an epoch's delta on its way into a sink. Nothing of it can
// be read before Commit, and Commit has the contract of Sink.Commit.
// Discard throws it away, and does nothing after Commit.
type StagedDelta interface {
	Add(ctx context.Context, delta any) error
	Commit(ctx context.Context) error
	Discard(ctx context.Context)
}

// stageSink stages an epoch in a typed sink, if it can.
func stageSink(ctx context.Context, sink any, epoch uint64) (StagedDelta, error) {
	if stager, ok := sink.(EpochStager); ok {
		return stager.StageEpoch(ctx, epoch)
	}
	return nil, nil
}

// Resetter is an optional interface of an erased Sink. A sink returned by
// EraseSink implements it exactly when the typed sink implements
// stream.ResettableSink (which has the same method), so
// `r, ok := s.(dataflow.Resetter)` tells whether the sink can be reset.
// A full refresh calls Reset before reprocessing from the beginning.
type Resetter interface {
	Reset(ctx context.Context) error
}

// EpochSink is an optional interface of an erased Sink: the last epoch the
// sink committed. Every sink EraseSink and EraseRowSink return implements
// it, and reports found == false when the typed sink inside cannot say. A
// sink commits idempotently per epoch, so one that is ahead of the
// pipeline's checkpoints would drop every epoch it has already seen; the
// engine asks before it writes anything.
type EpochSink interface {
	LastEpoch(ctx context.Context) (epoch uint64, found bool, err error)
}

// sinkEpoch asks a typed sink for the last epoch it committed, reporting
// found == false when it does not keep one.
func sinkEpoch(ctx context.Context, sink any) (epoch uint64, found bool, err error) {
	epochSink, isEpochSink := sink.(EpochSink)
	if !isEpochSink {
		return 0, false, nil
	}
	return epochSink.LastEpoch(ctx)
}

// EraseSink returns the erased form of a typed sink. The result implements
// Resetter if and only if s does.
func EraseSink[T any](s TypedSink[T]) Sink {
	if r, ok := s.(Resetter); ok {
		return resettableSink[T]{erasedSink: erasedSink[T]{s}, r: r}
	}
	return erasedSink[T]{s}
}

// resettableSink is the erased form of a typed sink that can be reset.
type resettableSink[T any] struct {
	erasedSink[T]
	r Resetter
}

// Reset implements Resetter by calling the typed sink's Reset.
func (s resettableSink[T]) Reset(ctx context.Context) error { return s.r.Reset(ctx) }

type erasedSink[T any] struct{ s TypedSink[T] }

func (e erasedSink[T]) Name() string { return e.s.Name() }

// LastEpoch implements EpochSink.
func (erased erasedSink[T]) LastEpoch(ctx context.Context) (uint64, bool, error) {
	return sinkEpoch(ctx, erased.s)
}

// StageEpoch implements EpochStager.
func (erased erasedSink[T]) StageEpoch(ctx context.Context, epoch uint64) (StagedDelta, error) {
	return stageSink(ctx, erased.s, epoch)
}

func (e erasedSink[T]) Commit(ctx context.Context, epoch uint64, delta any) error {
	b, err := batchOf[T](delta)
	if err != nil {
		return fmt.Errorf("sink %s: %w", e.s.Name(), err)
	}
	return e.s.Commit(ctx, epoch, b)
}
