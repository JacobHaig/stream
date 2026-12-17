package typed

import (
	"context"

	"github.com/uhstray-io/stream/internal/dataflow"
	"github.com/uhstray-io/stream/zset"
)

// Offset is an opaque, source-defined position. It is stored in checkpoints.
// A nil Offset is the beginning of the source.
type Offset []byte

// Source is a replayable source of changes.
type Source[T any] interface {
	// Name is stable across runs; it keys the source's offsets in
	// checkpoints.
	Name() string
	// Latest returns an offset that covers the data available now after
	// from (nil = the beginning), within the source's own batch limits. It
	// returns from when there is nothing new.
	Latest(ctx context.Context, from Offset) (Offset, error)
	// Read returns exactly the changes in (from, upto]. It must be
	// deterministic: the engine replays a range after a crash.
	Read(ctx context.Context, from, upto Offset) (zset.Batch[T], error)
}

// AppendOnlySource is an optional interface for a Source. A source whose
// batches can contain negative weights (for example the change feed of a
// materialized view) implements it and returns false. A source that does not
// implement it is treated as append-only; a streaming table still checks
// every delta at run time.
type AppendOnlySource interface {
	AppendOnly() bool
}

// ChunkedSource is an optional interface for a Source whose epoch may hold
// more data than the node can keep in memory at once: one file of 50 GB is
// one epoch, and this is how the engine reads it without holding it. A
// source that does not implement it is read whole, with Read.
type ChunkedSource[T any] interface {
	// ReadsInPieces reports whether the range (from, upto] is too much to
	// hold and has to be read with ReadChunked. Most ranges are not, and
	// the engine reads those with Read.
	//
	// The memory there is comes from the node, or from ctx when the engine
	// keeps a limit for all of its pipelines.
	ReadsInPieces(ctx context.Context, from, upto Offset) (bool, error)
	// ReadChunked calls each with the changes in (from, upto], a piece at a
	// time and in order. The pieces one after another are exactly what Read
	// gives for the range, and the same range always gives the same
	// pieces. An error from each stops the read and must be returned.
	ReadChunked(ctx context.Context, from, upto Offset, each func(zset.Batch[T]) error) error
}

// Sink receives a table's delta once per epoch.
type Sink[T any] interface {
	Name() string
	// Commit stores the delta for epoch atomically. It must be idempotent:
	// committing an epoch that is already committed is a no-op.
	Commit(ctx context.Context, epoch uint64, delta zset.Batch[T]) error
}

// ResettableSink is a Sink that can delete everything it has received.
// A full refresh calls Reset before reprocessing, so the sink ends up
// exactly as if the pipeline had run for the first time.
type ResettableSink interface {
	Reset(ctx context.Context) error
}

// KV is a key with a value: the row type of aggregates.
type KV[K, V any] struct {
	Key   K `json:"key"`
	Value V `json:"value"`
}

// Pair is a joined row.
type Pair[L, R any] struct {
	Left  L `json:"left"`
	Right R `json:"right"`
}

// Opt is an optional value: the side of an outer join that may have no
// match. Valid is false when there is no value.
type Opt[T any] struct {
	Value T    `json:"value"`
	Valid bool `json:"valid"`
}

// Some returns a valid Opt holding v.
func Some[T any](v T) Opt[T] { return Opt[T]{Value: v, Valid: true} }

// Get returns the value and whether it is valid.
func (o Opt[T]) Get() (T, bool) { return o.Value, o.Valid }

// Versioned is one version of a row in an AUTO CDC history (SCD type 2)
// table. ValidFrom is the sequence value of the event that created the
// version. ValidTo is the sequence value of the next event for the same key
// (an update or a delete); it is 0 while the version is Current.
type Versioned[T any] struct {
	Row       T     `json:"row"`
	ValidFrom int64 `json:"valid_from"`
	ValidTo   int64 `json:"valid_to"`
	Current   bool  `json:"current"`
}

// ExpectationError is the error (wrapped) of an epoch in which a row failed
// an expectation whose policy is Fail. Use errors.As to inspect it.
type ExpectationError = dataflow.ExpectationError

// ErrNotAppendOnly is the error (wrapped) of an epoch in which a streaming
// table or an AUTO CDC table received a change with a negative weight.
var ErrNotAppendOnly = dataflow.ErrNotAppendOnly
