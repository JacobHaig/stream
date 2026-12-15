package table

import (
	"context"
	"sync"

	"github.com/uhstray-io/stream/internal/dataflow"
	"github.com/uhstray-io/stream/typed"
	"github.com/uhstray-io/stream/zset"
)

// Sink returns a stream.Sink that commits each epoch's delta to the table at
// location as writer id, for use with stream.ExportTo. Commits are
// idempotent by epoch (see Writer.Commit). The Writer is opened on the first
// Commit.
//
// The sink also has a method Reset(ctx) error (stream.ResettableSink), which
// the engine calls on a full refresh: it drops the table and forgets the
// Writer, so the next Commit creates a new table with a new table id.
// Readers of the old table (table.Source) then fail with a "dropped or
// recreated" error until their pipeline is fully refreshed too.
func Sink[T comparable](location string, id WriterID) typed.Sink[T] {
	return &tableSink[T]{loc: location, id: id}
}

type tableSink[T comparable] struct {
	loc string
	id  WriterID

	mu sync.Mutex
	w  *Writer
}

var _ typed.ResettableSink = (*tableSink[int])(nil)

func (t *tableSink[T]) Name() string { return "table." + t.id.Pipeline + "." + t.id.Table }

func (t *tableSink[T]) Commit(ctx context.Context, epoch uint64, delta zset.Batch[T]) error {
	w, err := t.writer(ctx)
	if err != nil {
		return err
	}
	_, _, err = w.Commit(ctx, epoch, func(yield func(any, int64) bool) {
		for row, weight := range delta.Rows() {
			if !yield(row, weight) {
				return
			}
		}
	})
	return err
}

// StageEpoch implements dataflow.EpochStager.
func (sink *tableSink[T]) StageEpoch(ctx context.Context, epoch uint64) (dataflow.StagedDelta, error) {
	writer, err := sink.writer(ctx)
	if err != nil {
		return nil, err
	}
	return stageForSink(ctx, writer, epoch, func(ctx context.Context, staged *Staged, delta any) error {
		changes, _ := delta.(zset.Batch[T])
		return staged.Add(ctx, func(yield func(any, int64) bool) {
			for row, weight := range changes.Rows() {
				if !yield(row, weight) {
					return
				}
			}
		})
	})
}

// stageForSink stages an epoch of a sink's table.
func stageForSink(ctx context.Context, writer *Writer, epoch uint64,
	add func(ctx context.Context, staged *Staged, delta any) error) (dataflow.StagedDelta, error) {
	staged, isNew, err := writer.Stage(ctx, epoch)
	if err != nil {
		return nil, err
	}
	return &stagedSink{staged: staged, isNew: isNew, add: add}, nil
}

// stagedSink is an epoch staged in a sink's table.
type stagedSink struct {
	staged *Staged
	isNew  bool // false: the table has the epoch already, so nothing is written
	add    func(ctx context.Context, staged *Staged, delta any) error
}

func (sink *stagedSink) Add(ctx context.Context, delta any) error {
	if !sink.isNew {
		return nil
	}
	return sink.add(ctx, sink.staged, delta)
}

func (sink *stagedSink) Commit(ctx context.Context) error {
	if !sink.isNew {
		return nil
	}
	_, _, err := sink.staged.Commit(ctx)
	return err
}

func (sink *stagedSink) Discard(ctx context.Context) { sink.staged.Discard(ctx) }

// LastEpoch reports the last epoch this sink committed to its table, and
// whether it ever committed one. Commits are idempotent per epoch, so a
// sink that is ahead of the pipeline's checkpoints would drop the epochs
// it has already seen without a word; the engine asks this to catch that
// before it writes anything.
func (sink *tableSink[T]) LastEpoch(ctx context.Context) (epoch uint64, committed bool, err error) {
	writer, err := sink.writer(ctx)
	if err != nil {
		return 0, false, err
	}
	return writer.LastEpoch(ctx)
}

func (t *tableSink[T]) writer(ctx context.Context) (*Writer, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.w == nil {
		w, err := OpenWriter(ctx, t.loc, t.id)
		if err != nil {
			return nil, err
		}
		t.w = w
	}
	return t.w, nil
}

// Reset drops the sink's table and forgets its Writer, so that the next
// Commit starts a fresh table (with a new table id) from epoch 1.
func (t *tableSink[T]) Reset(ctx context.Context) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if err := Drop(ctx, t.loc); err != nil {
		return err
	}
	t.w = nil
	return nil
}
