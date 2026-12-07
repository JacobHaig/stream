package table

import (
	"context"
	"sync"

	"github.com/uhstray-io/stream/stream"
	"github.com/uhstray-io/stream/zset"
)

// Sink returns a stream.Sink that commits each epoch's delta to the table at
// location as writer id, for use with stream.ExportTo. Commits are
// idempotent by epoch (see Writer.Commit). The Writer is opened on the first
// Commit.
func Sink[T comparable](location string, id WriterID) stream.Sink[T] {
	return &tableSink[T]{loc: location, id: id}
}

type tableSink[T comparable] struct {
	loc string
	id  WriterID

	mu sync.Mutex
	w  *Writer
}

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
