package table

import (
	"context"
	"errors"
	"iter"

	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/zset"
)

// RowChunks reads the current contents of the dynamic table at location in
// chunks of at most n changes, so that a large table is not held in memory
// at once. It returns the table's schema and the chunks.
//
// When no live file holds a removal (a table that only ever appended, or
// one compacted since its last removal), the chunks are the changes of the
// live files as stored, in order: every weight is positive, and equal rows
// may come in separate changes. Their sum is the table's contents.
// Otherwise the table is read and consolidated first, as RowSnapshot does,
// and the consolidated contents come in chunks. Either way no prefix of the
// chunks sums to a negative weight for any row.
//
// The next chunk is read while the caller works on the current one. On an
// error the sequence yields it and stops.
func RowChunks(ctx context.Context, location string, n int) (*row.Schema, iter.Seq2[zset.Batch[row.Row], error], error) {
	n = max(n, 1)
	s, err := openStore(ctx, location)
	if err != nil {
		return nil, nil, err
	}
	v, err := s.latest(ctx)
	if err != nil {
		return nil, nil, err
	}
	st, err := s.stateAt(ctx, v)
	if err != nil {
		return nil, nil, err
	}
	if st.schema == nil && len(st.live) > 0 {
		return nil, nil, s.errorf("the table is typed (it has no schema): read it with SnapshotBatch")
	}
	if !st.noRemovals {
		schema, all, err := RowSnapshot(ctx, location)
		if err != nil {
			return nil, nil, err
		}
		return schema, func(yield func(zset.Batch[row.Row], error) bool) {
			for len(all) > 0 {
				k := min(n, len(all))
				if !yield(all[:k:k], nil) {
					return
				}
				all = all[k:]
			}
		}, nil
	}
	produce := func(emit func(zset.Batch[row.Row]) bool) error {
		chunk := make(zset.Batch[row.Row], 0, n)
		for _, f := range st.live {
			err := eachRowChange(ctx, s, f.Path, func(c zset.Change[row.Row]) bool {
				chunk = append(chunk, c)
				if len(chunk) < n {
					return true
				}
				chunk, _ = widenInts(st.schema, chunk)
				if !emit(chunk) {
					return false
				}
				chunk = make(zset.Batch[row.Row], 0, n)
				return true
			})
			if err != nil {
				return err
			}
		}
		if len(chunk) > 0 {
			chunk, _ = widenInts(st.schema, chunk)
			emit(chunk)
		}
		return nil
	}
	return st.schema, prefetch(produce), nil
}

// errStopped is what eachRowChange returns when its callback stops it.
var errStopped = errors.New("table: reading stopped")

// eachRowChange calls f with each change of a data file whose weight is
// not 0, until f returns false (then it returns errStopped).
func eachRowChange(ctx context.Context, s *store, path string, f func(zset.Change[row.Row]) bool) error {
	rc, err := s.b.Open(ctx, path)
	if err != nil {
		return s.errorf("data file %s: %w", path, err)
	}
	defer rc.Close()
	err = eachRowBlock(ctx, rc, func(b zset.Batch[row.Row]) error {
		for _, c := range b {
			if !f(c) {
				return errStopped
			}
		}
		return nil
	})
	if err != nil && !errors.Is(err, errStopped) {
		return s.errorf("data file %s: %w", path, err)
	}
	return err
}

// prefetch runs produce in a goroutine, one chunk ahead of the consumer.
// emit returns false once the consumer has stopped.
func prefetch(produce func(emit func(zset.Batch[row.Row]) bool) error) iter.Seq2[zset.Batch[row.Row], error] {
	return func(yield func(zset.Batch[row.Row], error) bool) {
		chunks := make(chan zset.Batch[row.Row], 1)
		stop := make(chan struct{})
		errc := make(chan error, 1)
		go func() {
			defer close(chunks)
			errc <- produce(func(b zset.Batch[row.Row]) bool {
				select {
				case chunks <- b:
					return true
				case <-stop:
					return false
				}
			})
		}()
		defer func() {
			close(stop)
			for range chunks { // wait for the producer to finish
			}
		}()
		for b := range chunks {
			if !yield(b, nil) {
				return
			}
		}
		if err := <-errc; err != nil && !errors.Is(err, errStopped) {
			yield(nil, err)
		}
	}
}
