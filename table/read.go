package table

import (
	"context"
	"iter"
	"slices"

	"github.com/uhstray-io/stream/zset"
)

// SnapshotBatch returns the current contents of the table at location as a
// consolidated batch: each distinct row once, with its total weight. Rows
// keep the order in which they first appear in the live files, so the result
// is deterministic. A table with no commits is empty. A row with a negative
// total weight means the table is corrupt: SnapshotBatch returns an error.
func SnapshotBatch[T comparable](ctx context.Context, location string) (zset.Batch[T], error) {
	s, err := openStore(ctx, location)
	if err != nil {
		return nil, err
	}
	v, err := s.latest(ctx)
	if err != nil {
		return nil, err
	}
	st, err := s.stateAt(ctx, v)
	if err != nil {
		return nil, err
	}
	if st.schema != nil {
		return nil, s.errorf("the table is dynamic (it has a schema): read it with RowSnapshot")
	}
	var all zset.Batch[T]
	for _, f := range st.live {
		if all, err = readFile(ctx, s, f, all); err != nil {
			return nil, err
		}
	}
	out := zset.Consolidate(all)
	for _, c := range out {
		if c.Weight < 0 {
			return nil, s.errorf("version %d: row %+v has negative total weight %d (corrupt table)", v, c.Row, c.Weight)
		}
	}
	return out, nil
}

// Snapshot returns the current contents of the table at location, each row
// repeated as many times as its weight. See SnapshotBatch.
func Snapshot[T comparable](ctx context.Context, location string) ([]T, error) {
	b, err := SnapshotBatch[T](ctx, location)
	if err != nil {
		return nil, err
	}
	var out []T
	for _, c := range b {
		for range c.Weight {
			out = append(out, c.Row)
		}
	}
	return out, nil
}

// ChangeSet is the delta of one commit.
type ChangeSet[T any] struct {
	Commit Commit
	Delta  zset.Batch[T]
}

// Changes yields the change feed of the table at location: the delta of
// each commit after fromVersion, up to the latest version when the iteration
// starts, oldest first. Commits whose DataChange is false (compaction, empty
// deltas) are skipped. fromVersion is a bare version: unlike Source,
// Changes cannot tell whether the table was recreated since the caller
// obtained it; compare Commit.TableID across calls to detect that. Deltas are returned as written, not consolidated. On
// error, Changes yields the zero ChangeSet and the error, then stops.
func Changes[T comparable](ctx context.Context, location string, fromVersion int64) iter.Seq2[ChangeSet[T], error] {
	return func(yield func(ChangeSet[T], error) bool) {
		fail := func(err error) { yield(ChangeSet[T]{}, err) }
		s, err := openStore(ctx, location)
		if err != nil {
			fail(err)
			return
		}
		latest, err := s.latest(ctx)
		if err != nil {
			fail(err)
			return
		}
		tableID := ""
		for v := max(fromVersion, 0) + 1; v <= latest; v++ {
			c, err := s.mustReadCommit(ctx, v)
			if err != nil {
				fail(err)
				return
			}
			if tableID == "" {
				tableID = c.TableID
			} else if c.TableID != tableID {
				fail(s.errorf("the table was dropped and recreated while its change feed was read (version %d)", v))
				return
			}
			if c.SchemaVersion > 0 {
				fail(s.errorf("the table is dynamic (it has a schema): read it with table.Rows"))
				return
			}
			if !c.DataChange {
				continue
			}
			delta, err := readDelta[T](ctx, s, c, nil)
			if err != nil {
				fail(err)
				return
			}
			if !yield(ChangeSet[T]{Commit: c, Delta: delta}, nil) {
				return
			}
		}
	}
}

// readDelta appends the changes of every file c adds to into.
func readDelta[T comparable](ctx context.Context, s *store, c Commit, into zset.Batch[T]) (zset.Batch[T], error) {
	var err error
	for _, f := range c.Adds {
		if into, err = readFile(ctx, s, f, into); err != nil {
			return nil, err
		}
	}
	return into, nil
}

// readFile appends the changes of one data file of a typed table to into,
// each row decoded as T.
func readFile[T comparable](ctx context.Context, tableStore *store, addFile AddFile, into zset.Batch[T]) (zset.Batch[T], error) {
	stored, err := readRowFile(ctx, tableStore, addFile, nil)
	if err != nil {
		return nil, err
	}
	into = slices.Grow(into, len(stored))
	for index, change := range stored {
		value, err := decodeTyped[T](change.Row)
		if err != nil {
			return nil, tableStore.errorf("data file %s: change %d: %w", addFile.Path, index+1, err)
		}
		into = append(into, zset.Change[T]{Row: value, Weight: change.Weight})
	}
	return into, nil
}
