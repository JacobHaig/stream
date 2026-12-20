package table

import (
	"context"
	"errors"
	"slices"

	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/storage"
	"github.com/uhstray-io/stream/zset"
)

// Snapshot holds a dynamic table at one version. Total counts every copy
// of every live row at that version, even when Limit restricts Rows.
type Snapshot struct {
	Schema  *row.Schema
	Version int64
	Rows    zset.Batch[row.Row]
	Total   int64
}

// ReadOption configures Read. Use Limit with AtEpoch or AtVersion, in
// either order.
type ReadOption interface{ applyRead(*readConfig) }

type readConfig struct {
	limit   int
	fence   *EpochOption
	version int64 // AtVersion; 0: the latest version
}

type rowLimit int

// Limit requests at most count rows, counting each copy separately.
// Zero and negative limits return no rows. Omit Limit to read all rows.
func Limit(count int) ReadOption { return rowLimit(max(0, count)) }

func (limit rowLimit) applyRead(config *readConfig) { config.limit = int(limit) }

// EpochOption selects a writer's committed epoch for Read or Changes.
type EpochOption struct {
	writer WriterID
	epoch  uint64
}

// AtEpoch selects the last version committed by writer at or before epoch.
// Read sees the entire table at that version. Changes yields only that
// writer's deltas through that version. Both are empty before the writer's
// first commit. Use a pipeline's committed epoch to exclude writes left
// ahead of its checkpoint by an interrupted run.
func AtEpoch(writer WriterID, epoch uint64) EpochOption {
	return EpochOption{writer: writer, epoch: epoch}
}

func (fence EpochOption) applyRead(config *readConfig) { config.fence = &fence }

func openReader(ctx context.Context, location string) (*store, error) {
	bucket, err := storage.OpenReadOnly(ctx, location)
	if err != nil {
		return nil, err
	}
	return &store{loc: location, b: bucket}, nil
}

func (store *store) readState(ctx context.Context, fence *EpochOption, version int64) (state, error) {
	if version != 0 {
		return store.stateAtVersion(ctx, version)
	}
	if fence != nil {
		return store.stateAtEpoch(ctx, fence.writer, fence.epoch)
	}
	version, err := store.latest(ctx)
	if err != nil {
		return state{}, err
	}
	return store.stateAt(ctx, version)
}

// Read returns the latest dynamic table snapshot unless AtEpoch or
// AtVersion selects an earlier version. A missing table has a zero Snapshot. Reading a typed
// table or finding a negative total weight is an error.
//
// Rows are consolidated in order of first appearance in the live files.
// With Limit, a table without retractions needs only the first requested
// copies. Otherwise Read consolidates the full table before applying Limit.
func Read(ctx context.Context, location string, options ...ReadOption) (Snapshot, error) {
	config := readConfig{limit: -1}
	for _, option := range options {
		option.applyRead(&config)
	}
	reader, err := openReader(ctx, location)
	if err != nil {
		return Snapshot{}, err
	}
	current, err := reader.readState(ctx, config.fence, config.version)
	if err != nil {
		return Snapshot{}, err
	}
	if current.version == 0 {
		return Snapshot{}, nil
	}
	if current.schema == nil {
		return Snapshot{}, reader.errorf("the table is typed (it has no schema): read it with ReadTyped")
	}
	result := Snapshot{Schema: current.schema, Version: current.version, Total: current.rows}
	var rows zset.Batch[row.Row]
	if config.limit >= 0 && current.noRemovals {
		remaining := int64(config.limit)
		for _, file := range current.live {
			if remaining <= 0 {
				break
			}
			rows, err = readRowFileUpTo(ctx, reader, file, rows, &remaining)
			if err != nil {
				return Snapshot{}, err
			}
		}
		rows, _ = widenInts(current.schema, rows)
	} else {
		rows, err = readRowFiles(ctx, reader, current.schema, current.live, nil)
		if errors.Is(err, storage.ErrNotExist) && config.version != 0 {
			return Snapshot{}, reader.errorf("version %d has missing data: clean-up deleted its files; tag a version to keep it: %w", current.version, err)
		}
		if err != nil {
			return Snapshot{}, err
		}
	}
	result.Rows, err = consolidateSnapshot(reader, current.version, rows)
	if err != nil {
		return Snapshot{}, err
	}
	if config.limit >= 0 && !current.noRemovals {
		remaining := int64(config.limit)
		result.Rows = takeRows(result.Rows, &remaining)
	}
	return result, nil
}

// ReadTyped returns a typed table's current contents, each distinct row
// once with its total weight, in order of first appearance in the live
// files. A table with no commits is empty. Reading a dynamic table or
// finding a negative total weight is an error.
func ReadTyped[T comparable](ctx context.Context, location string) (zset.Batch[T], error) {
	reader, err := openReader(ctx, location)
	if err != nil {
		return nil, err
	}
	current, err := reader.readState(ctx, nil, 0)
	if err != nil {
		return nil, err
	}
	if current.schema != nil {
		return nil, reader.errorf("the table is dynamic (it has a schema): read it with Read")
	}
	var rows zset.Batch[T]
	for _, file := range current.live {
		rows, err = readFile(ctx, reader, file, rows)
		if err != nil {
			return nil, err
		}
	}
	return consolidateSnapshot(reader, current.version, rows)
}

func consolidateSnapshot[T comparable](reader *store, version int64, rows zset.Batch[T]) (zset.Batch[T], error) {
	result := zset.Consolidate(rows)
	if err := checkWeights(reader, version, result); err != nil {
		return nil, err
	}
	return result, nil
}

func checkWeights[T any](reader *store, version int64, rows zset.Batch[T]) error {
	for _, change := range rows {
		if change.Weight < 0 {
			return reader.errorf("version %d: row %+v has negative total weight %d (corrupt table)", version, change.Row, change.Weight)
		}
	}
	return nil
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
