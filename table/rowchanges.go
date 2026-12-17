package table

import (
	"context"
	"errors"
	"iter"

	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/storage"
	"github.com/uhstray-io/stream/zset"
)

// RowChangeSet holds one dynamic table commit's signed changes in file order.
// Schema is the schema in force at this version, even when Commit.Schema is nil.
type RowChangeSet struct {
	Commit Commit
	Schema *row.Schema
	Delta  zset.Batch[row.Row]
}

// RowChangesAtEpoch yields a writer's data changes from the start of the
// dynamic table through epoch (inclusive), oldest first. Pass the pipeline's
// committed epoch to exclude table writes from an interrupted run.
//
// Iteration pins the table ID and upper version when it starts. It skips
// maintenance and empty deltas. CleanLog and Vacuum can expire history.
// On error the iterator yields a zero RowChangeSet and the error, then stops.
func RowChangesAtEpoch(ctx context.Context, location string, writerID WriterID, epoch uint64) iter.Seq2[RowChangeSet, error] {
	return func(yield func(RowChangeSet, error) bool) {
		fail := func(err error) { yield(RowChangeSet{}, err) }
		bucket, err := storage.OpenReadOnly(ctx, location)
		if err != nil {
			fail(err)
			return
		}
		tableStore := &store{loc: location, b: bucket}
		end, err := tableStore.offsetAtEpoch(ctx, writerID, epoch)
		if err != nil {
			fail(err)
			return
		}
		var schema *row.Schema
		var schemaVersion int64
		for version := int64(1); version <= end.Version; version++ {
			commit, err := tableStore.mustReadCommit(ctx, version)
			if err != nil {
				fail(err)
				return
			}
			if commit.TableID != end.Table {
				fail(tableStore.errorf("the table was dropped and recreated while reading version %d", version))
				return
			}
			if commit.SchemaVersion == 0 {
				fail(tableStore.errorf("the table is typed (it has no schema): read it with Changes"))
				return
			}
			if commit.Schema != nil {
				schema, schemaVersion = commit.Schema, commit.SchemaVersion
			}
			if schema == nil || schemaVersion != commit.SchemaVersion {
				fail(tableStore.errorf("version %d is missing schema %d", version, commit.SchemaVersion))
				return
			}
			if !commit.DataChange || commit.Writer == nil || *commit.Writer != writerID {
				continue
			}
			delta, err := readRowFiles(ctx, tableStore, schema, commit.Adds, nil)
			if err != nil {
				if errors.Is(err, storage.ErrNotExist) {
					err = tableStore.errorf("version %d has missing data: Vacuum may have expired its history: %w", version, err)
				}
				fail(err)
				return
			}
			if !yield(RowChangeSet{Commit: commit, Schema: schema, Delta: delta}, nil) {
				return
			}
		}
	}
}
