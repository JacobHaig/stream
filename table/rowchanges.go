package table

import (
	"context"
	"errors"
	"iter"
	"reflect"

	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/storage"
	"github.com/uhstray-io/stream/zset"
)

// ChangeSet holds one commit's signed changes in file order. For a dynamic
// table Schema is the schema in force at this version, even when the commit
// itself records no schema. For a typed table Schema is nil.
type ChangeSet[T any] struct {
	Commit Commit
	Schema *row.Schema
	Delta  zset.Batch[T]
}

// Changes yields the changes after fromVersion, oldest first. Use row.Row
// for a dynamic table and the original Go row type for a typed table.
// Changes skips maintenance and empty deltas and preserves signed weights.
// AtEpoch restricts the feed to one writer through the given epoch.
//
// Iteration pins the upper version when it starts. Compare Commit.TableID
// across calls to detect a drop and recreation between reads. CleanLog
// and Vacuum can expire history. On error Changes yields a zero ChangeSet
// and the error, then stops.
func Changes[T comparable](ctx context.Context, location string, fromVersion int64, options ...EpochOption) iter.Seq2[ChangeSet[T], error] {
	return func(yield func(ChangeSet[T], error) bool) {
		fail := func(err error) { yield(ChangeSet[T]{}, err) }
		reader, err := openReader(ctx, location)
		if err != nil {
			fail(err)
			return
		}
		var end offset
		var writer *WriterID
		if len(options) > 0 {
			fence := options[len(options)-1]
			writer = &fence.writer
			end, err = reader.offsetAtEpoch(ctx, fence.writer, fence.epoch)
		} else {
			end.Version, err = reader.latest(ctx)
		}
		if err != nil {
			fail(err)
			return
		}
		dynamic := reflect.TypeFor[T]() == reflect.TypeFor[row.Row]()
		var schema *row.Schema
		var schemaVersion int64
		for version := max(fromVersion, 0); version < end.Version; {
			version++
			commit, err := reader.mustReadCommit(ctx, version)
			if err != nil {
				fail(err)
				return
			}
			if end.Table == "" {
				end.Table = commit.TableID
			} else if commit.TableID != end.Table {
				fail(reader.errorf("the table was dropped and recreated while reading version %d", version))
				return
			}
			if dynamic && commit.SchemaVersion == 0 {
				fail(reader.errorf("the table is typed (it has no schema): use Changes with its Go row type"))
				return
			}
			if !dynamic && commit.SchemaVersion != 0 {
				fail(reader.errorf("the table is dynamic (it has a schema): use Changes[row.Row]"))
				return
			}
			if dynamic {
				if commit.Schema != nil {
					schema, schemaVersion = commit.Schema, commit.SchemaVersion
				} else if schema == nil && fromVersion > 0 {
					// A resumed feed may start between schema changes.
					previous, err := reader.stateAt(ctx, fromVersion)
					if err != nil {
						fail(err)
						return
					}
					if previous.tableID != end.Table {
						fail(reader.errorf("the table was dropped and recreated while reading version %d", version))
						return
					}
					schema, schemaVersion = previous.schema, previous.schemaVersion
				}
				if schema == nil || schemaVersion != commit.SchemaVersion {
					fail(reader.errorf("version %d is missing schema %d", version, commit.SchemaVersion))
					return
				}
			}
			if !commit.DataChange || writer != nil && (commit.Writer == nil || *commit.Writer != *writer) {
				continue
			}
			var delta zset.Batch[T]
			if dynamic {
				var rows zset.Batch[row.Row]
				rows, err = readRowFiles(ctx, reader, schema, commit.Adds, nil)
				delta = any(rows).(zset.Batch[T])
			} else {
				delta, err = readDelta[T](ctx, reader, commit, nil)
			}
			if err != nil {
				if errors.Is(err, storage.ErrNotExist) {
					err = reader.errorf("version %d has missing data: Vacuum may have expired its history: %w", version, err)
				}
				fail(err)
				return
			}
			if !yield(ChangeSet[T]{Commit: commit, Schema: schema, Delta: delta}, nil) {
				return
			}
		}
	}
}
