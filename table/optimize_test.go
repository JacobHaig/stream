package table_test

import (
	"fmt"
	"maps"
	"slices"
	"sync"
	"testing"

	"github.com/uhstray-io/stream/row"

	"github.com/uhstray-io/stream/table"
	"github.com/uhstray-io/stream/zset"
)

// liveFiles returns the live data files of the table at loc, in the order
// they became live, worked out from the log the way a reader does.
func liveFiles(t *testing.T, loc string) []table.AddFile {
	t.Helper()
	commits, err := table.Log(t.Context(), loc)
	if err != nil {
		t.Fatal(err)
	}
	var live []table.AddFile
	for _, commit := range commits {
		if commit.Checkpoint {
			live = slices.Clone(commit.Adds)
			continue
		}
		live = slices.DeleteFunc(live, func(file table.AddFile) bool {
			return slices.Contains(commit.Removes, file.Path)
		})
		live = append(live, commit.Adds...)
	}
	return live
}

// feed returns the change feed of the table at loc from the beginning, one
// entry per data-changing commit.
func feed(t *testing.T, loc string) []map[rec]int64 {
	t.Helper()
	var out []map[rec]int64
	for change, err := range table.Changes[rec](t.Context(), loc, 0) {
		if err != nil {
			t.Fatal(err)
		}
		out = append(out, zset.ToMap(change.Delta))
	}
	return out
}

// commitEach writes one commit per batch and returns the writer.
func commitEach(t *testing.T, loc string, batches ...zset.Batch[rec]) *table.Writer {
	t.Helper()
	writer := mustOpen(t, loc, writerA)
	for i, batch := range batches {
		mustCommit(t, writer, uint64(i+1), batch)
	}
	return writer
}

// manyRows returns a batch of count rows numbered from first.
func manyRows(first, count int) zset.Batch[rec] {
	out := make(zset.Batch[rec], 0, count)
	for i := range count {
		out = append(out, zset.Change[rec]{Row: rec{K: first + i, V: fmt.Sprintf("v%d", first+i)}, Weight: 1})
	}
	return out
}

func TestOptimizePacksSmallFiles(t *testing.T) {
	eachLocation(t, func(t *testing.T, loc string) {
		var batches []zset.Batch[rec]
		for i := range 12 {
			batches = append(batches, manyRows(i*3, 3))
		}
		commitEach(t, loc, batches...)
		before := snapshotMap(t, loc)
		beforeFeed := feed(t, loc)
		if got := len(liveFiles(t, loc)); got != 12 {
			t.Fatalf("live files before optimize = %d, want 12", got)
		}

		// Any three files fit a target of three of the largest, so every
		// file is packed with others and none is left on its own.
		var largest int64
		for _, file := range liveFiles(t, loc) {
			largest = max(largest, file.Bytes)
		}
		target := 3*largest + 1
		result, err := table.Optimize(t.Context(), loc, table.TargetFileSize(target))
		if err != nil {
			t.Fatal(err)
		}
		if result.Version != 13 {
			t.Fatalf("optimize wrote version %d, want 13", result.Version)
		}
		if result.FilesRewritten != 12 || result.FilesWritten >= 12 {
			t.Fatalf("optimize rewrote %d files into %d", result.FilesRewritten, result.FilesWritten)
		}
		live := liveFiles(t, loc)
		if len(live) != result.FilesWritten {
			t.Fatalf("live files after optimize = %d, want %d", len(live), result.FilesWritten)
		}
		if got := snapshotMap(t, loc); !maps.Equal(got, before) {
			t.Fatalf("optimize changed the contents:\n got %v\nwant %v", got, before)
		}
		// The change feed of every retained version is untouched: the
		// optimize commit changes no data, so it adds no entry to the feed.
		if got := feed(t, loc); !slices.EqualFunc(got, beforeFeed, maps.Equal) {
			t.Fatalf("optimize changed the change feed:\n got %v\nwant %v", got, beforeFeed)
		}
	})
}

func TestOptimizeDropsCancelledRows(t *testing.T) {
	eachLocation(t, func(t *testing.T, loc string) {
		gone := rec{K: 1, V: "gone"}
		stays := rec{K: 2, V: "stays"}
		commitEach(t, loc,
			zset.Batch[rec]{{Row: gone, Weight: 1}},
			zset.Batch[rec]{{Row: stays, Weight: 1}},
			zset.Batch[rec]{{Row: gone, Weight: -1}})

		result, err := table.Optimize(t.Context(), loc, table.TargetFileSize(1<<20))
		if err != nil {
			t.Fatal(err)
		}
		if result.FilesWritten != 1 {
			t.Fatalf("optimize wrote %d files, want 1", result.FilesWritten)
		}
		if result.ChangesRemoved != 2 {
			t.Fatalf("optimize removed %d changes, want 2 (the row and its retraction)", result.ChangesRemoved)
		}
		live := liveFiles(t, loc)
		if len(live) != 1 || live[0].Rows != 1 {
			t.Fatalf("live files after optimize = %v, want one file of one change", live)
		}
		want := map[rec]int64{stays: 1}
		if got := snapshotMap(t, loc); !maps.Equal(got, want) {
			t.Fatalf("contents after optimize = %v, want %v", got, want)
		}
	})
}

// A group of files is only part of the table, so a row whose weight is
// negative within the group is normal: the rest of the table holds what
// balances it. The merged file must keep that negative weight.
func TestOptimizeKeepsNegativeWeightsInAGroup(t *testing.T) {
	eachLocation(t, func(t *testing.T, loc string) {
		// A first commit of 20 rows is above the target, so it is left
		// alone; the two small commits after it are packed together, and
		// one of them takes a row of the big file back.
		big := manyRows(0, 20)
		taken := big[0].Row
		commitEach(t, loc,
			big,
			zset.Batch[rec]{{Row: taken, Weight: -1}},
			zset.Batch[rec]{{Row: rec{K: 99, V: "new"}, Weight: 1}})
		before := snapshotMap(t, loc)

		result, err := table.Optimize(t.Context(), loc, table.TargetFileSize(120))
		if err != nil {
			t.Fatal(err)
		}
		if result.FilesRewritten != 2 || result.FilesWritten != 1 {
			t.Fatalf("optimize rewrote %d files into %d, want 2 into 1", result.FilesRewritten, result.FilesWritten)
		}
		if got := snapshotMap(t, loc); !maps.Equal(got, before) {
			t.Fatalf("optimize changed the contents:\n got %v\nwant %v", got, before)
		}
		if _, ok := before[taken]; ok {
			t.Fatalf("the test needs the taken row to be gone from the contents: %v", before)
		}
	})
}

func TestOptimizeLeavesNothingToDo(t *testing.T) {
	eachLocation(t, func(t *testing.T, loc string) {
		commitEach(t, loc, manyRows(0, 3))
		// One live file: nothing to pack.
		result, err := table.Optimize(t.Context(), loc, table.TargetFileSize(1<<20))
		if err != nil {
			t.Fatal(err)
		}
		if result.Version != 0 {
			t.Fatalf("optimize of a one-file table wrote version %d, want none", result.Version)
		}
		// Files at or above the target are left alone.
		commitEach(t, loc, manyRows(10, 3))
		if result, err = table.Optimize(t.Context(), loc, table.TargetFileSize(1)); err != nil {
			t.Fatal(err)
		}
		if result.Version != 0 {
			t.Fatalf("optimize of large files wrote version %d, want none", result.Version)
		}
	})
}

func TestOptimizeEmptyTable(t *testing.T) {
	eachLocation(t, func(t *testing.T, loc string) {
		result, err := table.Optimize(t.Context(), loc)
		if err != nil {
			t.Fatal(err)
		}
		if result.Version != 0 {
			t.Fatalf("optimize of a table with no commits wrote version %d", result.Version)
		}
	})
}

// After optimize the writer keeps committing from the version optimize
// wrote, and its epoch bookkeeping survives.
func TestOptimizeThenCommit(t *testing.T) {
	eachLocation(t, func(t *testing.T, loc string) {
		writer := commitEach(t, loc, manyRows(0, 2), manyRows(2, 2), manyRows(4, 2))
		if _, err := table.Optimize(t.Context(), loc, table.TargetFileSize(1<<20)); err != nil {
			t.Fatal(err)
		}
		epoch, committedBefore, err := writer.LastEpoch(t.Context())
		if err != nil || !committedBefore || epoch != 3 {
			t.Fatalf("last epoch after optimize = %d, %v, %v; want 3, true, nil", epoch, committedBefore, err)
		}
		version, committed := mustCommit(t, writer, 4, manyRows(6, 2))
		if !committed || version != 5 {
			t.Fatalf("commit after optimize = %d, %v; want version 5, committed", version, committed)
		}
		want := zset.ToMap(slices.Concat(manyRows(0, 6), manyRows(6, 2)))
		if got := snapshotMap(t, loc); !maps.Equal(got, want) {
			t.Fatalf("contents = %v, want %v", got, want)
		}
	})
}

// A table that was optimized after a retraction must not be previewed from
// the live files in order: the merged file holds a negative weight.
func TestOptimizePreviewAfterRetraction(t *testing.T) {
	eachLocation(t, func(t *testing.T, loc string) {
		writer := mustOpen(t, loc, writerA)
		rows := manyRows(0, 6)
		mustCommit(t, writer, 1, rows)
		mustCommit(t, writer, 2, zset.Batch[rec]{{Row: rows[0].Row, Weight: -1}})
		mustCommit(t, writer, 3, zset.Batch[rec]{{Row: rec{K: 99, V: "new"}, Weight: 1}})
		if _, err := table.Optimize(t.Context(), loc, table.TargetFileSize(100)); err != nil {
			t.Fatal(err)
		}
		snapshot := snapshotMap(t, loc)
		var total int64
		for _, weight := range snapshot {
			total += weight
		}
		if total != 6 {
			t.Fatalf("live rows after optimize = %d, want 6", total)
		}
		if _, present := snapshot[rows[0].Row]; present {
			t.Fatalf("the retracted row is still in the contents: %v", snapshot)
		}
	})
}

func TestOptimizeDynamicTable(t *testing.T) {
	eachLocation(t, func(t *testing.T, loc string) {
		schema := row.MustSchema(col("id", row.KindInt), col("name", row.KindString))
		writer := mustOpen(t, loc, writerA)
		for i := range 10 {
			batch := zset.Batch[row.Row]{{Row: row.Make(row.Int(int64(i)), row.String("n")), Weight: 1}}
			commitRows(t, writer, uint64(i+1), schema, batch)
		}
		// Take one row back, so the table holds a retraction to merge.
		commitRows(t, writer, 11, schema,
			zset.Batch[row.Row]{{Row: row.Make(row.Int(0), row.String("n")), Weight: -1}})
		beforeSchema, before := rowSnapshot(t, loc)

		result, err := table.Optimize(t.Context(), loc, table.TargetFileSize(200))
		if err != nil {
			t.Fatal(err)
		}
		if result.FilesWritten == 0 || result.FilesWritten >= result.FilesRewritten {
			t.Fatalf("optimize rewrote %d files into %d", result.FilesRewritten, result.FilesWritten)
		}
		gotSchema, got := rowSnapshot(t, loc)
		if !maps.Equal(got, before) {
			t.Fatalf("optimize changed the contents:\n got %v\nwant %v", got, before)
		}
		if gotSchema.String() != beforeSchema.String() {
			t.Fatalf("optimize changed the schema: %v, want %v", gotSchema, beforeSchema)
		}
		// The writer still sees a dynamic table and can commit on top.
		commitRows(t, writer, 12, schema,
			zset.Batch[row.Row]{{Row: row.Make(row.Int(42), row.String("n")), Weight: 1}})
	})
}

// Optimize runs beside a writer: both commit, and the contents are what
// the writer wrote.
func TestOptimizeBesideAWriter(t *testing.T) {
	eachLocation(t, func(t *testing.T, loc string) {
		writer := commitEach(t, loc, manyRows(0, 2), manyRows(2, 2), manyRows(4, 2))
		var wait sync.WaitGroup
		wait.Go(func() {
			for epoch := uint64(4); epoch <= 12; epoch++ {
				if _, _, err := writer.Commit(t.Context(), epoch, changes(manyRows(int(epoch)*10, 2))); err != nil {
					t.Errorf("commit epoch %d: %v", epoch, err)
					return
				}
			}
		})
		var result table.OptimizeResult
		var optimizeErr error
		wait.Go(func() {
			result, optimizeErr = table.Optimize(t.Context(), loc, table.TargetFileSize(200))
		})
		wait.Wait()
		if optimizeErr != nil {
			t.Fatal(optimizeErr)
		}
		if result.Version == 0 {
			t.Fatal("optimize found nothing to do beside a writer")
		}
		want := zset.ToMap(manyRows(0, 6))
		for epoch := 4; epoch <= 12; epoch++ {
			for stored, weight := range zset.ToMap(manyRows(epoch*10, 2)) {
				want[stored] += weight
			}
		}
		if got := snapshotMap(t, loc); !maps.Equal(got, want) {
			t.Fatalf("contents after optimize beside a writer:\n got %v\nwant %v", got, want)
		}
	})
}

// Both maintenance paths must match the original typed snapshot, signed
// history and writer cursor, even after reopening the table.
func TestTypedMaintenance(t *testing.T) {
	for _, operation := range []string{"compact", "optimize then checkpoint"} {
		t.Run(operation, func(t *testing.T) {
			eachLocation(t, func(t *testing.T, loc string) {
				ctx := t.Context()
				first, second := rec{1, "<a&>"}, rec{2, "b"}
				commitEach(t, loc, zset.Insert(first, first, second), zset.Delete(second), nil)
				before := feed(t, loc)
				if operation == "compact" {
					if err := table.Compact(ctx, loc); err != nil {
						t.Fatal(err)
					}
				} else {
					optimizeAndCheckpoint(t, loc)
				}
				log, err := table.Log(ctx, loc)
				if err != nil {
					t.Fatal(err)
				}
				last := log[len(log)-1]
				if !last.Checkpoint || last.DataChange || last.Retractions || len(last.Adds) != 1 || last.Adds[0].Rows != 1 || *last.Rows != 2 {
					t.Fatalf("checkpoint = %+v", last)
				}
				if got := snapshotMap(t, loc); !maps.Equal(got, map[rec]int64{first: 2}) {
					t.Fatalf("snapshot = %v", got)
				}
				if got := feed(t, loc); !slices.EqualFunc(got, before, maps.Equal) {
					t.Fatalf("feed = %v, want %v", got, before)
				}
				reopened := mustOpen(t, loc, writerA)
				if version, committed := mustCommit(t, reopened, 3, zset.Insert(second)); committed || version != 3 {
					t.Fatalf("replayed empty epoch = (%d, %v)", version, committed)
				}
			})
		})
	}
}

func optimizeAndCheckpoint(t *testing.T, loc string) {
	t.Helper()
	if _, err := table.Optimize(t.Context(), loc); err != nil {
		t.Fatal(err)
	}
	if _, err := table.Checkpoint(t.Context(), loc); err != nil {
		t.Fatal(err)
	}
}
