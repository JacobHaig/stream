package table_test

import (
	"cmp"
	"encoding/json"
	"io"
	"maps"
	"slices"
	"strings"
	"testing"

	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/storage"
	"github.com/uhstray-io/stream/table"
	"github.com/uhstray-io/stream/table/internal/rowblock"
	"github.com/uhstray-io/stream/zset"
)

// storedChanges decodes the data file at path of the table at loc with
// the block format's own decoder, so a test sees exactly what is on disk
// and not what the table package makes of it. A file that is not a block
// file, or whose name does not say it is one, fails the test.
func storedChanges(t *testing.T, loc, path string) zset.Batch[row.Row] {
	t.Helper()
	if !strings.HasSuffix(path, rowblock.Extension) {
		t.Fatalf("data file %s does not end in %s", path, rowblock.Extension)
	}
	bucket, err := storage.Open(t.Context(), loc)
	if err != nil {
		t.Fatal(err)
	}
	file, err := bucket.Open(t.Context(), path)
	if err != nil {
		t.Fatal(err)
	}
	data, err := io.ReadAll(file)
	file.Close()
	if err != nil {
		t.Fatal(err)
	}
	if !rowblock.IsBlockFile(data) {
		t.Fatalf("data file %s is not a block file: it starts %q", path, data[:min(len(data), 16)])
	}
	var decoder rowblock.Decoder
	changes, err := rowblock.DecodeFile(&decoder, data, nil)
	if err != nil {
		t.Fatalf("decode data file %s: %v", path, err)
	}
	return changes
}

// storedRecs decodes the stored changes of a typed table as rec: each row
// holds one Bytes value, the JSON encoding of the user's row.
func storedRecs(t *testing.T, stored zset.Batch[row.Row]) zset.Batch[rec] {
	t.Helper()
	out := make(zset.Batch[rec], 0, len(stored))
	for _, change := range stored {
		if change.Row.Len() != 1 || change.Row.Get(0).Kind() != row.KindBytes {
			t.Fatalf("a typed row is stored as %v; want one Bytes value", change.Row)
		}
		var value rec
		if err := json.Unmarshal(change.Row.Get(0).Bytes(), &value); err != nil {
			t.Fatal(err)
		}
		out = append(out, zset.Change[rec]{Row: value, Weight: change.Weight})
	}
	return out
}

// latestAdds returns the data files the latest commit of the table at loc
// added, and checks that commit is of operation.
func latestAdds(t *testing.T, loc, operation string) []table.AddFile {
	t.Helper()
	commit := latestCommit(t, loc)
	if cmp.Or(commit.Operation, table.OperationWrite) != operation {
		t.Fatalf("the latest commit is %q, want %q", commit.Operation, operation)
	}
	if len(commit.Adds) == 0 {
		t.Fatalf("the %s commit added no file", operation)
	}
	return commit.Adds
}

// typedEpochs are the commits the typed tests write: weights above 1, a
// retraction of an earlier row, and a row that cancels out within the
// table.
func typedEpochs() []zset.Batch[rec] {
	one, two, three, four := rec{1, "one"}, rec{2, "two"}, rec{3, "three"}, rec{4, "four <&>"}
	return []zset.Batch[rec]{
		{{Row: one, Weight: 2}, {Row: two, Weight: 1}},
		{{Row: three, Weight: 1}},
		{{Row: one, Weight: -1}, {Row: four, Weight: 3}},
		{{Row: three, Weight: -1}, {Row: two, Weight: 2}},
	}
}

// Every typed commit writes a block file, and its rows are the JSON of
// the user's rows with their weights.
func TestTypedCommitsWriteBlockFiles(t *testing.T) {
	eachLocation(t, func(t *testing.T, loc string) {
		writer := mustOpen(t, loc, writerA)
		for index, epoch := range typedEpochs() {
			mustCommit(t, writer, uint64(index+1), epoch)
			adds := latestAdds(t, loc, table.OperationWrite)
			if len(adds) != 1 {
				t.Fatalf("epoch %d added %d files, want 1", index+1, len(adds))
			}
			if got := storedRecs(t, storedChanges(t, loc, adds[0].Path)); !slices.Equal(got, epoch) {
				t.Fatalf("epoch %d is stored as %v, want %v", index+1, got, epoch)
			}
		}
	})
}

// Optimize and Compact write block files, for typed and dynamic tables
// alike, and what they store is the consolidated changes of the files
// they replace: row for row, in the order rows first appear, weights
// included. The table's contents and its change feed do not change.
func TestMaintenanceWritesBlockFiles(t *testing.T) {
	operations := []struct {
		name string
		run  func(t *testing.T, loc string)
	}{{
		name: table.OperationOptimize,
		run: func(t *testing.T, loc string) {
			if _, err := table.Optimize(t.Context(), loc, table.TargetFileSize(1<<20)); err != nil {
				t.Fatal(err)
			}
		},
	}, {
		name: table.OperationCompact,
		run: func(t *testing.T, loc string) {
			if err := table.Compact(t.Context(), loc); err != nil {
				t.Fatal(err)
			}
		},
	}}
	for _, operation := range operations {
		t.Run(operation.name+"/typed", func(t *testing.T) {
			eachLocation(t, func(t *testing.T, loc string) {
				epochs := typedEpochs()
				commitEach(t, loc, epochs...)
				beforeRows, beforeFeed := snapshotMap(t, loc), feed(t, loc)

				operation.run(t, loc)

				adds := latestAdds(t, loc, operation.name)
				if len(adds) != 1 {
					t.Fatalf("%s wrote %d files, want 1", operation.name, len(adds))
				}
				want := zset.Consolidate(slices.Concat(epochs...))
				if got := storedRecs(t, storedChanges(t, loc, adds[0].Path)); !slices.Equal(got, want) {
					t.Fatalf("%s stored\n %v\nwant\n %v", operation.name, got, want)
				}
				if got := snapshotMap(t, loc); !maps.Equal(got, beforeRows) {
					t.Fatalf("%s changed the contents:\n got %v\nwant %v", operation.name, got, beforeRows)
				}
				if got := feed(t, loc); !slices.EqualFunc(got, beforeFeed, maps.Equal) {
					t.Fatalf("%s changed the change feed:\n got %v\nwant %v", operation.name, got, beforeFeed)
				}
			})
		})
		t.Run(operation.name+"/dynamic", func(t *testing.T) {
			eachLocation(t, func(t *testing.T, loc string) {
				narrow := row.MustSchema(col("id", row.KindInt), col("name", row.KindString))
				wide := row.MustSchema(col("id", row.KindInt), col("name", row.KindString), col("score", row.KindFloat))
				first := row.Make(row.Int(1), row.String("a"))
				second := row.Make(row.Int(2), row.String("b"))
				third := row.Make(row.Int(3), row.String("c"), row.Float(0.5))
				epochs := []struct {
					schema  *row.Schema
					changes zset.Batch[row.Row]
				}{
					{narrow, zset.Batch[row.Row]{{Row: first, Weight: 2}, {Row: second, Weight: 1}}},
					// The schema grows: first, stored under it, is the
					// same row as first stored under the narrow one.
					{wide, zset.Batch[row.Row]{{Row: third, Weight: 4}, {Row: first, Weight: -1}}},
					{wide, zset.Batch[row.Row]{{Row: second, Weight: -1}, {Row: third, Weight: -1}}},
				}
				writer := mustOpen(t, loc, writerA)
				var all zset.Batch[row.Row]
				for index, epoch := range epochs {
					commitRows(t, writer, uint64(index+1), epoch.schema, epoch.changes)
					all = append(all, epoch.changes...)
				}
				_, before := rowSnapshot(t, loc)

				operation.run(t, loc)

				adds := latestAdds(t, loc, operation.name)
				if len(adds) != 1 {
					t.Fatalf("%s wrote %d files, want 1", operation.name, len(adds))
				}
				want := zset.Consolidate(all)
				if got := storedChanges(t, loc, adds[0].Path); !slices.Equal(got, want) {
					t.Fatalf("%s stored\n %v\nwant\n %v", operation.name, got, want)
				}
				if _, got := rowSnapshot(t, loc); !maps.Equal(got, before) {
					t.Fatalf("%s changed the contents:\n got %v\nwant %v", operation.name, got, before)
				}
			})
		})
	}
}

// Optimize rewrites only some of the live files, so a row whose weight
// across the group is negative is stored with that negative weight, and
// the file left alone balances it.
func TestOptimizeStoresANegativeWeightOfAGroup(t *testing.T) {
	eachLocation(t, func(t *testing.T, loc string) {
		writer := commitEach(t, loc, manyRows(0, 200))
		big := liveFiles(t, loc)[0]
		taken := manyRows(0, 1)[0].Row
		mustCommit(t, writer, 2, zset.Batch[rec]{{Row: taken, Weight: -1}})
		mustCommit(t, writer, 3, manyRows(500, 1))
		before := snapshotMap(t, loc)

		// The first file is the target size, so it is left alone and the
		// two small ones are merged.
		result, err := table.Optimize(t.Context(), loc, table.TargetFileSize(big.Bytes))
		if err != nil {
			t.Fatal(err)
		}
		if result.FilesRewritten != 2 || result.FilesWritten != 1 {
			t.Fatalf("optimize rewrote %d files into %d, want 2 into 1", result.FilesRewritten, result.FilesWritten)
		}
		adds := latestAdds(t, loc, table.OperationOptimize)
		want := zset.Batch[rec]{{Row: taken, Weight: -1}, manyRows(500, 1)[0]}
		if got := storedRecs(t, storedChanges(t, loc, adds[0].Path)); !slices.Equal(got, want) {
			t.Fatalf("optimize stored %v, want %v", got, want)
		}
		if got := snapshotMap(t, loc); !maps.Equal(got, before) {
			t.Fatalf("optimize changed the contents:\n got %v\nwant %v", got, before)
		}
	})
}
