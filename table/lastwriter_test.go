package table_test

import (
	"testing"

	"github.com/uhstray-io/stream/table"
	"github.com/uhstray-io/stream/zset"
)

// TestLastWriter: who wrote the table last, which is how the engine tells
// a renamed pipeline from the one that owns the data.
func TestLastWriter(t *testing.T) {
	writerB := table.WriterID{Pipeline: "q", Table: "b"}
	eachLocation(t, func(t *testing.T, loc string) {
		ctx := t.Context()
		want := func(what string, writer *table.Writer, wantID table.WriterID, wantOK bool) {
			t.Helper()
			got, gotOK, err := writer.LastWriter(ctx)
			if err != nil || got != wantID || gotOK != wantOK {
				t.Fatalf("%s: LastWriter = (%+v, %v, %v), want (%+v, %v)", what, got, gotOK, err, wantID, wantOK)
			}
		}
		first := mustOpen(t, loc, writerA)
		want("a table with no commits", first, table.WriterID{}, false)

		mustCommit(t, first, 1, zset.Insert(rec{1, "a"}))
		mustCommit(t, first, 2, zset.Insert(rec{2, "b"}))
		want("after its own commits", first, writerA, true)

		second := mustOpen(t, loc, writerB)
		want("another writer reading the log", second, writerA, true)
		mustCommit(t, second, 1, zset.Insert(rec{3, "c"}))
		want("after the other writer committed", second, writerB, true)
		want("as the first writer sees it", first, writerB, true)

		// A compaction commit names no writer. The checkpoint it writes
		// records every writer's last commit, so a writer that starts
		// from it still finds who wrote last.
		if err := table.Compact(ctx, loc); err != nil {
			t.Fatal(err)
		}
		want("after a compaction", mustOpen(t, loc, writerA), writerB, true)
		want("after a compaction, for the writer that wrote last", mustOpen(t, loc, writerB), writerB, true)

		// A commit after the compaction is the latest again.
		firstAgain := mustOpen(t, loc, writerA)
		mustCommit(t, firstAgain, 3, zset.Insert(rec{4, "d"}))
		want("after a commit on top of the checkpoint", firstAgain, writerA, true)
		want("as a fresh writer reads it", mustOpen(t, loc, writerB), writerA, true)
	})
}
