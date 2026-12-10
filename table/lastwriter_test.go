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
		want := func(what string, w *table.Writer, id table.WriterID, ok bool) {
			t.Helper()
			got, gotOK, err := w.LastWriter(ctx)
			if err != nil || got != id || gotOK != ok {
				t.Fatalf("%s: LastWriter = (%+v, %v, %v), want (%+v, %v)", what, got, gotOK, err, id, ok)
			}
		}
		a := mustOpen(t, loc, writerA)
		want("a table with no commits", a, table.WriterID{}, false)

		mustCommit(t, a, 1, zset.Insert(rec{1, "a"}))
		mustCommit(t, a, 2, zset.Insert(rec{2, "b"}))
		want("after its own commits", a, writerA, true)

		b := mustOpen(t, loc, writerB)
		want("another writer reading the log", b, writerA, true)
		mustCommit(t, b, 1, zset.Insert(rec{3, "c"}))
		want("after the other writer committed", b, writerB, true)
		want("as the first writer sees it", a, writerB, true)

		// A compaction commit names no writer. The checkpoint it writes
		// records every writer's last commit, so a writer that starts
		// from it still finds who wrote last.
		if err := table.Compact(ctx, loc); err != nil {
			t.Fatal(err)
		}
		want("after a compaction", mustOpen(t, loc, writerA), writerB, true)
		want("after a compaction, for the writer that wrote last", mustOpen(t, loc, writerB), writerB, true)

		// A commit after the compaction is the latest again.
		a2 := mustOpen(t, loc, writerA)
		mustCommit(t, a2, 3, zset.Insert(rec{4, "d"}))
		want("after a commit on top of the checkpoint", a2, writerA, true)
		want("as a fresh writer reads it", mustOpen(t, loc, writerB), writerA, true)
	})
}
