package table_test

import (
	"testing"

	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/table"
	"github.com/uhstray-io/stream/zset"
)

// TestRowChunks: the chunks of a table sum to its snapshot, no chunk is
// larger than asked, and stopping early is clean. It covers an append-only
// table (streamed from the files), a table with a removal (consolidated
// first), and the same table after compaction (streamed again).
func TestRowChunks(t *testing.T) {
	ctx := t.Context()
	s := row.MustSchema(col("id", row.KindInt))
	ids := func(from, to int64) zset.Batch[row.Row] {
		var b zset.Batch[row.Row]
		for i := from; i < to; i++ {
			b = append(b, zset.Insert(row.Make(row.Int(i)))...)
		}
		return b
	}
	check := func(step, loc string, n int) {
		t.Helper()
		_, snap, err := table.RowSnapshot(ctx, loc)
		if err != nil {
			t.Fatal(err)
		}
		sc, chunks, err := table.RowChunks(ctx, loc, n)
		if err != nil || sc == nil || sc.Len() != 1 {
			t.Fatalf("%s: RowChunks = %v, %v", step, sc, err)
		}
		var all zset.Batch[row.Row]
		for b, err := range chunks {
			if err != nil {
				t.Fatalf("%s: %v", step, err)
			}
			if len(b) == 0 || len(b) > n {
				t.Fatalf("%s: chunk of %d changes, want 1 to %d", step, len(b), n)
			}
			all = append(all, b...)
		}
		if got := zset.Consolidate(all); !zset.Equal(got, snap) {
			t.Fatalf("%s: chunks sum to %v, want %v", step, got, snap)
		}
		for b, err := range chunks { // stop after the first chunk
			if err != nil || len(b) == 0 {
				t.Fatalf("%s: first chunk %v, %v", step, b, err)
			}
			break
		}
	}

	loc := "file://" + t.TempDir()
	w, err := table.OpenWriter(ctx, loc, table.WriterID{Pipeline: "p", Table: "t"})
	if err != nil {
		t.Fatal(err)
	}
	for e := range int64(4) {
		commitRows(t, w, uint64(e+1), s, ids(e*10, e*10+10))
	}
	commitRows(t, w, 5, s, ids(3, 5)) // the same rows again: weight 2
	check("append-only", loc, 7)
	check("append-only, one chunk", loc, 1000)

	commitRows(t, w, 6, s, zset.Delete(row.Make(row.Int(0)), row.Make(row.Int(3))))
	check("with a removal", loc, 7)

	if err := table.Compact(ctx, loc); err != nil {
		t.Fatal(err)
	}
	check("compacted", loc, 7)
}
