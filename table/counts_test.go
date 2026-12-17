package table_test

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/table"
	"github.com/uhstray-io/stream/zset"
)

// scanRows is the live row count by a full scan: the sum of the weights.
func scanRows(t *testing.T, loc string) int64 {
	t.Helper()
	snapshot, err := table.Read(t.Context(), loc)
	if err != nil {
		t.Fatal(err)
	}
	var n int64
	for _, c := range snapshot.Rows {
		n += c.Weight
	}
	return n
}

// checkCounts checks the latest commit's counts against a full scan and
// against the delta it committed.
func checkCounts(t *testing.T, loc string, step string, added, removed int64) {
	t.Helper()
	log, err := table.Log(t.Context(), loc)
	if err != nil {
		t.Fatal(err)
	}
	c := log[len(log)-1]
	if c.Rows == nil || *c.Rows != scanRows(t, loc) || c.RowsAdded != added || c.RowsRemoved != removed {
		t.Fatalf("%s: version %d rows=%v +%d -%d; want rows=%d +%d -%d", step, c.Version, deref(c.Rows), c.RowsAdded, c.RowsRemoved, scanRows(t, loc), added, removed)
	}
}

func deref(p *int64) any {
	if p == nil {
		return nil
	}
	return *p
}

func TestRowCounts(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	loc := fileURL(dir)
	s := row.MustSchema(col("id", row.KindInt), col("v", row.KindString))
	r := func(id int64, v string) row.Row { return row.Make(row.Int(id), row.String(v)) }
	w, err := table.OpenWriter(ctx, loc, table.WriterID{Pipeline: "p", Table: "t"})
	if err != nil {
		t.Fatal(err)
	}

	// Inserts, one row twice (weight 2).
	ins := zset.Insert(r(1, "a"), r(2, "b"), r(3, "c"), r(4, "d"))
	ins = append(ins, zset.Change[row.Row]{Row: r(5, "e"), Weight: 2})
	commitRows(t, w, 1, s, ins)
	checkCounts(t, loc, "inserts", 6, 0)

	// Retractions.
	commitRows(t, w, 2, s, zset.Delete(r(1, "a"), r(2, "b")))
	checkCounts(t, loc, "retractions", 0, 2)

	// CDC updates: each is a retraction of the old row and an insert of
	// the new one; one key is deleted outright.
	upd := zset.Delete(r(3, "c"), r(4, "d"))
	upd = append(upd, zset.Insert(r(3, "c2"))...)
	commitRows(t, w, 3, s, upd)
	checkCounts(t, loc, "updates", 1, 2)

	// An empty delta keeps the count.
	commitRows(t, w, 4, s, nil)
	checkCounts(t, loc, "empty delta", 0, 0)

	// Compaction keeps the count on its checkpoint.
	optimizeAndCheckpoint(t, loc)
	checkCounts(t, loc, "compaction", 0, 0)
	commitRows(t, w, 5, s, zset.Insert(r(6, "f")))
	checkCounts(t, loc, "after compaction", 1, 0)

	// Every commit records its counts, so a log entry without them is
	// corrupt, and readers and writers refuse it rather than guess.
	logs, _ := filepath.Glob(filepath.Join(dir, "_log", "*.json"))
	for _, p := range logs {
		data, err := os.ReadFile(p)
		if err != nil {
			t.Fatal(err)
		}
		var m map[string]any
		if err := json.Unmarshal(data, &m); err != nil {
			t.Fatal(err)
		}
		delete(m, "rows")
		data, _ = json.Marshal(m)
		if err := os.WriteFile(p, data, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := table.Log(ctx, loc); err == nil || !strings.Contains(err.Error(), "no row count") {
		t.Fatalf("Log of a table whose commits lost their counts gave %v; want a corrupt-table error", err)
	}
	w2, err := table.OpenWriter(ctx, loc, table.WriterID{Pipeline: "p", Table: "t"})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := w2.CommitRows(ctx, 6, s, zset.Delete(r(6, "f"))); err == nil || !strings.Contains(err.Error(), "no row count") {
		t.Fatalf("a commit on a table whose commits lost their counts gave %v; want a corrupt-table error", err)
	}

	// A full refresh: drop, then write the table again from scratch.
	if err := table.Drop(ctx, loc); err != nil {
		t.Fatal(err)
	}
	commitRows(t, w2, 7, s, zset.Insert(r(9, "z")))
	checkCounts(t, loc, "full refresh", 1, 0)
	if log, _ := table.Log(ctx, loc); len(log) != 1 || *log[0].Rows != 1 {
		t.Fatalf("after the full refresh the log is %v", log)
	}
}

// Typed tables (Commit) and their compaction count the same way.
func TestRowCountsTyped(t *testing.T) {
	ctx := t.Context()
	loc := fileURL(t.TempDir())
	w, err := table.OpenWriter(ctx, loc, table.WriterID{Pipeline: "p", Table: "t"})
	if err != nil {
		t.Fatal(err)
	}
	commit := func(epoch uint64, b zset.Batch[int]) {
		t.Helper()
		if _, _, err := w.Commit(ctx, epoch, func(yield func(any, int64) bool) {
			for _, c := range b {
				if !yield(c.Row, c.Weight) {
					return
				}
			}
		}); err != nil {
			t.Fatal(err)
		}
	}
	live := func() int64 {
		b, err := table.ReadTyped[int](ctx, loc)
		if err != nil {
			t.Fatal(err)
		}
		var n int64
		for _, c := range b {
			n += c.Weight
		}
		return n
	}
	commit(1, zset.Insert(1, 2, 3))
	commit(2, append(zset.Delete(1), zset.Insert(4)...))
	optimizeAndCheckpoint(t, loc)
	log, err := table.Log(ctx, loc)
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range log {
		t.Logf("v%d rows=%v +%d -%d", c.Version, deref(c.Rows), c.RowsAdded, c.RowsRemoved)
	}
	if last := log[len(log)-1]; !last.Checkpoint || *last.Rows != live() || live() != 3 || log[1].RowsAdded != 1 || log[1].RowsRemoved != 1 {
		t.Fatalf("typed counts wrong: %+v", log)
	}
}

func TestReadLimit(t *testing.T) {
	ctx := t.Context()
	s := row.MustSchema(col("id", row.KindInt))
	ids := func(from, to int64) zset.Batch[row.Row] {
		var b zset.Batch[row.Row]
		for i := from; i < to; i++ {
			b = append(b, zset.Insert(row.Make(row.Int(i)))...)
		}
		return b
	}
	open := func(loc string) *table.Writer {
		w, err := table.OpenWriter(ctx, loc, table.WriterID{Pipeline: "p", Table: "t"})
		if err != nil {
			t.Fatal(err)
		}
		return w
	}
	sum := func(b zset.Batch[row.Row]) (n int64) {
		for _, c := range b {
			n += c.Weight
		}
		return n
	}

	// No table yet.
	if preview, err := table.Read(ctx, fileURL(t.TempDir()), table.Limit(5)); err != nil || preview.Schema != nil || preview.Version != 0 || len(preview.Rows) != 0 || preview.Total != 0 {
		t.Fatalf("empty preview = %+v %v", preview, err)
	}

	// Append-only: the preview stops after the first file. Deleting a
	// later data file proves that it is not read.
	dir := t.TempDir()
	loc := fileURL(dir)
	w := open(loc)
	for e := range int64(3) {
		commitRows(t, w, uint64(e+1), s, ids(e*10, e*10+10))
	}
	log, _ := table.Log(ctx, loc)
	if err := os.Remove(filepath.Join(dir, log[2].Adds[0].Path)); err != nil {
		t.Fatal(err)
	}
	preview, err := table.Read(ctx, loc, table.Limit(5))
	if err != nil || preview.Schema == nil || preview.Schema.Len() != 1 || preview.Version != 3 || preview.Total != 30 || !zset.Equal(preview.Rows, ids(0, 5)) {
		t.Fatalf("append-only preview = %+v %v", preview, err)
	}

	// With removals it consolidates: the rows match a full read.
	loc = fileURL(t.TempDir())
	w = open(loc)
	commitRows(t, w, 1, s, ids(0, 10))
	commitRows(t, w, 2, s, zset.Delete(row.Make(row.Int(0)), row.Make(row.Int(1)), row.Make(row.Int(2)), row.Make(row.Int(3))))
	extra := zset.Batch[row.Row]{{Row: row.Make(row.Int(42)), Weight: 2}}
	commitRows(t, w, 3, s, extra)
	snap, err := table.Read(ctx, loc)
	if err != nil {
		t.Fatal(err)
	}
	preview, err = table.Read(ctx, loc, table.Limit(100))
	if err != nil || preview.Version != 3 || preview.Total != 8 || preview.Total != sum(snap.Rows) || !zset.Equal(preview.Rows, snap.Rows) {
		t.Fatalf("preview with removals = %+v %v; snapshot %v", preview, err, snap)
	}
	// limit counts rows: the weight-2 row is cut to 1.
	preview, err = table.Read(ctx, loc, table.Limit(7))
	if err != nil || preview.Total != 8 || sum(preview.Rows) != 7 || preview.Rows[len(preview.Rows)-1].Weight != 1 {
		t.Fatalf("preview limit 7 = %+v %v", preview, err)
	}

	// After compaction there are no removals in the live files again.
	optimizeAndCheckpoint(t, loc)
	preview, err = table.Read(ctx, loc, table.Limit(3))
	if err != nil || preview.Version != 5 || preview.Total != 8 || sum(preview.Rows) != 3 {
		t.Fatalf("preview after compaction = %+v %v", preview, err)
	}
}
