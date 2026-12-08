package table_test

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/table"
	"github.com/uhstray-io/stream/zset"
)

// scanRows is the live row count by a full scan: the sum of the weights.
func scanRows(t *testing.T, loc string) int64 {
	t.Helper()
	_, b, err := table.RowSnapshot(t.Context(), loc)
	if err != nil {
		t.Fatal(err)
	}
	var n int64
	for _, c := range b {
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
	loc := "file://" + dir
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
	if err := table.Compact(ctx, loc); err != nil {
		t.Fatal(err)
	}
	checkCounts(t, loc, "compaction", 0, 0)
	commitRows(t, w, 5, s, zset.Insert(r(6, "f")))
	checkCounts(t, loc, "after compaction", 1, 0)

	// A table written before counts existed: strip them from the log.
	// Log computes them from the data files, and a new writer's next
	// commit records the right count again.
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
		delete(m, "rowsAdded")
		delete(m, "rowsRemoved")
		data, _ = json.Marshal(m)
		if err := os.WriteFile(p, data, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	legacy, err := table.Log(ctx, loc)
	if err != nil {
		t.Fatal(err)
	}
	want := []int64{6, 4, 3, 3, 3, 4}
	for i, c := range legacy {
		if c.Rows == nil || *c.Rows != want[i] {
			t.Fatalf("legacy version %d rows = %v, want %d", c.Version, deref(c.Rows), want[i])
		}
	}
	if legacy[2].RowsAdded != 1 || legacy[2].RowsRemoved != 2 {
		t.Fatalf("legacy version 3 = +%d -%d, want +1 -2", legacy[2].RowsAdded, legacy[2].RowsRemoved)
	}
	w2, err := table.OpenWriter(ctx, loc, table.WriterID{Pipeline: "p", Table: "t"})
	if err != nil {
		t.Fatal(err)
	}
	commitRows(t, w2, 6, s, zset.Delete(r(6, "f")))
	checkCounts(t, loc, "after legacy", 0, 1)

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
	loc := "file://" + t.TempDir()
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
		b, err := table.SnapshotBatch[int](ctx, loc)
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
	if err := table.Compact(ctx, loc); err != nil {
		t.Fatal(err)
	}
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

func TestRowPreview(t *testing.T) {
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
	if sc, v, rows, total, err := table.RowPreview(ctx, "file://"+t.TempDir(), 5); err != nil || sc != nil || v != 0 || len(rows) != 0 || total != 0 {
		t.Fatalf("empty preview = %v %d %v %d %v", sc, v, rows, total, err)
	}

	// Append-only: the preview stops after the first file. Deleting a
	// later data file proves that it is not read.
	dir := t.TempDir()
	loc := "file://" + dir
	w := open(loc)
	for e := range int64(3) {
		commitRows(t, w, uint64(e+1), s, ids(e*10, e*10+10))
	}
	log, _ := table.Log(ctx, loc)
	if err := os.Remove(filepath.Join(dir, log[2].Adds[0].Path)); err != nil {
		t.Fatal(err)
	}
	sc, v, rows, total, err := table.RowPreview(ctx, loc, 5)
	if err != nil || sc == nil || sc.Len() != 1 || v != 3 || total != 30 || !zset.Equal(rows, ids(0, 5)) {
		t.Fatalf("append-only preview = %v %d %v %d %v", sc, v, rows, total, err)
	}

	// With removals it consolidates: the rows match RowSnapshot.
	loc = "file://" + t.TempDir()
	w = open(loc)
	commitRows(t, w, 1, s, ids(0, 10))
	commitRows(t, w, 2, s, zset.Delete(row.Make(row.Int(0)), row.Make(row.Int(1)), row.Make(row.Int(2)), row.Make(row.Int(3))))
	extra := zset.Batch[row.Row]{{Row: row.Make(row.Int(42)), Weight: 2}}
	commitRows(t, w, 3, s, extra)
	_, snap, err := table.RowSnapshot(ctx, loc)
	if err != nil {
		t.Fatal(err)
	}
	_, v, rows, total, err = table.RowPreview(ctx, loc, 100)
	if err != nil || v != 3 || total != 8 || total != sum(snap) || !zset.Equal(rows, snap) {
		t.Fatalf("preview with removals = %d %v %d %v; snapshot %v", v, rows, total, err, snap)
	}
	// limit counts rows: the weight-2 row is cut to 1.
	_, _, rows, total, err = table.RowPreview(ctx, loc, 7)
	if err != nil || total != 8 || sum(rows) != 7 || rows[len(rows)-1].Weight != 1 {
		t.Fatalf("preview limit 7 = %v %d %v", rows, total, err)
	}

	// After compaction there are no removals in the live files again.
	if err := table.Compact(ctx, loc); err != nil {
		t.Fatal(err)
	}
	_, v, rows, total, err = table.RowPreview(ctx, loc, 3)
	if err != nil || v != 4 || total != 8 || sum(rows) != 3 {
		t.Fatalf("preview after compaction = %d %v %d %v", v, rows, total, err)
	}
}
