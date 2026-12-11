package table_test

import (
	"bytes"
	"context"
	"io"
	"strings"
	"testing"

	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/storage"
	"github.com/uhstray-io/stream/table"
	"github.com/uhstray-io/stream/zset"
)

// cutDataFile shortens the table's one data file to its first n lines,
// keeping whole lines, which is what a write that stopped part way leaves
// behind. It returns the key it cut.
func cutDataFile(t *testing.T, loc string, keepLines int) string {
	t.Helper()
	ctx := context.Background()
	bucket, err := storage.Open(ctx, loc)
	if err != nil {
		t.Fatal(err)
	}
	for info, err := range bucket.List(ctx, "data/") {
		if err != nil {
			t.Fatal(err)
		}
		file, err := bucket.Open(ctx, info.Key)
		if err != nil {
			t.Fatal(err)
		}
		data, err := io.ReadAll(file)
		file.Close()
		if err != nil {
			t.Fatal(err)
		}
		lines := bytes.SplitAfter(data, []byte("\n"))
		if len(lines) <= keepLines {
			continue // not the file with the rows
		}
		cut := bytes.Join(lines[:keepLines], nil)
		if err := bucket.Put(ctx, info.Key, bytes.NewReader(cut)); err != nil {
			t.Fatal(err)
		}
		return info.Key
	}
	t.Fatal("no data file with more than one line")
	return ""
}

// TestTruncatedDataFileIsLoud: a commit records how many changes and how
// many bytes its data file holds. A file cut short on a line boundary
// decodes cleanly as fewer changes, so without checking those counts the
// rows go missing with no error at all.
func TestTruncatedDataFileIsLoud(t *testing.T) {
	eachLocation(t, func(t *testing.T, loc string) {
		writer := mustOpen(t, loc, writerA)
		mustCommit(t, writer, 1, zset.Insert(rec{1, "a"}, rec{2, "b"}, rec{3, "c"}))
		if got := snapshotMap(t, loc); len(got) != 3 {
			t.Fatalf("snapshot before the cut = %v, want 3 rows", got)
		}
		key := cutDataFile(t, loc, 1)

		_, err := table.SnapshotBatch[rec](t.Context(), loc)
		if err == nil {
			t.Fatalf("snapshot of a table whose data file %s was cut short returned no error: the rows are lost", key)
		}
		if !strings.Contains(err.Error(), "changes") && !strings.Contains(err.Error(), "bytes") {
			t.Errorf("error does not say what is wrong with the file: %v", err)
		}
	})
}

// TestTruncatedRowDataFileIsLoud is the same for a dynamic table, which
// has its own reader.
func TestTruncatedRowDataFileIsLoud(t *testing.T) {
	eachLocation(t, func(t *testing.T, loc string) {
		ctx := t.Context()
		writer := mustOpen(t, loc, writerA)
		schema := row.MustSchema(row.Column{ID: 1, Name: "id", Kind: row.KindInt}, row.Column{ID: 2, Name: "name", Kind: row.KindString})
		rows := zset.Batch[row.Row]{
			{Row: row.Make(row.Int(1), row.String("a")), Weight: 1},
			{Row: row.Make(row.Int(2), row.String("b")), Weight: 1},
			{Row: row.Make(row.Int(3), row.String("c")), Weight: 1},
		}
		if _, _, err := writer.CommitRows(ctx, 1, schema, rows); err != nil {
			t.Fatal(err)
		}
		if _, got, err := table.RowSnapshot(ctx, loc); err != nil || len(got) != 3 {
			t.Fatalf("snapshot before the cut = %v, %v; want 3 rows", got, err)
		}
		key := cutDataFile(t, loc, 1)

		if _, _, err := table.RowSnapshot(ctx, loc); err == nil {
			t.Fatalf("row snapshot of a table whose data file %s was cut short returned no error: the rows are lost", key)
		}
	})
}
