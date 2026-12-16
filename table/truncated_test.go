package table_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"io"
	"strings"
	"testing"

	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/storage"
	"github.com/uhstray-io/stream/table"
	"github.com/uhstray-io/stream/table/internal/rowblock"
	"github.com/uhstray-io/stream/zset"
)

// cutToFirstBlock shortens the table's one data file to its header and
// first block, which is what a write that stopped part way leaves behind:
// a file that ends cleanly where a block ends. It returns the key it cut.
func cutToFirstBlock(t *testing.T, loc string) string {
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
		length, used := binary.Uvarint(data[rowblock.HeaderLen:])
		end := rowblock.HeaderLen + used + int(length)
		if used <= 0 || end >= len(data) {
			continue // a file of one block
		}
		if err := bucket.Put(ctx, info.Key, bytes.NewReader(data[:end])); err != nil {
			t.Fatal(err)
		}
		return info.Key
	}
	t.Fatal("no data file with more than one block")
	return ""
}

// TestTruncatedDataFileIsLoud: a commit records how many changes and how
// many bytes its data file holds. A file cut short where a block ends
// decodes cleanly as fewer changes, so without checking those counts the
// rows go missing with no error at all.
func TestTruncatedDataFileIsLoud(t *testing.T) {
	eachLocation(t, func(t *testing.T, loc string) {
		writer := mustOpen(t, loc, writerA)
		rows := manyRows(0, rowblock.BlockChanges+100)
		mustCommit(t, writer, 1, rows)
		if got := snapshotMap(t, loc); len(got) != len(rows) {
			t.Fatalf("snapshot before the cut has %d rows, want %d", len(got), len(rows))
		}
		key := cutToFirstBlock(t, loc)

		_, err := table.SnapshotBatch[rec](t.Context(), loc)
		if err == nil {
			t.Fatalf("snapshot of a table whose data file %s was cut short returned no error: the rows are lost", key)
		}
		if !strings.Contains(err.Error(), "changes") && !strings.Contains(err.Error(), "bytes") {
			t.Errorf("error does not say what is wrong with the file: %v", err)
		}
	})
}

// shortenDataFile cuts the table's one data file to keep bytes, which
// is what a write that stopped part way leaves behind, and returns the
// key it cut and how long the file was. A negative keep counts from the
// end of the file.
func shortenDataFile(t *testing.T, loc string, keep int) (string, int) {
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
		cutAt := keep
		if cutAt < 0 {
			cutAt = len(data) + cutAt
		}
		if cutAt < 0 || cutAt >= len(data) {
			continue
		}
		if err := bucket.Put(ctx, info.Key, bytes.NewReader(data[:cutAt])); err != nil {
			t.Fatal(err)
		}
		return info.Key, len(data)
	}
	t.Fatalf("no data file longer than %d bytes", keep)
	return "", 0
}

// TestTruncatedRowDataFileIsLoud is the same for a dynamic table, cut in
// the middle of a block, which the block lengths catch, or after the
// header or before it; each must be an error, never rows that quietly go
// missing.
func TestTruncatedRowDataFileIsLoud(t *testing.T) {
	cuts := map[string]int{
		"mid-block":   -3,
		"header only": 5,
		"nothing":     0,
	}
	for name, keep := range cuts {
		t.Run(name, func(t *testing.T) {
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
				key, was := shortenDataFile(t, loc, keep)

				if _, _, err := table.RowSnapshot(ctx, loc); err == nil {
					t.Fatalf("row snapshot of a table whose data file %s was cut from %d bytes returned no error: the rows are lost", key, was)
				}
			})
		})
	}
}
