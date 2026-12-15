package table

import (
	"bytes"
	"context"
	"io"
	"runtime"
	"slices"
	"strconv"
	"testing"

	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/storage"
	"github.com/uhstray-io/stream/zset"
)

// formatSchema and formatBatch are the rows the format tests write: one
// of every kind, with NULLs, repeated strings and retractions.
func formatSchema() *row.Schema {
	return row.MustSchema(
		row.Column{ID: 1, Name: "id", Kind: row.KindInt},
		row.Column{ID: 2, Name: "name", Kind: row.KindString, Nullable: true},
		row.Column{ID: 3, Name: "score", Kind: row.KindFloat, Nullable: true},
		row.Column{ID: 4, Name: "seen", Kind: row.KindTimestamp, Nullable: true},
		row.Column{ID: 5, Name: "day", Kind: row.KindDate, Nullable: true},
		row.Column{ID: 6, Name: "ok", Kind: row.KindBool, Nullable: true},
		row.Column{ID: 7, Name: "blob", Kind: row.KindBytes, Nullable: true},
	)
}

func formatBatch(from, count int) zset.Batch[row.Row] {
	words := []string{"alpha", "beta", "gamma", "alpha", ""}
	builder := &row.Builder{}
	out := make(zset.Batch[row.Row], 0, count)
	for index := from; index < from+count; index++ {
		builder.SetInt(0, int64(index))
		if index%7 == 3 {
			builder.SetNull(1)
		} else {
			builder.SetString(1, words[index%len(words)])
		}
		builder.SetFloat(2, float64(index)/3)
		builder.Set(3, row.TimestampMicros(int64(index)*1_000_000))
		builder.Set(4, row.Date(int64(20000+index%30)))
		builder.SetBool(5, index%3 == 0)
		if index%11 == 0 {
			builder.SetBytes(6, []byte{byte(index), 0, 255})
		}
		built := builder.Row()
		// Every fifth change takes the change before it back, so the
		// batch holds retractions and still never sums to a negative
		// weight for any row.
		if index%5 == 4 && len(out) > 0 {
			out = append(out, zset.Change[row.Row]{Row: out[len(out)-1].Row, Weight: -1})
			continue
		}
		out = append(out, zset.Change[row.Row]{Row: built, Weight: 1})
	}
	return out
}

// sameChanges reports whether two consolidated batches hold the same
// changes, in any order.
func sameChanges(got, want zset.Batch[row.Row]) bool {
	if len(got) != len(want) {
		return false
	}
	index := make(map[row.Row]int64, len(want))
	for _, change := range want {
		index[change.Row] += change.Weight
	}
	for _, change := range got {
		index[change.Row] -= change.Weight
	}
	for _, left := range index {
		if left != 0 {
			return false
		}
	}
	return true
}

// TestDataFileBytesDoNotDependOnCores writes the same epoch at several
// values of GOMAXPROCS and checks the stored bytes are identical, and
// that each reads back to the same rows at each of those values
// (AGENTS rule 10).
func TestDataFileBytesDoNotDependOnCores(t *testing.T) {
	ctx := t.Context()
	changes := formatBatch(0, 3*partRows+17)
	was := runtime.GOMAXPROCS(0)
	defer runtime.GOMAXPROCS(was)
	procsList := []int{1, 2, 4, 8}
	var first []byte
	for _, procs := range procsList {
		runtime.GOMAXPROCS(procs)
		location := "mem://cores-" + t.Name() + "-" + strconv.Itoa(procs)
		writer, err := OpenWriter(ctx, location, WriterID{Pipeline: "p", Table: "t"})
		if err != nil {
			t.Fatal(err)
		}
		if _, _, err := writer.CommitRows(ctx, 1, formatSchema(), changes); err != nil {
			t.Fatal(err)
		}
		stored := onlyDataFile(t, location)
		if first == nil {
			first = stored
		} else if !bytes.Equal(first, stored) {
			t.Fatalf("GOMAXPROCS %d wrote %d bytes, GOMAXPROCS %d wrote %d", procs, len(stored), procsList[0], len(first))
		}
		// Read it back at every parallelism, not only the one that wrote it.
		for _, reading := range procsList {
			runtime.GOMAXPROCS(reading)
			_, got, err := RowSnapshot(ctx, location)
			if err != nil {
				t.Fatalf("written at %d, read at %d: %v", procs, reading, err)
			}
			if !sameChanges(got, zset.Consolidate(slices.Clone(changes))) {
				t.Fatalf("written at %d, read at %d: the rows differ", procs, reading)
			}
		}
	}
}

// onlyDataFile returns the bytes of the table's single data file.
func onlyDataFile(t *testing.T, location string) []byte {
	t.Helper()
	ctx := context.Background()
	bucket, err := storage.Open(ctx, location)
	if err != nil {
		t.Fatal(err)
	}
	var out []byte
	found := 0
	for info, err := range bucket.List(ctx, dataPrefix) {
		if err != nil {
			t.Fatal(err)
		}
		found++
		rc, err := bucket.Open(ctx, info.Key)
		if err != nil {
			t.Fatal(err)
		}
		out, err = io.ReadAll(rc)
		rc.Close()
		if err != nil {
			t.Fatal(err)
		}
	}
	if found != 1 {
		t.Fatalf("the table has %d data files, want 1", found)
	}
	return out
}

// countingWriter counts the writes that reach it and their sizes. It
// stands where the file does: storage.Local copies a data file into an
// os.File with io.Copy, and rowsBody implements io.WriterTo, so one
// Write here is one write syscall there.
type countingWriter struct {
	calls int
	bytes int64
	most  int
}

func (counted *countingWriter) Write(data []byte) (int, error) {
	counted.calls++
	counted.bytes += int64(len(data))
	counted.most = max(counted.most, len(data))
	return len(data), nil
}

// TestWritePathWriteCalls records how many write calls a commit of a
// dynamic table makes and how big they are: one call per part of
// partRows changes, so the write path enters the kernel once a block.
func TestWritePathWriteCalls(t *testing.T) {
	const changes = 200_000
	batch := formatBatch(0, changes)
	parts := (len(batch) + partRows - 1) / partRows
	body := newRowsBody(formatSchema(), batch)
	var counted countingWriter
	written, err := body.WriteTo(&counted)
	body.stop()
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("%d changes in %d write calls, %d bytes (%.0f a call, largest %d), %.2f bytes a change",
		len(batch), counted.calls, written,
		float64(written)/float64(counted.calls), counted.most, float64(written)/float64(len(batch)))
	if counted.calls != parts {
		t.Errorf("%d write calls for %d parts", counted.calls, parts)
	}
}
