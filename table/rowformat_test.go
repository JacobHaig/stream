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
	"github.com/uhstray-io/stream/table/rowblock"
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

// writeAt commits one epoch in the given format version.
func writeAt(t *testing.T, writer *Writer, version int, epoch uint64, changes zset.Batch[row.Row]) {
	t.Helper()
	was := rowFileVersion
	rowFileVersion = version
	defer func() { rowFileVersion = was }()
	if _, _, err := writer.CommitRows(context.Background(), epoch, formatSchema(), changes); err != nil {
		t.Fatalf("version %d, epoch %d: %v", version, epoch, err)
	}
}

// dataVersions is the format version of every data file of a table, by
// key, so a test can show which versions it really mixed.
func dataVersions(t *testing.T, location string) map[string]int {
	t.Helper()
	ctx := context.Background()
	bucket, err := storage.Open(ctx, location)
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]int{}
	for info, err := range bucket.List(ctx, dataPrefix) {
		if err != nil {
			t.Fatal(err)
		}
		rc, err := bucket.Open(ctx, info.Key)
		if err != nil {
			t.Fatal(err)
		}
		head, err := io.ReadAll(io.LimitReader(rc, int64(rowblock.HeaderLen)))
		rc.Close()
		if err != nil {
			t.Fatal(err)
		}
		out[info.Key] = 1
		if rowblock.IsBlockFile(head) {
			out[info.Key] = rowblock.Version
		}
	}
	return out
}

// TestOldFilesStillRead writes a table in version 1, keeps writing in
// version 2, and checks the table reads back exactly the changes that
// went in, through every reader: the snapshot, the preview, the chunks
// and the change feed. This is the compatibility proof for unit I5.
func TestOldFilesStillRead(t *testing.T) {
	ctx := t.Context()
	location := "mem://oldfiles-" + t.Name()
	writer, err := OpenWriter(ctx, location, WriterID{Pipeline: "p", Table: "t"})
	if err != nil {
		t.Fatal(err)
	}
	// Three epochs of the old format, then three of the new one.
	var want zset.Batch[row.Row]
	for epoch := range uint64(6) {
		version := 1
		if epoch >= 3 {
			version = rowblock.Version
		}
		batch := formatBatch(int(epoch)*500, 500)
		writeAt(t, writer, version, epoch+1, batch)
		want = append(want, batch...)
	}
	versions := dataVersions(t, location)
	oldFiles, newFiles := 0, 0
	for _, version := range versions {
		if version == 1 {
			oldFiles++
		} else {
			newFiles++
		}
	}
	if oldFiles != 3 || newFiles != 3 {
		t.Fatalf("the table has %d version 1 and %d version 2 data files, want 3 and 3: %v", oldFiles, newFiles, versions)
	}

	_, got, err := RowSnapshot(ctx, location)
	if err != nil {
		t.Fatal(err)
	}
	wantSum := zset.Consolidate(slices.Clone(want))
	if !sameChanges(got, wantSum) {
		t.Fatalf("the snapshot has %d changes, want %d", len(got), len(wantSum))
	}

	// The change feed must give every commit's own changes back, in
	// order, from files of both versions.
	source := Rows("t", location, MaxCommitsPerEpoch(1))
	var feed zset.Batch[row.Row]
	var at []byte
	for {
		next, err := source.Latest(ctx, at)
		if err != nil {
			t.Fatal(err)
		}
		if bytes.Equal(next, at) {
			break
		}
		batch, err := source.Read(ctx, at, next)
		if err != nil {
			t.Fatal(err)
		}
		feed = append(feed, batch.Rows...)
		at = next
	}
	if !sameChanges(zset.Consolidate(feed), wantSum) {
		t.Fatalf("the change feed sums to %d changes, want %d", len(zset.Consolidate(feed)), len(wantSum))
	}

	// The preview reads only the start of the live files, so it must
	// cope with a version 1 file first.
	_, _, preview, _, err := RowPreview(ctx, location, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(preview) == 0 || len(preview) > 10 {
		t.Fatalf("the preview has %d changes, want 1 to 10", len(preview))
	}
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

// TestNewFilesAreSmaller is the size claim of unit I5, as a test: the
// same changes in version 2 take a fraction of what version 1 took.
func TestNewFilesAreSmaller(t *testing.T) {
	ctx := t.Context()
	changes := formatBatch(0, 5000)
	sizes := map[int]int{}
	for _, version := range []int{1, rowblock.Version} {
		location := "mem://smaller-" + t.Name() + "-" + strconv.Itoa(version)
		writer, err := OpenWriter(ctx, location, WriterID{Pipeline: "p", Table: "t"})
		if err != nil {
			t.Fatal(err)
		}
		writeAt(t, writer, version, 1, changes)
		sizes[version] = len(onlyDataFile(t, location))
	}
	ratio := float64(sizes[1]) / float64(sizes[rowblock.Version])
	t.Logf("version 1: %d bytes (%.2f a change); version 2: %d bytes (%.2f a change); %.2fx smaller",
		sizes[1], float64(sizes[1])/float64(len(changes)),
		sizes[rowblock.Version], float64(sizes[rowblock.Version])/float64(len(changes)), ratio)
	if ratio < 2 {
		t.Errorf("version 2 is only %.2fx smaller than version 1, want at least 2x", ratio)
	}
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
// dynamic table makes and how big they are, in both format versions.
// The count is one per part of partRows changes in either version, so
// version 2 does not change how often the write path enters the kernel;
// it changes how many bytes each call carries.
func TestWritePathWriteCalls(t *testing.T) {
	const changes = 200_000
	batch := formatBatch(0, changes)
	parts := (len(batch) + partRows - 1) / partRows
	for _, version := range []int{1, rowblock.Version} {
		was := rowFileVersion
		rowFileVersion = version
		body := newRowsBody(formatSchema(), batch)
		var counted countingWriter
		written, err := body.WriteTo(&counted)
		body.stop()
		rowFileVersion = was
		if err != nil {
			t.Fatalf("version %d: %v", version, err)
		}
		t.Logf("version %d: %d changes in %d write calls, %d bytes (%.0f a call, largest %d), %.2f bytes a change",
			version, len(batch), counted.calls, written,
			float64(written)/float64(counted.calls), counted.most, float64(written)/float64(len(batch)))
		if counted.calls != parts {
			t.Errorf("version %d made %d write calls for %d parts", version, counted.calls, parts)
		}
	}
}
