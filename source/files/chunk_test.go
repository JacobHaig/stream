package files_test

import (
	"fmt"
	"strings"
	"testing"

	"github.com/uhstray-io/stream/format"
	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/source/files"
	"github.com/uhstray-io/stream/storage"
	"github.com/uhstray-io/stream/typed"
	"github.com/uhstray-io/stream/zset"
)

// A file larger than the node's memory bound is read in chunks, one an
// epoch. These tests hold the chunked path to the one promise that matters:
// its rows are the rows of the fast path, in the same order, whatever the
// bound and wherever the chunk boundaries fall.

// chunkBound is the memory bound the tests run under. It is small so that
// an ordinary test file is far larger than the node may hold, which is the
// case the chunked path exists for.
const chunkBound = 4 << 10

// jsonLinesOf writes n JSON Lines records with a predictable shape.
func jsonLinesOf(records int) string {
	var text strings.Builder
	for i := range records {
		fmt.Fprintf(&text, "{\"id\":%d,\"page\":\"page-%03d\",\"note\":\"%s\"}\n", i, i, strings.Repeat("x", 40))
	}
	return text.String()
}

// csvOf writes a CSV file with a header and n records, every tenth of them
// holding a quoted field with a newline in it, which is the case a chunk
// boundary must not fall inside.
func csvOf(records int) string {
	var text strings.Builder
	text.WriteString("id,page,note\n")
	for i := range records {
		note := strings.Repeat("y", 30)
		if i%10 == 0 {
			note = fmt.Sprintf("line one\nline two %s", strings.Repeat("z", 20))
		}
		fmt.Fprintf(&text, "%d,page-%03d,\"%s\"\n", i, i, note)
	}
	return text.String()
}

// readAllRows reads a dynamic source to the end, one epoch at a time, and
// returns every row in the order the epochs gave them, with the schema the
// last epoch ended with and how many epochs it took.
func readAllRows(t *testing.T, src *files.RowsSource) (zset.Batch[row.Row], *row.Schema, int) {
	t.Helper()
	return readAllRowsFrom(t, src, nil)
}

// readAllRowsFrom is readAllRows carrying on from an offset.
func readAllRowsFrom(t *testing.T, src *files.RowsSource, from []byte) (zset.Batch[row.Row], *row.Schema, int) {
	t.Helper()
	var all zset.Batch[row.Row]
	var schema *row.Schema
	epochs := 0
	for range 10000 {
		next, batch := epoch(t, src, from)
		if string(next) == string(from) {
			return all, schema, epochs
		}
		all = append(all, batch.Rows...)
		if batch.Schema != nil {
			schema = batch.Schema
		}
		from, epochs = next, epochs+1
	}
	t.Fatal("the source never ran out of epochs")
	return nil, nil, 0
}

// readAllTyped is readAllRows for a typed source.
func readAllTyped[T comparable](t *testing.T, src typed.Source[T]) (zset.Batch[T], int) {
	t.Helper()
	var all zset.Batch[T]
	var from typed.Offset
	epochs := 0
	for range 10000 {
		next := latest(t, src, from)
		if string(next) == string(from) {
			return all, epochs
		}
		all = append(all, read(t, src, from, next)...)
		from, epochs = next, epochs+1
	}
	t.Fatal("the source never ran out of epochs")
	return nil, 0
}

// TestChunkedRowsMatchWholeFile is the promise of the fallback: a file read
// in chunks gives the rows the fast path gives, in the same order, for
// every format this package reads.
func TestChunkedRowsMatchWholeFile(t *testing.T) {
	for _, shape := range []struct {
		name    string
		format  files.Format
		key     string
		content string
	}{
		{"json", files.JSON, "big.jsonl", jsonLinesOf(400)},
		{"csv", files.CSV, "big.csv", csvOf(200)},
	} {
		t.Run(shape.name, func(t *testing.T) {
			backends(t, func(t *testing.T, url string, bucket storage.Bucket) {
				if int64(len(shape.content)) <= chunkBound {
					t.Fatalf("the test file is %d bytes, which fits the bound of %d", len(shape.content), chunkBound)
				}
				put(t, bucket, shape.key, shape.content)

				whole := files.Rows("whole", url, shape.format, files.MemoryBound(1<<30))
				wholeRows, wholeSchema, wholeEpochs := readAllRows(t, whole)
				if wholeEpochs != 1 {
					t.Fatalf("the fast path took %d epochs, want 1", wholeEpochs)
				}

				chunked := files.Rows("chunked", url, shape.format, files.MemoryBound(chunkBound))
				chunkedRows, chunkedSchema, chunkedEpochs := readAllRows(t, chunked)
				if chunkedEpochs < 3 {
					t.Fatalf("the chunked path took %d epochs, want several", chunkedEpochs)
				}
				if names(chunkedSchema) != names(wholeSchema) {
					t.Fatalf("schema: chunked %v, whole %v", chunkedSchema, wholeSchema)
				}
				sameRows(t, chunkedRows, wholeRows)
			})
		})
	}
}

// TestChunkedTypedRowsMatchWholeFile is the same promise for a typed
// source, which decodes into a Go type instead of dynamic rows.
func TestChunkedTypedRowsMatchWholeFile(t *testing.T) {
	type view struct {
		Identity int    `json:"id" csv:"id"`
		Page     string `json:"page" csv:"page"`
		Note     string `json:"note" csv:"note"`
	}
	content := jsonLinesOf(400)
	backends(t, func(t *testing.T, url string, bucket storage.Bucket) {
		put(t, bucket, "big.jsonl", content)
		codec := format.JSONLines[view]()

		whole := files.Source("whole", url, codec, files.MemoryBound(1<<30))
		wholeRows, wholeEpochs := readAllTyped(t, whole)
		if wholeEpochs != 1 {
			t.Fatalf("the fast path took %d epochs, want 1", wholeEpochs)
		}

		chunked := files.Source("chunked", url, codec, files.MemoryBound(chunkBound))
		chunkedRows, chunkedEpochs := readAllTyped(t, chunked)
		if chunkedEpochs < 3 {
			t.Fatalf("the chunked path took %d epochs, want several", chunkedEpochs)
		}
		if len(chunkedRows) != len(wholeRows) {
			t.Fatalf("chunked read %d rows, whole read %d", len(chunkedRows), len(wholeRows))
		}
		for i := range wholeRows {
			if chunkedRows[i] != wholeRows[i] {
				t.Fatalf("row %d: chunked %v, whole %v", i, chunkedRows[i], wholeRows[i])
			}
		}
	})
}

// TestChunkBoundaryPlacement runs the same file under many bounds. Where
// the boundaries fall must not change a single row, which is what says the
// boundaries land between records and never inside one.
func TestChunkBoundaryPlacement(t *testing.T) {
	content := csvOf(120)
	dir := t.TempDir()
	bucket, err := storage.Open(t.Context(), dir)
	if err != nil {
		t.Fatal(err)
	}
	put(t, bucket, "big.csv", content)
	want, wantSchema, _ := readAllRows(t, files.Rows("whole", dir, files.CSV, files.MemoryBound(1<<30)))
	for _, bound := range []int64{97, 128, 251, 512, 1021, 2048, 4093} {
		t.Run(fmt.Sprint(bound), func(t *testing.T) {
			src := files.Rows("chunked", dir, files.CSV, files.MemoryBound(bound))
			got, schema, epochs := readAllRows(t, src)
			if epochs < 2 {
				t.Fatalf("bound %d took %d epochs", bound, epochs)
			}
			if names(schema) != names(wantSchema) {
				t.Fatalf("schema %v, want %v", schema, wantSchema)
			}
			sameRows(t, got, want)
		})
	}
}

// TestChunkedReadResumes is atomic ingestion from the reader's side: an
// epoch that fails commits nothing, so the offset stays where it was, and
// reading on from that offset gives exactly what an uninterrupted run
// gives. The source is made again at the break to stand for a process that
// died and came back with only its offsets.
func TestChunkedReadResumes(t *testing.T) {
	content := jsonLinesOf(300)
	dir := t.TempDir()
	bucket, err := storage.Open(t.Context(), dir)
	if err != nil {
		t.Fatal(err)
	}
	put(t, bucket, "big.jsonl", content)
	want, _, _ := readAllRows(t, files.Rows("whole", dir, files.JSON, files.MemoryBound(1<<30)))

	var got zset.Batch[row.Row]
	var from []byte
	for epochs := 0; epochs < 10000; epochs++ {
		src := files.Rows("chunked", dir, files.JSON, files.MemoryBound(chunkBound))
		// Plan and read one epoch, then throw the source away: what
		// survives is the offset alone.
		next, batch := epoch(t, src, from)
		if string(next) == string(from) {
			break
		}
		// Plan the same epoch again, as a replay after a crash does, and
		// read it again: it must give the same offset and the same rows.
		replay := files.Rows("chunked", dir, files.JSON, files.MemoryBound(chunkBound))
		again, replayed := epoch(t, replay, from)
		if string(again) != string(next) {
			t.Fatalf("replay planned a different offset:\n%s\n%s", again, next)
		}
		sameRows(t, replayed.Rows, batch.Rows)
		got = append(got, batch.Rows...)
		from = next
	}
	sameRows(t, got, want)
}

// TestRecordLargerThanBound: a bound so small that no record fits it cannot
// be met by any chunking, and the source says so and names the bound
// instead of reading something it cannot hold.
func TestRecordLargerThanBound(t *testing.T) {
	dir := t.TempDir()
	bucket, err := storage.Open(t.Context(), dir)
	if err != nil {
		t.Fatal(err)
	}
	put(t, bucket, "wide.jsonl", jsonLinesOf(20))
	src := files.Rows("wide", dir, files.JSON, files.MemoryBound(8))
	_, err = src.Latest(t.Context(), nil)
	if err == nil {
		t.Fatal("reading a file whose records are larger than the bound succeeded")
	}
	for _, want := range []string{"wide.jsonl", "memory bound", "MemoryBound"} {
		if !strings.Contains(err.Error(), want) {
			t.Fatalf("error %q does not mention %q", err, want)
		}
	}
}

// TestChunkedBadRecordLineNumbers: a decode error in a later chunk is
// numbered from the start of the file, not from the start of the chunk,
// because a line number that counts from a chunk is a number nobody can
// use to find the record.
func TestChunkedBadRecordLineNumbers(t *testing.T) {
	lines := strings.Split(strings.TrimSuffix(jsonLinesOf(200), "\n"), "\n")
	const badLine = 150                       // 1-based
	lines[badLine-1] = `{"id":"not a number"` // never closed, so it cannot decode
	dir := t.TempDir()
	bucket, err := storage.Open(t.Context(), dir)
	if err != nil {
		t.Fatal(err)
	}
	put(t, bucket, "bad.jsonl", strings.Join(lines, "\n")+"\n")

	var skipped []*files.BadRecordError
	src := files.Rows("bad", dir, files.JSON, files.MemoryBound(chunkBound),
		files.SkipBadRecords(func(bad *files.BadRecordError) { skipped = append(skipped, bad) }))
	rows, _, _ := readAllRows(t, src)
	if len(rows) != 199 {
		t.Fatalf("read %d rows, want 199 (one record is bad)", len(rows))
	}
	if len(skipped) == 0 {
		t.Fatal("nothing was reported as skipped")
	}
	if skipped[0].Line != badLine {
		t.Fatalf("the bad record was reported at line %d, want %d", skipped[0].Line, badLine)
	}
}

// TestChunkedBacklogCountsTheRest: a file being read in chunks is work
// still to do, so the backlog must say so. A scheduler that saw none would
// stop triggering and leave the rest of the file unread.
func TestChunkedBacklogCountsTheRest(t *testing.T) {
	content := jsonLinesOf(300)
	dir := t.TempDir()
	bucket, err := storage.Open(t.Context(), dir)
	if err != nil {
		t.Fatal(err)
	}
	put(t, bucket, "big.jsonl", content)
	src := files.Rows("big", dir, files.JSON, files.MemoryBound(chunkBound))
	countFiles, countBytes, _, err := src.Backlog(t.Context(), nil)
	if err != nil || countFiles != 1 || countBytes != int64(len(content)) {
		t.Fatalf("backlog at the start = %d files, %d bytes, %v", countFiles, countBytes, err)
	}
	next, _ := epoch(t, src, nil)
	countFiles, countBytes, _, err = src.Backlog(t.Context(), next)
	if err != nil || countFiles != 1 {
		t.Fatalf("backlog after one chunk = %d files, %v", countFiles, err)
	}
	if countBytes <= 0 || countBytes >= int64(len(content)) {
		t.Fatalf("backlog after one chunk = %d bytes, want a part of %d", countBytes, len(content))
	}
}

// TestChunkedFileChangingFails: a file must not change once it is visible,
// and a file being read in chunks is the case where that matters most,
// because the rest of it is still to come. A change must stop the read, not
// make up rows from a file that is no longer the one the offset names.
func TestChunkedFileChangingFails(t *testing.T) {
	dir := t.TempDir()
	bucket, err := storage.Open(t.Context(), dir)
	if err != nil {
		t.Fatal(err)
	}
	put(t, bucket, "big.jsonl", jsonLinesOf(300))
	src := files.Rows("big", dir, files.JSON, files.MemoryBound(chunkBound))
	next, _ := epoch(t, src, nil)
	put(t, bucket, "big.jsonl", jsonLinesOf(301))
	if _, err := src.Latest(t.Context(), next); err == nil {
		t.Fatal("a file that changed while it was being read in chunks was accepted")
	} else if !strings.Contains(err.Error(), "changed") {
		t.Fatalf("error = %v, want one about the file changing", err)
	}
}

// sameRows fails unless the two batches hold the same changes in the same
// order. Order matters here: the chunked path must give the file's records
// in the file's order, not merely the same set of them.
func sameRows(t *testing.T, got, want zset.Batch[row.Row]) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("read %d changes, want %d", len(got), len(want))
	}
	for i := range want {
		if got[i].Weight != want[i].Weight || got[i].Row != want[i].Row {
			t.Fatalf("change %d: got %v, want %v", i, got[i], want[i])
		}
	}
}

// TestChunkedCSVWithBlankLinesBeforeTheHeader: a CSV reader passes over a
// blank line rather than taking it as a header of one empty column. The
// prefix a chunk is decoded with has to pass over it too, or the chunk's
// own first record is eaten as a header and the chunked path loses one
// record per chunk. The fuzzer found this on a file whose first byte had
// been overwritten with a newline.
func TestChunkedCSVWithBlankLinesBeforeTheHeader(t *testing.T) {
	for _, before := range []string{"\n", "\n\n", "\r\n"} {
		t.Run(fmt.Sprintf("%q", before), func(t *testing.T) {
			dir := t.TempDir()
			bucket, err := storage.Open(t.Context(), dir)
			if err != nil {
				t.Fatal(err)
			}
			put(t, bucket, "blank.csv", before+csvOf(400))
			chunked, _, epochs := readAllRows(t, files.Rows("blank", dir, files.CSV, files.MemoryBound(chunkBound)))
			if epochs < 3 {
				t.Fatalf("the file was read in %d epochs, want several chunks", epochs)
			}
			whole, _, _ := readAllRows(t, files.Rows("blank", dir, files.CSV))
			if len(whole) != 400 {
				t.Fatalf("the fast path read %d of 400 records", len(whole))
			}
			sameRows(t, chunked, whole)
		})
	}
}

// TestChunkedWideningPartWayThroughAFile: a column widens when a record
// arrives that the narrower kind cannot hold. In a file read whole that
// happens before anything is committed, so every row comes out in the wider
// kind. In a file read in chunks the records before the widening were
// committed in the narrower kind, and the engine recomputes a table whose
// source column widened (ADR-0008). What must still hold is that the
// records are the same records with the same values, and that both paths
// end with the same schema.
func TestChunkedWideningPartWayThroughAFile(t *testing.T) {
	var text strings.Builder
	pad := strings.Repeat("p", 40)
	text.WriteString("id,page,note\n")
	for i := range 400 {
		if i == 300 {
			fmt.Fprintf(&text, "%d.5,page-%03d,%s\n", i, i, pad)
			continue
		}
		fmt.Fprintf(&text, "%d,page-%03d,%s\n", i, i, pad)
	}
	dir := t.TempDir()
	bucket, err := storage.Open(t.Context(), dir)
	if err != nil {
		t.Fatal(err)
	}
	put(t, bucket, "widening.csv", text.String())

	chunked, chunkedSchema, epochs := readAllRows(t, files.Rows("widen", dir, files.CSV, files.MemoryBound(chunkBound)))
	if epochs < 3 {
		t.Fatalf("the file was read in %d epochs, want several chunks", epochs)
	}
	whole, wholeSchema, _ := readAllRows(t, files.Rows("widen", dir, files.CSV))
	if len(chunked) != len(whole) || len(whole) != 400 {
		t.Fatalf("the chunked path read %d rows and the fast path %d, want 400 each", len(chunked), len(whole))
	}
	if !sameSchemaNames(chunkedSchema, wholeSchema) {
		t.Fatalf("the two paths ended with different schemas:\n chunked: %v\n whole:   %v", chunkedSchema, wholeSchema)
	}
	if kind := wholeSchema.Columns()[0].Kind; kind != row.KindFloat {
		t.Fatalf("the id column settled on %v, want a float: one record does not fit an integer", kind)
	}
	// The values match whichever kind the column held when each row was
	// read. The engine recomputes the rows read before the widening.
	for i := range chunked {
		if number(chunked[i]) != number(whole[i]) {
			t.Fatalf("row %d differs by value: chunked %v, whole %v", i, chunked[i], whole[i])
		}
	}
}

// number reads a change's id column as a float, whichever numeric kind the
// column settled on.
func number(change zset.Change[row.Row]) float64 {
	value := change.Row.Get(0)
	if value.Kind() == row.KindInt {
		return float64(value.Int())
	}
	return value.Float()
}

// sameSchemaNames reports whether two schemas name the same columns with
// the same kinds.
func sameSchemaNames(left, right *row.Schema) bool {
	if left == nil || right == nil {
		return left == right
	}
	return left.String() == right.String()
}
