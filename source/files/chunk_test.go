package files_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/uhstray-io/stream/format"
	"github.com/uhstray-io/stream/internal/dataflow"
	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/source/files"
	"github.com/uhstray-io/stream/storage"
	"github.com/uhstray-io/stream/typed"
	"github.com/uhstray-io/stream/zset"
)

// A file larger than the node's memory bound is still one epoch: the epoch
// reads it a piece at a time so that the node holds one piece, and commits
// the whole file at once. These tests hold that path to the one promise
// that matters: its rows are the rows of the fast path, in the same order,
// whatever the bound and wherever the piece boundaries fall.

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

// readCost is what reading a source to the end took: how many epochs it
// committed, and how many pieces those epochs were delivered in. Both
// numbers are needed to say what happened, because a file larger than the
// node is one epoch of several pieces: the pieces are how the epoch keeps
// to the memory bound, and not one of them is committed on its own.
type readCost struct {
	epochs int
	pieces int
}

// readAll reads a source to the end from an offset, one epoch at a time,
// and returns every row in the order the epochs gave them, the schema the
// last epoch ended with, and what it cost. take reads one epoch, calling
// its callback once per piece.
func readAll(t *testing.T, src *files.RowsSource, from []byte,
	take func(from, upto []byte, each func(dataflow.RowBatch) error) error) (zset.Batch[row.Row], *row.Schema, readCost) {
	t.Helper()
	var all zset.Batch[row.Row]
	var schema *row.Schema
	var cost readCost
	for range 10000 {
		upto, err := src.Latest(t.Context(), from)
		if err != nil {
			t.Fatal(err)
		}
		if string(upto) == string(from) {
			return all, schema, cost
		}
		if err := take(from, upto, func(piece dataflow.RowBatch) error {
			cost.pieces++
			all = append(all, piece.Rows...)
			if piece.Schema != nil {
				schema = piece.Schema
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		from, cost.epochs = upto, cost.epochs+1
	}
	t.Fatal("the source never ran out of epochs")
	return nil, nil, readCost{}
}

// readAllRows reads a dynamic source to the end with ReadChunked, which is
// how a caller that cannot hold a whole epoch reads one, so the piece count
// is the one such a caller sees.
func readAllRows(t *testing.T, src *files.RowsSource) (zset.Batch[row.Row], *row.Schema, readCost) {
	t.Helper()
	return readAllRowsFrom(t, src, nil)
}

// readAllRowsFrom is readAllRows carrying on from an offset.
func readAllRowsFrom(t *testing.T, src *files.RowsSource, from []byte) (zset.Batch[row.Row], *row.Schema, readCost) {
	t.Helper()
	return readAll(t, src, from, func(from, upto []byte, each func(dataflow.RowBatch) error) error {
		return src.ReadChunked(t.Context(), from, upto, each)
	})
}

// readAllWhole is readAllRows reading each epoch with Read instead, which
// gives the epoch at once. Its piece count is one per epoch by
// construction; what it is for is holding the two ways of reading the same
// epoch against each other.
func readAllWhole(t *testing.T, src *files.RowsSource) (zset.Batch[row.Row], *row.Schema, readCost) {
	t.Helper()
	return readAll(t, src, nil, func(from, upto []byte, each func(dataflow.RowBatch) error) error {
		batch, err := src.Read(t.Context(), from, upto)
		if err != nil {
			return err
		}
		return each(batch)
	})
}

// chunkedTyped is the shape of a typed source that can give one epoch's
// changes a piece at a time. files.Source returns a typed.Source, so a test
// that wants the pieces asks for the method by shape.
type chunkedTyped[T any] interface {
	ReadChunked(ctx context.Context, from, upto typed.Offset, each func(zset.Batch[T]) error) error
}

// readAllTyped is readAllRows for a typed source.
func readAllTyped[T comparable](t *testing.T, src typed.Source[T]) (zset.Batch[T], readCost) {
	t.Helper()
	chunked, ok := src.(chunkedTyped[T])
	if !ok {
		t.Fatalf("a %T cannot be read a piece at a time", src)
	}
	return readAllTypedWith(t, src, func(from, upto typed.Offset, each func(zset.Batch[T]) error) error {
		return chunked.ReadChunked(t.Context(), from, upto, each)
	})
}

// readAllTypedWhole is readAllTyped reading each epoch with Read instead.
func readAllTypedWhole[T comparable](t *testing.T, src typed.Source[T]) (zset.Batch[T], readCost) {
	t.Helper()
	return readAllTypedWith(t, src, func(from, upto typed.Offset, each func(zset.Batch[T]) error) error {
		return each(read(t, src, from, upto))
	})
}

func readAllTypedWith[T comparable](t *testing.T, src typed.Source[T],
	take func(from, upto typed.Offset, each func(zset.Batch[T]) error) error) (zset.Batch[T], readCost) {
	t.Helper()
	var all zset.Batch[T]
	var from typed.Offset
	var cost readCost
	for range 10000 {
		upto := latest(t, src, from)
		if string(upto) == string(from) {
			return all, cost
		}
		if err := take(from, upto, func(piece zset.Batch[T]) error {
			cost.pieces++
			all = append(all, piece...)
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		from, cost.epochs = upto, cost.epochs+1
	}
	t.Fatal("the source never ran out of epochs")
	return nil, readCost{}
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
				wholeRows, wholeSchema, wholeCost := readAllRows(t, whole)
				if wholeCost.epochs != 1 || wholeCost.pieces != 1 {
					t.Fatalf("the fast path took %d epochs in %d pieces, want one piece in one epoch", wholeCost.epochs, wholeCost.pieces)
				}

				chunked := files.Rows("chunked", url, shape.format, files.MemoryBound(chunkBound))
				chunkedRows, chunkedSchema, chunkedCost := readAllRows(t, chunked)
				// The file is one epoch however small the bound is. The
				// bound decides how many pieces that epoch is delivered in,
				// not how many epochs the file is committed in.
				if chunkedCost.epochs != 1 {
					t.Fatalf("the file took %d epochs, want 1: a file is one epoch whatever the bound", chunkedCost.epochs)
				}
				if chunkedCost.pieces < 3 {
					t.Fatalf("the epoch came in %d pieces, want several: the file is %d bytes and the bound is %d",
						chunkedCost.pieces, len(shape.content), chunkBound)
				}
				if names(chunkedSchema) != names(wholeSchema) {
					t.Fatalf("schema: chunked %v, whole %v", chunkedSchema, wholeSchema)
				}
				sameRows(t, chunkedRows, wholeRows)

				// Read is the pieces concatenated: a caller that can hold
				// the epoch sees exactly what a caller taking it a piece at
				// a time sees, over the same range and under the same bound.
				atOnce := files.Rows("at once", url, shape.format, files.MemoryBound(chunkBound))
				atOnceRows, atOnceSchema, atOnceCost := readAllWhole(t, atOnce)
				if atOnceCost.epochs != 1 {
					t.Fatalf("reading the same range with Read took %d epochs, want 1", atOnceCost.epochs)
				}
				if names(atOnceSchema) != names(chunkedSchema) {
					t.Fatalf("schema: Read %v, the pieces %v", atOnceSchema, chunkedSchema)
				}
				sameRows(t, chunkedRows, atOnceRows)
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
		wholeRows, wholeCost := readAllTyped(t, whole)
		if wholeCost.epochs != 1 || wholeCost.pieces != 1 {
			t.Fatalf("the fast path took %d epochs in %d pieces, want one piece in one epoch", wholeCost.epochs, wholeCost.pieces)
		}

		chunked := files.Source("chunked", url, codec, files.MemoryBound(chunkBound))
		chunkedRows, chunkedCost := readAllTyped(t, chunked)
		if chunkedCost.epochs != 1 {
			t.Fatalf("the file took %d epochs, want 1: a file is one epoch whatever the bound", chunkedCost.epochs)
		}
		if chunkedCost.pieces < 3 {
			t.Fatalf("the epoch came in %d pieces, want several: the file is %d bytes and the bound is %d",
				chunkedCost.pieces, len(content), chunkBound)
		}
		sameTypedRows(t, chunkedRows, wholeRows)

		// Read is the pieces concatenated, over the same range and under
		// the same bound.
		atOnce := files.Source("at once", url, codec, files.MemoryBound(chunkBound))
		atOnceRows, atOnceCost := readAllTypedWhole(t, atOnce)
		if atOnceCost.epochs != 1 {
			t.Fatalf("reading the same range with Read took %d epochs, want 1", atOnceCost.epochs)
		}
		sameTypedRows(t, chunkedRows, atOnceRows)
	})
}

// sameTypedRows fails unless the two batches hold the same changes in the
// same order.
func sameTypedRows[T comparable](t *testing.T, got, want zset.Batch[T]) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("read %d changes, want %d", len(got), len(want))
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("change %d: got %v, want %v", i, got[i], want[i])
		}
	}
}

// TestChunkBoundaryPlacement runs the same file under many bounds. Where
// the boundaries fall must not change a single row, which is what says the
// boundaries land between records and never inside one. The bound decides
// how many pieces the epoch comes in and nothing else: the file is one
// epoch under every bound, and a tighter bound means more pieces.
func TestChunkBoundaryPlacement(t *testing.T) {
	content := csvOf(120)
	dir := t.TempDir()
	bucket, err := storage.Open(t.Context(), dir)
	if err != nil {
		t.Fatal(err)
	}
	put(t, bucket, "big.csv", content)
	want, wantSchema, _ := readAllRows(t, files.Rows("whole", dir, files.CSV, files.MemoryBound(1<<30)))
	// The bounds rise, so the piece counts must fall. previous is what the
	// bound below this one came in, 0 before the first; tightest and
	// loosest are the ends of the range.
	previous, tightest, loosest := 0, 0, 0
	bounds := []int64{97, 128, 251, 512, 1021, 2048, 4093}
	for _, bound := range bounds {
		t.Run(fmt.Sprint(bound), func(t *testing.T) {
			if bound >= int64(len(content)) {
				t.Fatalf("the bound of %d is not below the file's %d bytes, so the file is not read in pieces", bound, len(content))
			}
			src := files.Rows("chunked", dir, files.CSV, files.MemoryBound(bound))
			got, schema, cost := readAllRows(t, src)
			if cost.epochs != 1 {
				t.Fatalf("bound %d took %d epochs, want 1: a file is one epoch whatever the bound", bound, cost.epochs)
			}
			if cost.pieces < 2 {
				t.Fatalf("bound %d read a file of %d bytes in %d pieces, want several", bound, len(content), cost.pieces)
			}
			if previous > 0 && cost.pieces > previous {
				t.Fatalf("bound %d came in %d pieces, more than the %d of the bound below it: a looser bound must not read smaller pieces",
					bound, cost.pieces, previous)
			}
			if previous == 0 {
				tightest = cost.pieces
			}
			previous, loosest = cost.pieces, cost.pieces
			if names(schema) != names(wantSchema) {
				t.Fatalf("schema %v, want %v", schema, wantSchema)
			}
			sameRows(t, got, want)
		})
	}
	// Over the whole range of bounds the count really moves, which is what
	// says the pieces follow the bound rather than some fixed size.
	if tightest <= loosest {
		t.Fatalf("a bound of %d came in %d pieces and a bound of %d in %d; the tighter bound must give more",
			bounds[0], tightest, bounds[len(bounds)-1], loosest)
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

	var skipped []*files.SkippedInput
	src := files.Rows("bad", dir, files.JSON, files.MemoryBound(chunkBound),
		files.IngestMode(files.Permissive),
		files.ReportSkippedTo(skipReport(func(bad *files.SkippedInput) { skipped = append(skipped, bad) })))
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

// TestChunkedBacklogCountsALargeFileWhole: a file too large to hold is work
// still to do, and the backlog must count all of it. A scheduler that saw
// none would stop triggering and leave the file unread. There is no part of
// it to count: the file is one epoch, so before that epoch every byte is
// outstanding and after it none is.
func TestChunkedBacklogCountsALargeFileWhole(t *testing.T) {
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
		t.Fatalf("backlog at the start = %d files, %d bytes, %v; want 1 file of %d bytes",
			countFiles, countBytes, err, len(content))
	}
	next, _ := epoch(t, src, nil)
	countFiles, countBytes, _, err = src.Backlog(t.Context(), next)
	if err != nil || countFiles != 0 || countBytes != 0 {
		t.Fatalf("backlog after the epoch = %d files, %d bytes, %v; want nothing left: the file is one epoch",
			countFiles, countBytes, err)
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
	_, err = src.Read(t.Context(), nil, next)
	checkRecovery(t, err, "big.jsonl changed after it was planned")
	if err := bucket.Delete(t.Context(), "big.jsonl"); err != nil {
		t.Fatal(err)
	}
	_, err = src.Read(t.Context(), nil, next)
	if !errors.Is(err, storage.ErrNotExist) {
		t.Fatalf("replay of a missing file = %v, want storage.ErrNotExist", err)
	}
	checkRecovery(t, err, "planned file big.jsonl is missing")
	if retries := src.Skipped().Retries; retries != 2*files.DefaultChunkRetries {
		t.Errorf("retries across two failed reads = %d, want %d", retries, 2*files.DefaultChunkRetries)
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
			chunked, _, cost := readAllRows(t, files.Rows("blank", dir, files.CSV, files.MemoryBound(chunkBound)))
			if cost.epochs != 1 {
				t.Fatalf("the file took %d epochs, want 1", cost.epochs)
			}
			if cost.pieces < 3 {
				t.Fatalf("the epoch came in %d pieces, want several: each one is decoded with the header in front of it", cost.pieces)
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
// arrives that the narrower kind cannot hold. The whole file is one epoch,
// and the epoch pins the schema of the whole file before it decodes a
// single piece, so the rows of the pieces before the widening come out in
// the wider kind too. The two paths therefore agree on every row down to
// the kind of the value, not merely on the number it holds.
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

	chunked, chunkedSchema, cost := readAllRows(t, files.Rows("widen", dir, files.CSV, files.MemoryBound(chunkBound)))
	if cost.epochs != 1 {
		t.Fatalf("the file took %d epochs, want 1: the widening must happen inside one epoch", cost.epochs)
	}
	if cost.pieces < 3 {
		t.Fatalf("the epoch came in %d pieces, want several, with the widening record in a later one", cost.pieces)
	}
	whole, wholeSchema, _ := readAllRows(t, files.Rows("widen", dir, files.CSV))
	if len(whole) != 400 {
		t.Fatalf("the fast path read %d rows, want 400", len(whole))
	}
	if !sameSchemaNames(chunkedSchema, wholeSchema) {
		t.Fatalf("the two paths ended with different schemas:\n chunked: %v\n whole:   %v", chunkedSchema, wholeSchema)
	}
	if kind := wholeSchema.Columns()[0].Kind; kind != row.KindFloat {
		t.Fatalf("the id column settled on %v, want a float: one record does not fit an integer", kind)
	}
	// Every row is the same row, kind and all: a value read in a piece
	// before the widening is a float too, because the epoch pinned the
	// schema of the whole file before it decoded any of it.
	sameRows(t, chunked, whole)
}

// sameSchemaNames reports whether two schemas name the same columns with
// the same kinds.
func sameSchemaNames(left, right *row.Schema) bool {
	if left == nil || right == nil {
		return left == right
	}
	return left.String() == right.String()
}

func TestChunkBeforeCSVHeader(t *testing.T) {
	for _, content := range []string{"", "id", "id\r\n1\r\n2\r\n"} {
		dir := t.TempDir()
		bucket, err := storage.Open(t.Context(), dir)
		if err != nil {
			t.Fatal(err)
		}
		put(t, bucket, "data.csv", strings.Repeat("\r\n", 6)+content)
		source := files.Rows("raw", dir, files.CSV, files.MemoryBound(8))
		upto, err := source.Latest(t.Context(), nil)
		if err != nil {
			t.Fatal(err)
		}
		got, err := source.Read(t.Context(), nil, upto)
		if err != nil {
			t.Fatal(err)
		}
		whole, err := files.Rows("raw", dir, files.CSV).Read(t.Context(), nil, upto)
		if err != nil {
			t.Fatal(err)
		}
		sameRows(t, got.Rows, whole.Rows)
	}
}
