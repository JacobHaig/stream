package files_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"testing"

	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/source/files"
	"github.com/uhstray-io/stream/storage"
	"github.com/uhstray-io/stream/zset"
)

// What an ingestion does with input it cannot read: the mode, the skip
// mode, the retries and the schema policy.

// goodLines writes that many JSON Lines records, counting from first.
func goodLines(first, records int) string {
	var text strings.Builder
	for i := first; i < first+records; i++ {
		fmt.Fprintf(&text, "{\"id\":%d,\"page\":\"page-%03d\"}\n", i, i)
	}
	return text.String()
}

// damagedLines writes that many records with the one at index bad left unclosed, so
// that it cannot decode.
func damagedLines(records, bad int) string {
	lines := strings.Split(strings.TrimSuffix(goodLines(0, records), "\n"), "\n")
	lines[bad] = `{"id":` + fmt.Sprint(bad) + `,"page":`
	return strings.Join(lines, "\n") + "\n"
}

func localBucket(t *testing.T) (string, storage.Bucket) {
	t.Helper()
	dir := t.TempDir()
	bucket, err := storage.Open(t.Context(), dir)
	if err != nil {
		t.Fatal(err)
	}
	return dir, bucket
}

// TestStrictModeCommitsNothing: the default is that one record nobody can
// read fails the whole epoch. A pipeline has to ask for anything else,
// because data that disappears quietly is worse than an ingestion that
// stops and says why.
func TestStrictModeCommitsNothing(t *testing.T) {
	dir, bucket := localBucket(t)
	put(t, bucket, "day1.jsonl", damagedLines(40, 17))
	for _, mode := range []struct {
		name string
		opts []files.Option
	}{
		{"the default", nil},
		{"strict, said", []files.Option{files.IngestMode(files.Strict)}},
		{"strict beats a skip mode", []files.Option{files.IngestMode(files.Strict), files.SkipBad(files.SkipFile)}},
	} {
		t.Run(mode.name, func(t *testing.T) {
			src := files.Rows("strict", dir, files.JSON, mode.opts...)
			if _, err := src.Latest(t.Context(), nil); err == nil {
				t.Fatal("a record that cannot be read was taken in")
			}
		})
	}
}

// TestPermissiveSkipsTheRecord: the valid rows are committed and the one
// record that cannot be read is left out, counted and reported.
func TestPermissiveSkipsTheRecord(t *testing.T) {
	dir, bucket := localBucket(t)
	put(t, bucket, "day1.jsonl", damagedLines(40, 17))
	quarantine := &recordingQuarantine{}
	src := files.Rows("permissive", dir, files.JSON,
		files.IngestMode(files.Permissive), files.SkipBad(files.SkipRecord),
		files.ReportSkippedTo(quarantine))
	rows, _, epochs := readAllRows(t, src)
	if epochs != 1 || len(rows) != 39 {
		t.Fatalf("read %d rows in %d epochs, want 39 in 1", len(rows), epochs)
	}
	stats := src.Skipped()
	if stats.Total != 1 || stats.Last == nil || stats.Last.Line != 18 {
		t.Fatalf("skipped = %+v, want one record on line 18", stats)
	}
	reported := quarantine.all()
	if len(reported) != 1 || reported[0].Unit != files.SkipRecord || reported[0].Line != 18 {
		t.Fatalf("quarantine holds %v, want one record on line 18", reported)
	}
	if reported[0].Source != "permissive" || reported[0].File != "day1.jsonl" {
		t.Fatalf("quarantine entry %+v does not name the source and the file", reported[0])
	}
}

// TestPermissiveSkipsTheSegment: a chunk that cannot be read is left out
// and the chunks after it are read on, so one patch of damage costs one
// chunk and not the file.
func TestPermissiveSkipsTheSegment(t *testing.T) {
	dir, bucket := localBucket(t)
	content := damagedLines(400, 210)
	put(t, bucket, "big.jsonl", content)
	quarantine := &recordingQuarantine{}
	src := files.Rows("segments", dir, files.JSON, files.MemoryBound(chunkBound),
		files.IngestMode(files.Permissive), files.SkipBad(files.SkipSegment),
		files.ReportSkippedTo(quarantine))
	rows, _, epochs := readAllRows(t, src)
	if epochs < 3 {
		t.Fatalf("the file was read in %d epochs, want several chunks", epochs)
	}
	if len(rows) == 0 || len(rows) >= 399 {
		t.Fatalf("read %d of 400 records: a whole chunk should be missing, and only one", len(rows))
	}
	reported := quarantine.all()
	if len(reported) != 1 || reported[0].Unit != files.SkipSegment {
		t.Fatalf("quarantine holds %v, want one segment", reported)
	}
	if reported[0].Bytes <= 0 || reported[0].Bytes > chunkBound {
		t.Fatalf("the skipped segment is %d bytes, want a chunk of at most %d", reported[0].Bytes, chunkBound)
	}
	if got := src.Skipped().Segments; got != 1 {
		t.Fatalf("Skipped().Segments = %d, want 1", got)
	}
	// Every row that was read is a row of the file, in file order.
	for i := 1; i < len(rows); i++ {
		if rows[i-1].Row.Get(0).Int() >= rows[i].Row.Get(0).Int() {
			t.Fatalf("rows %d and %d are out of order: %v, %v", i-1, i, rows[i-1], rows[i])
		}
	}
}

// TestPermissiveSkipsTheWholeFile: the file with the bad record is left out
// and the files beside it are read.
func TestPermissiveSkipsTheWholeFile(t *testing.T) {
	dir, bucket := localBucket(t)
	put(t, bucket, "a-good.jsonl", goodLines(0, 20))
	put(t, bucket, "b-bad.jsonl", damagedLines(20, 9))
	put(t, bucket, "c-good.jsonl", goodLines(100, 20))
	quarantine := &recordingQuarantine{}
	src := files.Rows("files", dir, files.JSON,
		files.IngestMode(files.Permissive), files.SkipBad(files.SkipFile),
		files.ReportSkippedTo(quarantine))
	rows, _, _ := readAllRows(t, src)
	if len(rows) != 40 {
		t.Fatalf("read %d rows, want the 40 of the two files that read", len(rows))
	}
	reported := quarantine.all()
	if len(reported) != 1 || reported[0].Unit != files.SkipFile || reported[0].File != "b-bad.jsonl" {
		t.Fatalf("quarantine holds %v, want the one bad file", reported)
	}
	if got := src.Skipped().Files; got != 1 {
		t.Fatalf("Skipped().Files = %d, want 1", got)
	}
}

// TestSkipFileGivesUpOnTheRestOfAChunkedFile: a file read in chunks has had
// its earlier chunks committed already, so leaving the file out leaves out
// what is left of it. The source must not come back to it, and reading the
// epoch again must read none of it either, which is what a replay after a
// crash does.
func TestSkipFileGivesUpOnTheRestOfAChunkedFile(t *testing.T) {
	dir, bucket := localBucket(t)
	put(t, bucket, "big.jsonl", damagedLines(400, 210))
	put(t, bucket, "zzz-after.jsonl", goodLines(1000, 10))
	quarantine := &recordingQuarantine{}
	src := files.Rows("giveup", dir, files.JSON, files.MemoryBound(chunkBound),
		files.IngestMode(files.Permissive), files.SkipBad(files.SkipFile),
		files.ReportSkippedTo(quarantine))

	var from []byte
	var before, after zset.Batch[row.Row]
	gaveUp := false
	for range 100 {
		next, batch := epoch(t, src, from)
		if string(next) == string(from) {
			break
		}
		if gaveUp {
			after = append(after, batch.Rows...)
		} else {
			before = append(before, batch.Rows...)
		}
		if len(quarantine.all()) > 0 && !gaveUp {
			gaveUp = true
			// The epoch that gave up read nothing of the file, and a
			// replay of it reads nothing either.
			replay := files.Rows("giveup", dir, files.JSON, files.MemoryBound(chunkBound),
				files.IngestMode(files.Permissive), files.SkipBad(files.SkipFile))
			again, err := replay.Read(t.Context(), from, next)
			if err != nil {
				t.Fatalf("replaying the epoch that gave up failed: %v", err)
			}
			if len(again.Rows) != 0 {
				t.Fatalf("replaying the epoch that gave up read %d rows, want none", len(again.Rows))
			}
		}
		from = next
	}
	if !gaveUp {
		t.Fatal("the source never gave up on the damaged file")
	}
	reported := quarantine.all()
	if len(reported) != 1 || reported[0].Unit != files.SkipFile || reported[0].File != "big.jsonl" {
		t.Fatalf("quarantine holds %v, want the one file given up on", reported)
	}
	if reported[0].Ingested <= 0 {
		t.Fatalf("the report says %d bytes were taken in before the file was given up on, want the chunks that were",
			reported[0].Ingested)
	}
	// The source moved on: the file that sorts after the damaged one is
	// still read, and the damaged one is never read again.
	if len(after) != 10 {
		t.Fatalf("after giving up the source read %d rows, want the 10 of the file beside it", len(after))
	}
	if len(before) == 0 {
		t.Fatal("no chunk of the damaged file was read before the bad one")
	}
}

// TestChunkRetriesAreCountedAndRecover: a read that fails for a reason
// outside the data is tried again, which is the point of a retry, and every
// attempt after the first is counted so that an operator can see how much
// work the source redid.
func TestChunkRetriesAreCountedAndRecover(t *testing.T) {
	dir, bucket := localBucket(t)
	put(t, bucket, "big.jsonl", goodLines(0, 400))
	flaky := &flakyBucket{Bucket: bucket}
	src := files.Rows("flaky", dir, files.JSON, files.MemoryBound(chunkBound),
		files.ChunkRetries(2),
		files.WithOpener(func(context.Context, string) (storage.Bucket, error) { return flaky, nil }))
	// The first epoch runs on a well backend, so that the schema is
	// inferred and the counts below are the ingestion's own.
	from, batch := epoch(t, src, nil)
	rows := batch.Rows
	flaky.failNext(2)
	more, _, epochs := readAllRowsFrom(t, src, from)
	rows = append(rows, more...)
	if len(rows) != 400 {
		t.Fatalf("read %d rows, want all 400: the failures were meant to be ridden out", len(rows))
	}
	if epochs < 2 {
		t.Fatalf("the file was read in %d further epochs, want several chunks", epochs)
	}
	if got := src.Skipped().Retries; got < 2 {
		t.Fatalf("Skipped().Retries = %d, want at least the 2 failures that were retried", got)
	}
}

// TestChunkRetriesRunOut: a read that fails every time is uningestible, and
// in strict mode that fails the ingestion rather than losing the chunk.
func TestChunkRetriesRunOut(t *testing.T) {
	dir, bucket := localBucket(t)
	put(t, bucket, "big.jsonl", goodLines(0, 400))
	flaky := &flakyBucket{Bucket: bucket}
	src := files.Rows("flaky", dir, files.JSON, files.MemoryBound(chunkBound),
		files.ChunkRetries(2),
		files.WithOpener(func(context.Context, string) (storage.Bucket, error) { return flaky, nil }))
	from, _ := epoch(t, src, nil)
	flaky.failNext(1000)
	if _, err := src.Latest(t.Context(), from); err == nil {
		t.Fatal("a chunk that never reads was taken in")
	}
	if got := src.Skipped().Retries; got != 2 {
		t.Fatalf("Skipped().Retries = %d, want the 2 retries that were asked for", got)
	}
}

// TestSchemaPolicy: each of the three policies is enforced. The input is
// the same in every case; only the policy differs.
func TestSchemaPolicy(t *testing.T) {
	for _, shape := range []struct {
		name       string
		policy     files.SchemaPolicy
		growsLater bool
	}{
		{"evolve", files.EvolveSchema, true},
		{"grow once", files.GrowSchemaOnce, false},
		{"locked", files.LockSchema, false},
	} {
		t.Run(shape.name, func(t *testing.T) {
			dir, bucket := localBucket(t)
			put(t, bucket, "day1.jsonl", `{"id":1,"page":"home"}`+"\n")
			src := files.Rows("policy", dir, files.JSON, files.WithSchemaPolicy(shape.policy))
			first, batch := epoch(t, src, nil)
			if names(batch.Schema) != "id,page" {
				t.Fatalf("the initial schema is %v", batch.Schema)
			}
			put(t, bucket, "day2.jsonl", `{"id":2,"page":"cart","seq":7}`+"\n")
			second, err := src.Latest(t.Context(), first)
			if shape.growsLater {
				if err != nil {
					t.Fatalf("%s should let the schema grow later: %v", shape.policy, err)
				}
				grown, _ := src.SchemaAt(t.Context(), second)
				if names(grown) != "id,page,seq" {
					t.Fatalf("the schema after the second epoch is %v", grown)
				}
				return
			}
			if err == nil {
				t.Fatalf("%s let the schema grow after the initial load", shape.policy)
			}
			for _, want := range []string{"seq", shape.policy.String()} {
				if !strings.Contains(err.Error(), want) {
					t.Fatalf("error %q does not mention %q", err, want)
				}
			}
		})
	}
}

// TestGrowSchemaOnceAllowsTheInitialLoad: growing once means the initial
// load may settle the shape, however many files it takes in.
func TestGrowSchemaOnceAllowsTheInitialLoad(t *testing.T) {
	dir, bucket := localBucket(t)
	put(t, bucket, "a.jsonl", `{"id":1,"page":"home"}`+"\n")
	put(t, bucket, "b.jsonl", `{"id":2,"page":"cart","seq":7}`+"\n")
	src := files.Rows("growonce", dir, files.JSON, files.WithSchemaPolicy(files.GrowSchemaOnce),
		files.SampleFiles(1))
	next, batch := epoch(t, src, nil)
	if names(batch.Schema) != "id,page,seq" {
		t.Fatalf("the initial load settled on %v, want all three columns", batch.Schema)
	}
	put(t, bucket, "c.jsonl", `{"id":3,"page":"pay","extra":1}`+"\n")
	if _, err := src.Latest(t.Context(), next); err == nil {
		t.Fatal("the schema grew after the initial load")
	}
}

// TestSchemaBreakingInputFailsInBothModes: input the schema cannot take is
// not a bad record that a permissive ingestion may pass over. Committing
// the valid rows under a schema that is wrong is worse than failing.
func TestSchemaBreakingInputFailsInBothModes(t *testing.T) {
	for _, mode := range []files.Mode{files.Strict, files.Permissive} {
		for _, skip := range []files.SkipMode{files.SkipRecord, files.SkipSegment, files.SkipFile} {
			t.Run(fmt.Sprintf("%s/%s", mode, skip), func(t *testing.T) {
				dir, bucket := localBucket(t)
				put(t, bucket, "day1.jsonl", `{"id":1,"page":"home"}`+"\n")
				src := files.Rows("breaking", dir, files.JSON,
					files.Evolve(row.FailOnNewColumns),
					files.IngestMode(mode), files.SkipBad(skip))
				next, _ := epoch(t, src, nil)
				put(t, bucket, "day2.jsonl", `{"id":2,"page":"cart","seq":7}`+"\n")
				if _, err := src.Latest(t.Context(), next); err == nil {
					t.Fatalf("%s mode with skip %s took in input the schema cannot hold", mode, skip)
				}
			})
		}
	}
	// A locked schema is the same answer: the policy error is one no mode
	// may skip either.
	for _, mode := range []files.Mode{files.Strict, files.Permissive} {
		t.Run("locked/"+mode.String(), func(t *testing.T) {
			dir, bucket := localBucket(t)
			put(t, bucket, "day1.jsonl", `{"id":1,"page":"home"}`+"\n")
			src := files.Rows("locked", dir, files.JSON, files.WithSchemaPolicy(files.LockSchema),
				files.IngestMode(mode), files.SkipBad(files.SkipFile))
			next, _ := epoch(t, src, nil)
			put(t, bucket, "day2.jsonl", `{"id":2,"page":"cart","seq":7}`+"\n")
			if _, err := src.Latest(t.Context(), next); err == nil {
				t.Fatalf("%s mode took in input a locked schema cannot hold", mode)
			}
		})
	}
}

// TestChunkedCSVBadRecordLineNumbers: a CSV chunk is decoded with the
// file's header record in front of it, so a line number the reader gives
// counts from the header and not from the start of the file. The source
// corrects it, because a line number nobody can use to find the record is
// no better than none.
func TestChunkedCSVBadRecordLineNumbers(t *testing.T) {
	lines := strings.Split(strings.TrimSuffix(csvOf(200), "\n"), "\n")
	// csvOf writes a header and then one record per line, except every
	// tenth, which holds a newline inside a quoted field. Pick a damaged
	// record after several of those, so the count has to be right.
	const damaged = 160 // the index in lines, so file line 161
	lines[damaged] = `not-a-number,page-xxx,"unclosed`
	put := strings.Join(lines, "\n") + "\n"
	dir, bucket := localBucket(t)
	if err := bucket.Put(t.Context(), "bad.csv", strings.NewReader(put)); err != nil {
		t.Fatal(err)
	}
	var reported []*files.BadRecordError
	src := files.Rows("badcsv", dir, files.CSV, files.MemoryBound(chunkBound),
		files.SkipBadRecords(func(bad *files.BadRecordError) { reported = append(reported, bad) }))
	if _, _, epochs := readAllRows(t, src); epochs < 2 {
		t.Fatalf("the file was read in %d epochs, want several chunks", epochs)
	}
	if len(reported) == 0 {
		t.Fatal("nothing was reported as skipped")
	}
	if reported[0].Line != damaged+1 {
		t.Fatalf("the damaged record was reported at line %d, want %d", reported[0].Line, damaged+1)
	}
}

// recordingQuarantine keeps every piece of input a source left out, the way
// a quarantine table will.
type recordingQuarantine struct {
	mutex sync.Mutex
	seen  []*files.SkippedInput
}

func (quarantine *recordingQuarantine) Report(_ context.Context, skipped *files.SkippedInput) error {
	quarantine.mutex.Lock()
	defer quarantine.mutex.Unlock()
	// An epoch may be decoded twice (Read after Latest, or a replay after
	// a crash), so each piece of input is recorded once.
	for _, had := range quarantine.seen {
		if had.File == skipped.File && had.Unit == skipped.Unit &&
			had.Line == skipped.Line && had.Offset == skipped.Offset {
			return nil
		}
	}
	quarantine.seen = append(quarantine.seen, skipped)
	return nil
}

func (quarantine *recordingQuarantine) all() []*files.SkippedInput {
	quarantine.mutex.Lock()
	defer quarantine.mutex.Unlock()
	return append([]*files.SkippedInput(nil), quarantine.seen...)
}

// flakyBucket fails the first few reads of an object's bytes, the way a
// backend that is briefly unwell does. Everything else it passes through.
type flakyBucket struct {
	storage.Bucket
	mutex    sync.Mutex
	failures int
}

// failNext makes the next count reads of an object's bytes fail.
func (flaky *flakyBucket) failNext(count int) {
	flaky.mutex.Lock()
	defer flaky.mutex.Unlock()
	flaky.failures = count
}

var errFlaky = errors.New("the backend is unwell")

func (flaky *flakyBucket) fail() bool {
	flaky.mutex.Lock()
	defer flaky.mutex.Unlock()
	if flaky.failures == 0 {
		return false
	}
	flaky.failures--
	return true
}

func (flaky *flakyBucket) Open(ctx context.Context, key string) (io.ReadCloser, error) {
	if flaky.fail() {
		return nil, fmt.Errorf("open %s: %w", key, errFlaky)
	}
	return flaky.Bucket.Open(ctx, key)
}

func (flaky *flakyBucket) OpenRange(ctx context.Context, key string, offset, length int64) (io.ReadCloser, error) {
	if flaky.fail() {
		return nil, fmt.Errorf("open range of %s: %w", key, errFlaky)
	}
	return storage.OpenRange(ctx, flaky.Bucket, key, offset, length)
}
