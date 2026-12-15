package files_test

import (
	"bytes"
	"context"
	"fmt"
	"math"
	"runtime"
	"runtime/debug"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/uhstray-io/stream/internal/dataflow"
	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/source/files"
	"github.com/uhstray-io/stream/storage"
)

// Reading a corrupt file in chunks.
//
// chunk_test.go holds the chunked path to its promise on input somebody
// meant to write. This file holds it to the same promise on input nobody
// meant to write: a file that stops in the middle of a record, bytes
// spliced into one, a delimiter that is not there, a quote that never
// closes, a NUL byte, a stray carriage return. The damage is aimed at a
// chunk boundary as often as at the middle of a chunk, because a boundary
// is where a reader that gets this wrong cuts a record in two.
//
// Five properties hold for every input, whatever it is:
//
//  1. Nothing panics, in planning an epoch or in reading one. Every test
//     here holds this one, because a panic in a test is a failed test.
//  2. An epoch gives its rows or an error, never both and never half. The
//     offset a failing epoch started from is still good after it: a source
//     that saw the failure and a source that did not both read on from it
//     the same way. checkEveryProperty holds this for whatever the fuzzer
//     builds, and TestFailedEpochKeepsTheOffsetGood holds it for a failure
//     that is certain to happen.
//  3. A run that reads straight through gives what a run that throws the
//     source away and starts again at every epoch boundary gives, which is
//     what a crashed process that comes back with nothing but its offsets
//     does. checkEveryProperty holds this.
//  4. With files.SkipBadRecords, the rows of the chunked path are a subset
//     of the rows of the fast path over the same bytes. checkEveryProperty
//     holds this.
//  5. What a run holds in memory follows the bound, not the size of the
//     file. TestChunkedReadHoldsOnlyAChunk measures this; it is the only
//     test here that writes a file of megabytes.
//
// Two defects were found here and fixed, and the inputs that found them
// are in the corpus so that they stay fixed. A CSV value that did not fit
// its column was reported at line 1 rather than at its own line, so
// SkipBadRecords refused to skip it (an error on the header line is never
// skipped) and the whole epoch failed while the chunked path read every
// chunk before it: TestAValueThatDoesNotFitIsSkipped is that one in five
// lines of CSV. And the prefix a CSV chunk was decoded with stopped at the
// file's first record even when that record was a blank line, so the
// reader passed over it and ate the chunk's own first record as a header:
// TestChunkedCSVWithBlankLinesBeforeTheHeader is that one.

// wholeBound is a bound no test file comes near, so the source reads a file
// whole: that is the fast path the chunked path is compared with.
const wholeBound = 1 << 30

// maxFuzzEpochs stops a run that never ends. No file these tests write
// needs anything like this many epochs, so reaching it is a failure.
const maxFuzzEpochs = 4000

// generatedSchema is the schema of the files jsonLinesOf and csvOf write.
// The tests give it to the source instead of letting it infer one, because
// inference is a different path with different promises: it decodes a
// sample of the file whole, before any chunk is planned (see Rows), so on
// damaged bytes it would fail before the chunked path ever ran, and its
// memory is not the chunked path's memory. The chunked path is what is
// under test here.
var generatedSchema = row.MustSchema(
	row.Column{Name: "id", Kind: row.KindInt, Nullable: true},
	row.Column{Name: "page", Kind: row.KindString, Nullable: true},
	row.Column{Name: "note", Kind: row.KindString, Nullable: true},
)

// corruptFile is one damaged file to read: the bytes as written, the clean
// bytes they were made from, and a few words about what was done to them,
// for the failure message.
type corruptFile struct {
	format   files.Format
	key      string
	clean    []byte
	data     []byte
	damage   string
	position int // where in the clean bytes the damage landed
	records  int
}

func (sample corruptFile) String() string {
	return fmt.Sprintf("%s: %d records, %s at byte %d of %d, written as %d bytes",
		sample.key, sample.records, sample.damage, sample.position, len(sample.clean), len(sample.data))
}

// seedCorruption is one entry of the fuzz corpus, in the order f.Fuzz takes
// its arguments.
type seedCorruption struct {
	shape   byte
	records uint16
	kind    byte
	where   uint16
	aim     byte
	splice  []byte
}

// fuzzCorruptions is the seed corpus. Every kind of damage is seeded twice
// for each format, once aimed at a chunk boundary and once left to land
// anywhere, because the boundary cases are the ones worth the effort and
// the others keep the corpus honest. shape picks the format: even is JSON
// Lines, odd is CSV.
var fuzzCorruptions = func() []seedCorruption {
	var seeds []seedCorruption
	for kind := byte(0); kind < byte(len(damageNames)); kind++ {
		for shape := byte(0); shape < 2; shape++ {
			seeds = append(seeds,
				seedCorruption{shape: shape, records: 400, kind: kind, where: 3, aim: 5},
				seedCorruption{shape: shape, records: 260, kind: kind, where: 1831, aim: 0})
		}
	}
	// A few larger files, so that the corpus covers a file of a couple of
	// hundred kilobytes and dozens of chunks as well as small ones.
	seeds = append(seeds,
		seedCorruption{shape: 0, records: 1900, kind: 4, where: 17, aim: 3},
		seedCorruption{shape: 1, records: 1900, kind: 4, where: 17, aim: 3},
		seedCorruption{shape: 0, records: 1900, kind: 1, where: 29, aim: 7, splice: []byte{0xff, 0xfe, 0x00, '\n', '{'}},
		seedCorruption{shape: 1, records: 1200, kind: 5, where: 9, aim: 1},
		// An input with no damage at all: the properties hold there too,
		// and it is the cheapest check that the harness itself works.
		seedCorruption{shape: 0, records: 300, kind: 255, where: 0, aim: 0})
	return seeds
}()

// damageNames name the kinds of damage, in the order the kind byte picks
// them. The last entry is "none", which the kind byte reaches only when it
// is out of range of the others.
var damageNames = []string{
	"truncated the file",
	"spliced bytes in",
	"overwrote bytes",
	"turned a delimiter into a space",
	"opened a quote that never closes",
	"made a record malformed",
	"inserted a NUL byte",
	"inserted a lone carriage return",
	"turned a delimiter into a carriage return",
}

// FuzzChunkedReadIsAtomic damages a generated file and reads it under a
// bound far smaller than the file, holding every run to the five properties
// at the top of this file.
func FuzzChunkedReadIsAtomic(f *testing.F) {
	for _, seed := range fuzzCorruptions {
		f.Add(seed.shape, seed.records, seed.kind, seed.where, seed.aim, seed.splice)
	}
	f.Fuzz(func(t *testing.T, shape byte, records uint16, kind byte, where uint16, aim byte, splice []byte) {
		checkEveryProperty(t, makeCorruptFile(shape, records, kind, where, aim, splice))
	})
}

// TestCorruptChunkedReads runs the damage the fuzzer applies as ordinary
// named cases, so that a failure says which kind of damage broke which
// property without anyone having to decode a corpus file.
func TestCorruptChunkedReads(t *testing.T) {
	for kind, damage := range damageNames {
		for shape, formatName := range []string{"json", "csv"} {
			for _, aim := range []struct {
				name string
				aim  byte
			}{{"at a chunk boundary", 4}, {"inside a chunk", 0}} {
				t.Run(fmt.Sprintf("%s/%s/%s", formatName, damage, aim.name), func(t *testing.T) {
					checkEveryProperty(t, makeCorruptFile(byte(shape), 300, byte(kind), 977, aim.aim, nil))
				})
			}
		}
	}
}

// makeCorruptFile builds a clean file of the shape the first argument picks,
// then damages it. The arguments are the fuzzer's, so every one of them is
// folded into the range it is allowed instead of being rejected: a fuzzer
// that has to guess a valid argument spends its budget guessing.
func makeCorruptFile(shape byte, records uint16, kind byte, where uint16, aim byte, splice []byte) corruptFile {
	sample := corruptFile{records: 20 + int(records)%2000}
	if shape%2 == 0 {
		sample.format, sample.key = files.JSON, "damaged.jsonl"
		sample.clean = []byte(jsonLinesOf(sample.records))
	} else {
		sample.format, sample.key = files.CSV, "damaged.csv"
		sample.clean = []byte(csvOf(sample.records))
	}
	sample.position = damagePoint(sample.clean, where, aim)
	sample.data, sample.damage = damageBytes(sample.clean, kind, sample.position, splice, sample.format.Name == "csv")
	return sample
}

// damagePoint picks the byte the damage lands on. With aim set it lands
// within a few bytes of a chunk boundary, which is the place a chunked read
// has to get right; with aim zero it lands anywhere in the file.
func damagePoint(clean []byte, where uint16, aim byte) int {
	if len(clean) == 0 {
		return 0
	}
	if aim == 0 {
		return int(where) % len(clean)
	}
	bounds := chunkBoundaries(clean)
	if len(bounds) == 0 {
		return int(where) % len(clean)
	}
	near := bounds[int(where)%len(bounds)] + int(aim%9) - 4
	return min(max(near, 0), len(clean)-1)
}

// chunkBoundaries is where the source would end each chunk of clean under
// chunkBound: the last newline that fits the bound. It ignores quoted
// fields, which the source does not, so for CSV it is near the boundary
// rather than on it. Near is enough: the fuzzer is aiming, not asserting.
func chunkBoundaries(clean []byte) []int {
	var bounds []int
	start := 0
	for start < len(clean) {
		window := clean[start:min(start+chunkBound, len(clean))]
		end := bytes.LastIndexByte(window, '\n') + 1
		if end == 0 {
			break
		}
		start += end
		bounds = append(bounds, start)
	}
	return bounds
}

// damageBytes returns clean with one kind of damage done to it at position,
// and what was done. quoted says the format has quoted fields (CSV), which
// changes what a malformed record looks like.
func damageBytes(clean []byte, kind byte, position int, splice []byte, quoted bool) ([]byte, string) {
	if len(clean) == 0 {
		return clean, "nothing to damage"
	}
	position = min(max(position, 0), len(clean)-1)
	insert := func(what []byte) []byte {
		out := make([]byte, 0, len(clean)+len(what))
		out = append(out, clean[:position]...)
		out = append(out, what...)
		return append(out, clean[position:]...)
	}
	// The delimiter to damage is the first one at or after position; a
	// position past the last newline damages the last byte instead.
	delimiter := len(clean) - 1
	if found := bytes.IndexByte(clean[position:], '\n'); found >= 0 {
		delimiter = position + found
	}
	replaceDelimiter := func(with byte) []byte {
		out := bytes.Clone(clean)
		out[delimiter] = with
		return out
	}
	if int(kind) >= len(damageNames) {
		return bytes.Clone(clean), "left undamaged"
	}
	switch kind {
	case 0:
		return bytes.Clone(clean[:position]), damageNames[kind]
	case 1:
		return insert(spliceBytes(splice)), damageNames[kind]
	case 2:
		out := bytes.Clone(clean)
		copy(out[position:], spliceBytes(splice))
		return out, damageNames[kind]
	case 3:
		return replaceDelimiter(' '), damageNames[kind]
	case 4:
		return insert([]byte{'"'}), damageNames[kind]
	case 5:
		return malformedRecord(clean, position, quoted), damageNames[kind]
	case 6:
		return insert([]byte{0}), damageNames[kind]
	case 7:
		return insert([]byte{'\r'}), damageNames[kind]
	default:
		return replaceDelimiter('\r'), damageNames[kind]
	}
}

// spliceBytes is the fuzzer's bytes, capped so that one record cannot grow
// past the bound on its own, with a default that is not valid UTF-8 for the
// seeds that give none.
func spliceBytes(splice []byte) []byte {
	if len(splice) == 0 {
		return []byte{0xff, 0xfe, 0x00, '{'}
	}
	return splice[:min(len(splice), 64)]
}

// malformedRecord replaces the whole record that holds position with one
// that cannot decode: a JSON object that never closes, or a CSV row with
// more fields than the header has columns.
func malformedRecord(clean []byte, position int, quoted bool) []byte {
	start := bytes.LastIndexByte(clean[:position], '\n') + 1
	end := len(clean)
	if found := bytes.IndexByte(clean[position:], '\n'); found >= 0 {
		end = position + found
	}
	broken := []byte(`{"id":1,"page":`)
	if quoted {
		broken = []byte(`1,page-1,"note",extra,extra,extra`)
	}
	out := make([]byte, 0, len(clean)+len(broken))
	out = append(out, clean[:start]...)
	out = append(out, broken...)
	return append(out, clean[end:]...)
}

// checkEveryProperty reads one damaged file every way the properties ask
// for and fails the test when any of them breaks.
func checkEveryProperty(t *testing.T, sample corruptFile) {
	t.Helper()
	dir := t.TempDir()
	bucket, err := storage.Open(t.Context(), dir)
	if err != nil {
		t.Fatal(err)
	}
	put(t, bucket, sample.key, string(sample.data))
	ctx := t.Context()
	chunks := readPlan{format: sample.format, bound: chunkBound, schema: generatedSchema}

	// Property 3. The straight run keeps one source for the whole file; the
	// resumed run throws the source away after every epoch, so that nothing
	// but the offset crosses the boundary. They must agree on every row, on
	// where they stopped, and on whether they stopped because of an error.
	used, straight := runChunked(ctx, dir, chunks)
	resuming := chunks
	resuming.fresh = true
	_, resumed := runChunked(ctx, dir, resuming)
	if straight.overran || resumed.overran {
		t.Fatalf("%v: the source never ran out of epochs", sample)
	}
	if !slices.Equal(straight.rows, resumed.rows) {
		t.Fatalf("%v: the straight run and the resumed run differ at row %d:\n straight: %s\n resumed:  %s",
			sample, firstDiffering(straight.rows, resumed.rows), rowAt(straight.rows, firstDiffering(straight.rows, resumed.rows)),
			rowAt(resumed.rows, firstDiffering(straight.rows, resumed.rows)))
	}
	if (straight.err == nil) != (resumed.err == nil) {
		t.Fatalf("%v: the straight run ended with %v and the resumed run with %v", sample, straight.err, resumed.err)
	}
	if !bytes.Equal(straight.lastGood, resumed.lastGood) {
		t.Fatalf("%v: the straight run stopped at a different offset from the resumed run:\n%s\n%s",
			sample, straight.lastGood, resumed.lastGood)
	}

	// Property 2. An epoch that failed gave no rows with its error, and the
	// offset it started from is still good: the source that just failed and
	// a source that never saw the failure make the same thing of it.
	if straight.gaveRowsWithAnError {
		t.Fatalf("%v: an epoch returned rows together with its error: %v", sample, straight.err)
	}
	var unused atomic.Int64
	afterFailure := stepOnce(ctx, used, straight.lastGood)
	untouched := stepOnce(ctx, chunks.open(dir, &unused), straight.lastGood)
	if afterFailure.failed != untouched.failed || afterFailure.endedAt != untouched.endedAt || !slices.Equal(afterFailure.rows, untouched.rows) {
		t.Fatalf("%v: reading on from the last good offset differs between the source that stopped there and a new one:\n used:  %+v\n fresh: %+v",
			sample, afterFailure, untouched)
	}
	if afterFailure.failed && len(afterFailure.rows) != 0 {
		t.Fatalf("%v: the epoch after the last good offset failed and still gave %d rows", sample, len(afterFailure.rows))
	}
	if straight.err != nil && !afterFailure.failed {
		t.Fatalf("%v: the epoch failed with %v and then succeeded from the same offset, so the failure was not the file",
			sample, straight.err)
	}

	// Property 4. With bad records skipped, the chunked path may read fewer
	// records than the fast path: a chunk that holds no whole record fails
	// where a read of the whole file decodes on, and a record the chunked
	// path cannot reach is a record it does not give. That difference is
	// expected on malformed input. What the chunked path may never do is
	// give a row the fast path does not give, because every row of either
	// comes from the same bytes.
	skipping := chunks
	skipping.skip = true
	_, chunked := runChunked(ctx, dir, skipping)
	fast := skipping
	fast.bound = wholeBound
	_, whole := runChunked(ctx, dir, fast)
	if extra, found := notDrawnFrom(chunked.rows, whole.rows); found {
		t.Fatalf("%v: reading in chunks gave a row the fast path does not give: %s\n chunked: %d rows (%v)\n whole:   %d rows (%v)\n"+
			" TestAValueThatDoesNotFitIsSkipped holds the defect this fires on in five lines of CSV",
			sample, extra, len(chunked.rows), chunked.err, len(whole.rows), whole.err)
	}

	// Property 1 once more, on the path that runs before any chunk is
	// planned: with no schema given, the source infers one by decoding a
	// sample of the file. Damaged bytes must make that fail, not panic.
	// What it makes of them is not compared with anything, because a schema
	// inferred from damage is a schema of the damage.
	inferring := chunks
	inferring.schema, inferring.skip = nil, true
	runChunked(ctx, dir, inferring)
}

// TestAValueThatDoesNotFitIsSkipped is the whole of what the fuzzer found,
// in five lines of CSV and four of JSON Lines. It has nothing to do with
// reading in chunks: it is a plain whole-file read.
//
// A file holds one record whose id is not a number, and the schema says
// that column is an integer. SkipBadRecords says such a record is dropped
// and the rest of the file is read, and that the record is reported at the
// line it starts on. Both formats must do exactly that. CSV used to report
// the record at line 1, which is the header line, and decodeSkipping never
// skips an error on the header, so the whole epoch failed and not a single
// row of the file was read.
//
// Why it mattered to the chunked path: the fast path died on its first
// epoch while the chunked path committed every chunk before the bad one,
// so the chunked path ended up with rows the fast path never produced,
// breaking property 4. The fix is in the CSV reader, which now carries the
// record's own line through the conversion error.
func TestAValueThatDoesNotFitIsSkipped(t *testing.T) {
	jsonLines := `{"id":1,"page":"home","note":"a"}` + "\n" +
		`{"id":2,"page":"cart","note":"b"}` + "\n" +
		`{"id":"xx","page":"pay","note":"c"}` + "\n" +
		`{"id":4,"page":"out","note":"d"}` + "\n"
	for _, shape := range []struct {
		name    string
		format  files.Format
		key     string
		content string
		badLine int // the 1-based line the record that cannot decode starts on
	}{
		{"json", files.JSON, "small.jsonl", jsonLines, 3},
		{"csv", files.CSV, "small.csv", "id,page,note\n1,home,a\n2,cart,b\nxx,pay,c\n4,out,d\n", 4},
	} {
		t.Run(shape.name, func(t *testing.T) {
			dir := t.TempDir()
			bucket, err := storage.Open(t.Context(), dir)
			if err != nil {
				t.Fatal(err)
			}
			put(t, bucket, shape.key, shape.content)
			var reported []*files.BadRecordError
			source := files.Rows("small", dir, shape.format, files.MemoryBound(wholeBound),
				files.WithSchema(generatedSchema),
				files.SkipBadRecords(func(bad *files.BadRecordError) { reported = append(reported, bad) }))
			upto, err := source.Latest(t.Context(), nil)
			if err != nil {
				t.Fatalf("one record that cannot decode failed the whole epoch instead of being skipped: %v", err)
			}
			batch, err := source.Read(t.Context(), nil, upto)
			if err != nil {
				t.Fatalf("reading the epoch failed: %v", err)
			}
			if len(batch.Rows) != 3 {
				t.Fatalf("read %d rows, want the 3 records that decode", len(batch.Rows))
			}
			if len(reported) != 1 {
				t.Fatalf("%d records reported as skipped, want 1: %v", len(reported), reported)
			}
			if reported[0].Line != shape.badLine {
				t.Fatalf("the skipped record was reported at line %d, want %d, which is the line it starts on",
					reported[0].Line, shape.badLine)
			}
		})
	}
}

// readRun is what one run of a source over a file produced.
type readRun struct {
	rows     []string // every row of every epoch that succeeded, in order
	lastGood []byte   // the offset the last epoch that succeeded ended at
	epochs   int
	skipped  int
	err      error // what stopped the run, nil when it reached the end
	// gaveRowsWithAnError records the one thing an epoch may never do:
	// return rows and an error together.
	gaveRowsWithAnError bool
	overran             bool
}

// readPlan is how one run reads a folder: in which format, under which
// memory bound, from which schema, whether bad records are skipped, and
// whether the source survives an epoch boundary.
type readPlan struct {
	format files.Format
	bound  int64
	schema *row.Schema // nil infers one from a sample of the files
	skip   bool
	// fresh throws the source away after every epoch, so that nothing but
	// the offset survives a boundary, the way a process that died and came
	// back has nothing but the offsets it checkpointed.
	fresh bool
}

// open makes a source that reads dir the way the plan says, counting every
// skipped record in skipped.
func (how readPlan) open(dir string, skipped *atomic.Int64) *files.RowsSource {
	options := []files.Option{files.MemoryBound(how.bound)}
	if how.schema != nil {
		options = append(options, files.WithSchema(how.schema))
	}
	if how.skip {
		// The callback is called from several goroutines, and counting
		// there checks that it never panics either.
		options = append(options, files.SkipBadRecords(func(*files.BadRecordError) { skipped.Add(1) }))
	}
	return files.Rows("damaged", dir, how.format, options...)
}

// runChunked reads the folder to the end one epoch at a time and stops at
// the first error instead of failing the test, because an error is one of
// the two things an epoch is allowed to do and a damaged file is expected
// to produce one.
//
// The source that read the last epoch is returned, so that a caller can ask
// it to read on from where it stopped.
func runChunked(ctx context.Context, dir string, how readPlan) (*files.RowsSource, readRun) {
	var run readRun
	var skipped atomic.Int64
	open := func() *files.RowsSource { return how.open(dir, &skipped) }
	source := open()
	var from []byte
	for run.epochs < maxFuzzEpochs {
		if how.fresh {
			source = open()
		}
		upto, err := source.Latest(ctx, from)
		if err != nil {
			run.err = err
			break
		}
		if bytes.Equal(upto, from) {
			break
		}
		batch, err := source.Read(ctx, from, upto)
		if err != nil {
			run.err, run.gaveRowsWithAnError = err, len(batch.Rows) > 0
			break
		}
		run.rows = append(run.rows, renderRows(batch)...)
		run.lastGood, from = upto, upto
		run.epochs++
	}
	run.overran = run.epochs >= maxFuzzEpochs
	run.skipped = int(skipped.Load())
	return source, run
}

// epochStep is what one epoch did: the offset it ended at, the rows it
// gave and whether it failed.
type epochStep struct {
	endedAt string
	rows    []string
	failed  bool
}

// stepOnce plans and reads one epoch from an offset without failing the
// test, so that two sources can be asked what they make of the same offset.
func stepOnce(ctx context.Context, source *files.RowsSource, from []byte) epochStep {
	upto, err := source.Latest(ctx, from)
	if err != nil {
		return epochStep{failed: true}
	}
	batch, err := source.Read(ctx, from, upto)
	return epochStep{endedAt: string(upto), rows: renderRows(batch), failed: err != nil}
}

// renderRows writes every row of a batch as its weight and its named
// values. A column with no value is left out, so that a row read under the
// narrow schema of an early epoch compares equal to the same row read under
// the wider schema a later epoch ended with. Comparing the rows themselves
// would compare the schemas they happen to be padded to, which is not what
// any of these properties is about.
//
// A value is written with its kind and not only its number. A file is one
// epoch, and the epoch pins the schema of the whole file before it decodes
// a piece, so a column that widens anywhere in the file is that wide in
// every row of it: the chunked path gives what the fast path gives, down to
// whether a number is an integer or a float.
func renderRows(batch dataflow.RowBatch) []string {
	var columns []string
	if batch.Schema != nil {
		columns = batch.Schema.Names()
	}
	lines := make([]string, 0, len(batch.Rows))
	for _, change := range batch.Rows {
		var text strings.Builder
		fmt.Fprintf(&text, "%+d", change.Weight)
		for index, value := range change.Row.All() {
			if value.IsNull() || index >= len(columns) {
				continue
			}
			fmt.Fprintf(&text, " %s=%s", columns[index], value.String())
		}
		lines = append(lines, text.String())
	}
	return lines
}

// renderValue writes a value so that a whole number reads the same whether
// its column settled on an integer or on a float.
//
// Which it settled on is not a property of the record. A column widens when
// a record arrives that the narrower kind cannot hold, so a run that has
// read the whole file may hold a column as a float where a run that has
// read only the chunks before the widening still holds it as an integer.
// Both are right about the records they have seen, and the engine
// recomputes a table whose source column widened (ADR-0008 and ADR-0022).
// Comparing the two paths on the kind a column happened to be at would be
// comparing how much of the file each had read.
func renderValue(value row.Value) string {
	if value.Kind() != row.KindFloat {
		return value.String()
	}
	if number := value.Float(); number == math.Trunc(number) && !math.IsInf(number, 0) {
		return strconv.FormatFloat(number, 'f', -1, 64)
	}
	return value.String()
}

// notDrawnFrom returns the first row of got that source does not hold a
// copy of. Rows are compared as a multiset, so a row that appears twice in
// got has to appear twice in source.
func notDrawnFrom(got, source []string) (string, bool) {
	left := make(map[string]int, len(source))
	for _, line := range source {
		left[line]++
	}
	for _, line := range got {
		if left[line] == 0 {
			return line, true
		}
		left[line]--
	}
	return "", false
}

// firstDiffering is the index of the first row two runs disagree on.
func firstDiffering(left, right []string) int {
	for index := range min(len(left), len(right)) {
		if left[index] != right[index] {
			return index
		}
	}
	return min(len(left), len(right))
}

// rowAt names a row for a failure message, including the one past the end
// that a run which stopped early does not have.
func rowAt(rows []string, index int) string {
	if index >= len(rows) {
		return fmt.Sprintf("(no row %d of %d)", index, len(rows))
	}
	return rows[index]
}

// TestFailedEpochKeepsTheOffsetGood is property 2 on a failure that is
// certain to happen, because the fuzzer's damage is not: a record in the
// middle of the file cannot decode and the source is not told to skip bad
// records, so the epoch that reads the file fails every time.
//
// The failure must leave nothing behind. The file is one epoch however
// large it is, so the epoch that meets the bad record is the first one and
// it commits nothing at all: there is no prefix of the file to keep, and
// the offset the run holds is still the one it started from. Asking the
// same source again gives the same failure, and a source that can get past
// the record reads the file from that same offset and ends with every row
// the file holds. Re-reading the whole file is the point of the change: a
// reader downstream sees a file or nothing, never a prefix of one.
func TestFailedEpochKeepsTheOffsetGood(t *testing.T) {
	lines := strings.Split(strings.TrimSuffix(jsonLinesOf(600), "\n"), "\n")
	const badLine = 420                      // 1-based, far enough in to be several pieces deep
	lines[badLine-1] = `{"id":"never closed` // an object with no end, so it cannot decode
	content := strings.Join(lines, "\n") + "\n"

	dir := t.TempDir()
	bucket, err := storage.Open(t.Context(), dir)
	if err != nil {
		t.Fatal(err)
	}
	put(t, bucket, "bad.jsonl", content)
	ctx := t.Context()
	chunks := readPlan{format: files.JSON, bound: chunkBound, schema: generatedSchema}

	failing, run := runChunked(ctx, dir, chunks)
	if run.err == nil {
		t.Fatal("a file with a record that cannot decode was read to the end without an error")
	}
	if run.gaveRowsWithAnError {
		t.Fatalf("the failing epoch gave rows with its error: %v", run.err)
	}
	if run.epochs != 0 || len(run.rows) != 0 {
		t.Fatalf("the run committed %d epochs and %d rows before it failed, want none: the file is one epoch and that epoch failed",
			run.epochs, len(run.rows))
	}
	if run.lastGood != nil {
		t.Fatalf("the failing run kept the offset %s, want the one it started from: no part of the file was committed",
			run.lastGood)
	}

	// The same source, asked again from the offset it already had, does the
	// same thing. It is the file that is wrong, not the state of the run.
	for attempt := range 3 {
		again := stepOnce(ctx, failing, run.lastGood)
		if !again.failed || len(again.rows) != 0 {
			t.Fatalf("attempt %d from the last good offset gave %d rows and failed=%v, want a failure with no rows",
				attempt, len(again.rows), again.failed)
		}
	}

	// A source that skips bad records reads from that same offset, which is
	// what says the offset was never half-written: it reads the file from
	// the start, and what it gives is exactly what a skipping run straight
	// through gives.
	skipping := chunks
	skipping.skip = true
	_, wholeSkip := runChunked(ctx, dir, skipping)
	if wholeSkip.err != nil {
		t.Fatalf("a skipping run over the same file failed: %v", wholeSkip.err)
	}
	if wholeSkip.skipped == 0 {
		t.Fatal("the skipping run reported no skipped record")
	}
	resumed := resumeSkipping(ctx, t, dir, run.lastGood)
	got := append(append([]string{}, run.rows...), resumed...)
	if !slices.Equal(got, wholeSkip.rows) {
		t.Fatalf("resuming from the last good offset gave %d rows, a run straight through gave %d; they first differ at %d",
			len(got), len(wholeSkip.rows), firstDiffering(got, wholeSkip.rows))
	}
	if len(got) != 599 {
		t.Fatalf("read %d rows, want 599 (one of the 600 records is bad)", len(got))
	}
}

// resumeSkipping reads to the end from an offset with a fresh source that
// skips bad records, and returns the rows it read.
func resumeSkipping(ctx context.Context, t *testing.T, dir string, from []byte) []string {
	t.Helper()
	var rows []string
	source := files.Rows("resumed", dir, files.JSON, files.MemoryBound(chunkBound),
		files.WithSchema(generatedSchema), files.SkipBadRecords(func(*files.BadRecordError) {}))
	for range maxFuzzEpochs {
		upto, err := source.Latest(ctx, from)
		if err != nil {
			t.Fatalf("resuming from the last good offset failed: %v", err)
		}
		if bytes.Equal(upto, from) {
			return rows
		}
		batch, err := source.Read(ctx, from, upto)
		if err != nil {
			t.Fatalf("resuming from the last good offset failed to read: %v", err)
		}
		rows = append(rows, renderRows(batch)...)
		from = upto
	}
	t.Fatal("the resumed run never ran out of epochs")
	return nil
}

// memoryBoundForPeak is the bound the memory measurement runs under. It is
// larger than chunkBound so that the chunks are the size a real node would
// read, and far smaller than either file.
const memoryBoundForPeak = 256 << 10

// TestChunkedReadHoldsOnlyAChunk is property 5: the memory a run holds
// follows the bound, not the size of the file. It reads two files under the
// same bound, one eight times the other, and samples the heap while each
// runs. If the chunked path held the file, the peak would grow with it.
//
// Each file is one epoch, so the run takes it with ReadChunked, which is
// what a caller that cannot hold a whole epoch does. Read would hand back
// the epoch's rows in one batch, and for a file this size that batch is the
// memory the pieces exist to avoid.
//
// The rows of each piece are thrown away as soon as they are counted, the
// way an engine that has written a piece forgets it. Keeping them would
// measure the test's own appetite instead of the source's.
//
// Two of the measured runs are given the schema. The third infers one, and
// is held to the same bound: a source with nothing configured is the case
// the fallback exists for, so inferring a schema must not read a file
// larger than the node whole before the first chunk is ever planned.
func TestChunkedReadHoldsOnlyAChunk(t *testing.T) {
	small := measureChunkedRead(t, 26_000, generatedSchema)
	large := measureChunkedRead(t, 208_000, generatedSchema)
	t.Logf("bound %d bytes; small file %d bytes in %d epochs of %d pieces, peak heap %d bytes above idle, %d allocated in all",
		memoryBoundForPeak, small.size, small.epochs, small.pieces, small.peak, small.total)
	t.Logf("bound %d bytes; large file %d bytes in %d epochs of %d pieces, peak heap %d bytes above idle, %d allocated in all",
		memoryBoundForPeak, large.size, large.epochs, large.pieces, large.peak, large.total)
	inferred := measureChunkedRead(t, 208_000, nil)
	t.Logf("the same large file with the schema inferred rather than given: peak heap %d bytes above idle, %d allocated in all",
		inferred.peak, inferred.total)
	if inferred.rows != inferred.records {
		t.Fatalf("the inferred run read %d of %d rows", inferred.rows, inferred.records)
	}

	if large.rows != large.records || small.rows != small.records {
		t.Fatalf("read %d of %d rows and %d of %d rows", small.rows, small.records, large.rows, large.records)
	}
	// The peak must not track the file. The file grew by this many bytes;
	// an eighth of that is far more slack than a path that holds one chunk
	// needs, and far less than a path that holds the file would use.
	grew := int64(large.size - small.size)
	if large.peak > small.peak+grew/8 {
		t.Fatalf("the file grew by %d bytes and the peak heap grew by %d (from %d to %d), so the peak tracks the file",
			grew, large.peak-small.peak, small.peak, large.peak)
	}
	// And in absolute terms the run never holds a large part of the file.
	if large.peak > int64(large.size)/2 {
		t.Fatalf("reading a file of %d bytes held %d bytes of heap at its peak", large.size, large.peak)
	}
	// Inference reads a chunk of a file too large for the node, not the
	// file. It sees more of it than a chunked read does, because it looks
	// at a sample of files, so it gets the same slack as the file's own
	// growth rather than the chunk's.
	if inferred.peak > int64(inferred.size)/2 {
		t.Fatalf("inferring a schema from a file of %d bytes held %d bytes of heap at its peak, so inference reads past the memory bound",
			inferred.size, inferred.peak)
	}
}

// chunkedReadCost is what one measured run cost.
type chunkedReadCost struct {
	size    int
	records int
	rows    int
	epochs  int
	pieces  int
	peak    int64 // the largest heap seen during the run, above the idle heap
	total   int64 // every byte allocated during the run, peak or not
}

// measureChunkedRead writes a JSON Lines file of records records, reads it
// in chunks, and reports what it cost. A nil schema leaves the source to
// infer one.
func measureChunkedRead(t *testing.T, records int, schema *row.Schema) chunkedReadCost {
	t.Helper()
	dir := t.TempDir()
	bucket, err := storage.Open(t.Context(), dir)
	if err != nil {
		t.Fatal(err)
	}
	cost := chunkedReadCost{records: records}
	// The content is written and then dropped: holding it would put the
	// whole file on the heap the measurement is taken from.
	cost.size = writeLines(t, bucket, "big.jsonl", records)
	if int64(cost.size) <= memoryBoundForPeak*8 {
		t.Fatalf("the test file is %d bytes, which is not many times the bound of %d", cost.size, memoryBoundForPeak)
	}
	var unused atomic.Int64
	source := readPlan{format: files.JSON, bound: memoryBoundForPeak, schema: schema}.open(dir, &unused)
	ctx := t.Context()
	cost.peak, cost.total = peakHeapDuring(func() {
		var from []byte
		for range maxFuzzEpochs {
			upto, err := source.Latest(ctx, from)
			if err != nil {
				t.Errorf("reading the large file failed: %v", err)
				return
			}
			if bytes.Equal(upto, from) {
				return
			}
			err = source.ReadChunked(ctx, from, upto, func(piece dataflow.RowBatch) error {
				cost.rows += len(piece.Rows)
				cost.pieces++
				return nil
			})
			if err != nil {
				t.Errorf("reading the large file failed: %v", err)
				return
			}
			cost.epochs++
			from = upto
		}
		t.Error("the large file never ran out of epochs")
	})
	if cost.epochs != 1 {
		t.Fatalf("a file of %d bytes took %d epochs, want 1: a file is one epoch whatever its size",
			cost.size, cost.epochs)
	}
	if cost.pieces < 8 {
		t.Fatalf("a file of %d bytes read under a bound of %d came in %d pieces, so it was not read in pieces",
			cost.size, memoryBoundForPeak, cost.pieces)
	}
	return cost
}

// writeLines writes a JSON Lines file and returns how many bytes it wrote.
// The content is not returned, so that it is garbage by the time the
// measurement starts.
func writeLines(t *testing.T, bucket storage.Bucket, key string, records int) int {
	t.Helper()
	content := jsonLinesOf(records)
	put(t, bucket, key, content)
	return len(content)
}

// peakHeapDuring runs work and reports the largest heap the process held
// while it ran, above the heap it held when the work started, and how many
// bytes the work allocated in all.
//
// The heap is sampled from another goroutine, because the peak of a run
// that holds one chunk at a time is in the middle of the run and never at
// either end of it, where a single reading would catch it. A sample costs a
// stop of the world, so they are taken a millisecond apart: that is often
// enough to catch a chunk that is live for the length of an epoch, and
// seldom enough not to slow the run down much.
//
// The collector runs far more often than usual while the work does. The
// heap size counts garbage that is not collected yet, and on a busy machine
// at the usual setting that can be several times what is really held.
func peakHeapDuring(work func()) (peak, total int64) {
	defer debug.SetGCPercent(debug.SetGCPercent(10))
	runtime.GC()
	var stats runtime.MemStats
	runtime.ReadMemStats(&stats)
	idle, before := stats.HeapAlloc, stats.TotalAlloc

	highest := idle
	stop, done := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		var sample runtime.MemStats
		for {
			select {
			case <-stop:
				return
			case <-time.After(time.Millisecond):
			}
			runtime.ReadMemStats(&sample)
			highest = max(highest, sample.HeapAlloc)
		}
	}()
	work()
	close(stop)
	<-done

	runtime.ReadMemStats(&stats)
	return int64(highest - idle), int64(stats.TotalAlloc - before)
}
