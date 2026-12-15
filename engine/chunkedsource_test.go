package engine

import (
	"encoding/json"
	"fmt"
	"runtime"
	"strings"
	"testing"

	dyn "github.com/uhstray-io/stream"
	"github.com/uhstray-io/stream/source/files"
)

// A whole pipeline over a file source that reads a large file in chunks,
// one chunk an epoch (see source/files/chunk.go). The source's own tests
// prove that the chunks hold the file's records; these tests prove that the
// engine keeps every promise it makes over such a source: the same table as
// one read of the whole file, every record committed exactly once, an
// atomic commit per epoch under a crash (chunkedsource_acid_test.go), an
// offset written before chunked reads existed still loading, and an output
// that does not depend on the number of cores.

// chunkedBound is the memory bound the chunked runs use. It is a few
// kilobytes, so an ordinary test file is many times the bound and is really
// read in chunks.
const chunkedBound = 4 << 10

// wholeBound is a bound no test file comes near, so the source reads every
// file whole in one epoch: the fast path, and the only path there was
// before chunked reads.
const wholeBound = 1 << 30

// chunkedTables are the tables of the chunked pipeline, in dependency
// order: a streaming table of the raw records, a projection of it, and an
// aggregate over that.
var chunkedTables = []string{"bronze", "silver", "gold"}

const chunkedPipelineName = "chunked"

// chunkedPipeline reads the landing folder under a memory bound of its own
// and builds three tables from it. A bound of chunkedBound makes every
// large file a chunked read; a bound of wholeBound makes the same pipeline
// take the fast path, so the two can be compared.
func chunkedPipeline(lake *lake, bound int64) *dyn.Pipeline {
	pipeline := dyn.NewPipeline(chunkedPipelineName, dyn.Storage(lake.storage))
	source := files.Rows("raw", lake.landing, files.JSON, files.MemoryBound(bound))
	pipeline.StreamingTable("bronze", pipeline.FromSource(source))
	pipeline.StreamingTable("silver", pipeline.ReadTable("bronze").Select("id", "user", "amount"))
	pipeline.MaterializedView("gold", pipeline.ReadTable("silver").GroupBy("user").Agg(dyn.Sum("amount").As("total")))
	return pipeline
}

// runChunked runs one Triggered pass of the pipeline with a fresh engine,
// as a new process would, and fails the test if it does not finish.
func runChunked(t *testing.T, lake *lake, bound int64) {
	t.Helper()
	engine := New(testOpts(lake.ckpt)...)
	if err := engine.Add(chunkedPipeline(lake, bound), Triggered()); err != nil {
		t.Fatal(err)
	}
	if err := engine.Run(t.Context()); err != nil {
		t.Fatalf("run under a bound of %d bytes: %v", bound, err)
	}
}

// chunkedLines returns count JSON Lines records, numbered from first. Each
// record is about a hundred bytes, so a few hundred of them are many times
// a bound of a few kilobytes.
func chunkedLines(first, count int) []string {
	lines := make([]string, 0, count)
	for id := first; id < first+count; id++ {
		lines = append(lines, fmt.Sprintf(`{"id":%d,"user":"u%d","amount":%d,"note":"%s"}`,
			id, id%5, id%17, strings.Repeat("x", 40)))
	}
	return lines
}

// fileSize is how large the landing file of those lines is, as lake.drop
// writes it: the lines with a newline after each.
func fileSize(lines []string) int64 {
	total := 0
	for _, line := range lines {
		total += len(line) + 1
	}
	return int64(total)
}

// commitEvents returns the epoch_committed events of a pipeline, which are what
// a reader of the event log sees: one per epoch that committed, with the
// offset range and the bytes each source read.
func commitEvents(t *testing.T, lake *lake, pipeline string) []Event {
	t.Helper()
	events, err := ReadEvents(t.Context(), lake.ckpt, pipeline)
	if err != nil {
		t.Fatalf("read the events of %s: %v", pipeline, err)
	}
	var committed []Event
	for _, event := range events {
		if event.Type == EventEpochCommitted {
			committed = append(committed, event)
		}
	}
	return committed
}

// sourceBytes is how many bytes the source named read across those epochs,
// as the events report it.
func sourceBytes(events []Event, source string) int64 {
	total := int64(0)
	for _, event := range events {
		for _, read := range event.Sources {
			if read.Name == source {
				total += read.Bytes
			}
		}
	}
	return total
}

// offsetState is as much of a files source's offset as these tests read:
// how far into a file it has got. A chunked read records it; a file read
// whole leaves it out, which is what every offset written before chunked
// reads existed looks like.
type offsetState struct {
	Partial *struct {
		Done int64 `json:"done"`
	} `json:"partial"`
}

// partialDone is how many bytes of a file the offset says have been read,
// and whether the offset is partway through one at all.
func partialDone(t *testing.T, offset []byte) (int64, bool) {
	t.Helper()
	var state offsetState
	if err := json.Unmarshal(offset, &state); err != nil {
		t.Fatalf("read the offset %s: %v", offset, err)
	}
	if state.Partial == nil {
		return 0, false
	}
	return state.Partial.Done, true
}

// TestChunkedPipelineCommitsTheSameTableAsOneRead is the promise the whole
// fallback rests on: a pipeline whose source reads a file in chunks commits
// the table a pipeline that reads the same file whole commits, row for row
// and weight for weight. The two runs must take a different number of
// epochs, or the test would pass without the chunked path ever running.
func TestChunkedPipelineCommitsTheSameTableAsOneRead(t *testing.T) {
	lines := chunkedLines(0, 1200)
	if size := fileSize(lines); size < 20*chunkedBound {
		t.Fatalf("the test file is %d bytes, too close to the bound of %d", size, chunkedBound)
	}

	whole := newLake(t)
	whole.drop(lines...)
	runChunked(t, whole, wholeBound)
	wholeEpochs := len(commitEvents(t, whole, chunkedPipelineName))
	if wholeEpochs != 1 {
		t.Fatalf("the fast path took %d epochs, want 1", wholeEpochs)
	}

	chunked := newLake(t)
	chunked.drop(lines...)
	runChunked(t, chunked, chunkedBound)
	chunkedEpochs := len(commitEvents(t, chunked, chunkedPipelineName))
	if chunkedEpochs < 10 {
		t.Fatalf("the chunked path took %d epochs, want one per chunk of a file %d times the bound",
			chunkedEpochs, fileSize(lines)/chunkedBound)
	}

	got, want := snap(t, chunked, chunkedTables), snap(t, whole, chunkedTables)
	if rows := len(want["bronze"]); rows != len(lines) {
		t.Fatalf("the whole read committed %d rows of the file's %d, so there is little to compare",
			rows, len(lines))
	}
	if !sameTables(got, want) {
		t.Fatalf("the chunked run committed other tables than the whole read:%s\nwant:%s",
			showTables(got), showTables(want))
	}
}

// TestChunkedPipelineReadsEachRecordOnce is exactly-once across chunks: a
// second run from the checkpoints of a finished chunked ingestion, with
// nothing new in the landing folder, commits nothing and reads nothing. A
// source that forgot where a chunked read ended would read the file again
// and double every row.
func TestChunkedPipelineReadsEachRecordOnce(t *testing.T) {
	lake := newLake(t)
	lines := chunkedLines(0, 400)
	lake.drop(lines...)
	runChunked(t, lake, chunkedBound)

	first := commitEvents(t, lake, chunkedPipelineName)
	if len(first) < 3 {
		t.Fatalf("the ingestion took %d epochs, want several chunks", len(first))
	}
	if read := sourceBytes(first, "raw"); read != fileSize(lines) {
		t.Fatalf("the chunks read %d bytes in all, want the file's %d", read, fileSize(lines))
	}
	after := snap(t, lake, chunkedTables)

	runChunked(t, lake, chunkedBound)
	again := commitEvents(t, lake, chunkedPipelineName)[len(first):]
	if len(again) != 0 {
		t.Fatalf("the second run committed %d more epochs, want none: %v", len(again), again)
	}
	if read := sourceBytes(again, "raw"); read != 0 {
		t.Fatalf("the second run read %d more bytes of the file, want none", read)
	}
	if got := snap(t, lake, chunkedTables); !sameTables(got, after) {
		t.Fatalf("the second run changed the tables:%s\nwant:%s", showTables(got), showTables(after))
	}
}

// TestOffsetWithoutPartialReadStillLoads: the memory bound is a property of
// the node, not of the source, so it changes between runs — GOMEMLIMIT
// moves, or a scheduler gives the node less. A run that reads a file whole
// writes an offset with no partial read in it, because there is none to
// record, and the next run under a bound small enough to chunk must carry
// on from that offset instead of making the engine rebuild the pipeline
// from the start of its sources.
//
// This is not a promise about an older layout, which nothing makes before
// 1.0 (ADR-0023). It is one layout with a field that is absent whenever no
// file is half read, which is most of the time.
func TestOffsetWithoutPartialReadStillLoads(t *testing.T) {
	lake := newLake(t)
	first := chunkedLines(0, 400)
	lake.drop(first...)
	runChunked(t, lake, wholeBound)

	checkpoint, err := ReadCheckpoint(t.Context(), lake.ckpt, chunkedPipelineName)
	if err != nil {
		t.Fatal(err)
	}
	offset := checkpoint.Ends["raw"]
	if _, partial := partialDone(t, offset); partial {
		t.Fatalf("a file read whole left a partial read in the offset: %s", offset)
	}
	if strings.Contains(string(offset), "partial") {
		t.Fatalf("the offset of a file read whole names a partial read: %s", offset)
	}
	firstRun := commitEvents(t, lake, chunkedPipelineName)
	if len(firstRun) != 1 {
		t.Fatalf("the first run took %d epochs, want the one of a file read whole", len(firstRun))
	}

	second := chunkedLines(400, 400)
	lake.drop(second...)
	runChunked(t, lake, chunkedBound)
	if chunked := commitEvents(t, lake, chunkedPipelineName)[len(firstRun):]; len(chunked) < 3 {
		t.Fatalf("the run after the old offset took %d epochs, want one per chunk", len(chunked))
	}

	events, err := ReadEvents(t.Context(), lake.ckpt, chunkedPipelineName)
	if err != nil {
		t.Fatal(err)
	}
	for _, event := range events {
		if event.Type == EventFullRefresh {
			t.Fatalf("the old offset made the pipeline refresh in full: %v", event)
		}
		if event.Type == EventTableDecision && event.Decision != DecisionUnchanged && event.Decision != DecisionNew {
			t.Fatalf("table %s was %s after an offset with no partial read, want unchanged",
				event.Table, event.Decision)
		}
	}
	// The second run read the second file and nothing else: the first file
	// is in the old offset, and a source that did not understand it would
	// read it again.
	if read := sourceBytes(commitEvents(t, lake, chunkedPipelineName), "raw"); read != fileSize(first)+fileSize(second) {
		t.Fatalf("the two runs read %d bytes, want the two files' %d", read, fileSize(first)+fileSize(second))
	}

	clean := newLake(t)
	clean.drop(first...)
	clean.drop(second...)
	runChunked(t, clean, chunkedBound)
	got, want := snap(t, lake, chunkedTables), snap(t, clean, chunkedTables)
	if !sameTables(got, want) {
		t.Fatalf("carrying on from the old offset does not equal a clean run:%s\nwant:%s",
			showTables(got), showTables(want))
	}
}

// TestChunkedOutputIsTheSameAtAnyGOMAXPROCS holds the chunked path to the
// rule every part of this engine follows: the output must not depend on the
// number of cores (AGENTS rule 10). The same input under the same bound
// must commit the same table, and take the same chunks, at one core and at
// eight. (Not parallel: it sets GOMAXPROCS.)
func TestChunkedOutputIsTheSameAtAnyGOMAXPROCS(t *testing.T) {
	lines := chunkedLines(0, 600)
	var tables []map[string]map[string]int64
	var epochs []int
	procs := []int{1, 8}
	previous := runtime.GOMAXPROCS(0)
	t.Cleanup(func() { runtime.GOMAXPROCS(previous) })
	for _, cores := range procs {
		lake := newLake(t)
		lake.drop(lines...)
		runtime.GOMAXPROCS(cores)
		runChunked(t, lake, chunkedBound)
		tables = append(tables, snap(t, lake, chunkedTables))
		epochs = append(epochs, len(commitEvents(t, lake, chunkedPipelineName)))
	}
	if epochs[0] < 3 {
		t.Fatalf("the ingestion took %d epochs, want several chunks", epochs[0])
	}
	if epochs[0] != epochs[1] {
		t.Fatalf("GOMAXPROCS=%d took %d epochs and GOMAXPROCS=%d took %d",
			procs[0], epochs[0], procs[1], epochs[1])
	}
	if !sameTables(tables[1], tables[0]) {
		t.Fatalf("GOMAXPROCS=%d committed other tables than GOMAXPROCS=%d:%s\nwant:%s",
			procs[1], procs[0], showTables(tables[1]), showTables(tables[0]))
	}
}
