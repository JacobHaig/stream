package engine

import (
	"bytes"
	"fmt"
	"maps"
	"strings"
	"testing"

	"github.com/uhstray-io/stream/internal/crashfs"
)

// A crash in the middle of a chunked ingestion. The crash matrix of
// acid_test.go records one epoch and replays every store a crash could have
// left; this file does the same for an epoch that reads a middle chunk of a
// large file, which that matrix cannot cover: a Triggered run reads a
// chunked file epoch by epoch until it is done, so its recorded run is many
// epochs and its tables pass through a state per chunk. So the recording
// here keeps the boundary after every epoch, and the crash points are those
// of one chosen epoch, under the same three models the matrix uses (a
// process kill, a power loss, and a power loss that cuts a write in half).
//
// What a crash must leave is the promise of an epoch: the tables hold the
// chunks of whole epochs and never part of one, a committed epoch is never
// behind what the tables hold, the offset that survives is one the pipeline
// committed and names a record boundary, and the run after the crash picks
// up at that boundary and ends with the table of a clean run.

// chunkedCrashDay is the small first file: it is read whole, in one epoch,
// so that the big file's chunks start from a pipeline that already has a
// committed epoch, tables and offsets.
var chunkedCrashDay = chunkedLines(0, 4)

// chunkedCrashFile is the large file, a few times the bound, so that it is
// read in a handful of chunks and one of them is a middle chunk.
var chunkedCrashFile = chunkedLines(100, 160)

// epochBoundary is what one committed epoch of the recording left behind.
type epochBoundary struct {
	epoch uint64
	// mark is the length of the write journal just after the epoch
	// committed, which is where an image of the store holds this epoch and
	// nothing of the next.
	mark int
	// end is the source's offset after the epoch, as the pipeline
	// committed it.
	end []byte
	// tables is what the tables held at this boundary.
	tables map[string]map[string]int64
}

// runChunkedWith runs one Triggered pass of the chunked pipeline with a
// fresh engine and the given engine options.
func runChunkedWith(t *testing.T, lake *lake, bound int64, opts ...Option) error {
	t.Helper()
	engine := New(testOpts(lake.ckpt, opts...)...)
	if err := engine.Add(chunkedPipeline(lake, bound), Triggered()); err != nil {
		t.Fatal(err)
	}
	return engine.Run(t.Context())
}

// TestChunkedIngestionCrashMatrix is the crash matrix of an epoch that
// reads a middle chunk.
func TestChunkedIngestionCrashMatrix(t *testing.T) {
	// Not in parallel with the rest: TestEpochSyncBudget measures writes
	// and syncs on counters the whole process shares, so a test that runs
	// beside it and writes anything spends its budget for it.
	content := strings.Join(chunkedCrashFile, "\n") + "\n"
	if int64(len(content)) < 3*chunkedBound {
		t.Fatalf("the big file is %d bytes, too few chunks of %d to have a middle one",
			len(content), chunkedBound)
	}

	// The recording: the small file in one epoch, then the big file chunk
	// by chunk, with the journal marked after every epoch that commits.
	store := crashfs.New()
	lake := crashLake(t, store, 0)
	lake.drop(chunkedCrashDay...)
	if err := runChunkedWith(t, lake, chunkedBound); err != nil {
		t.Fatalf("the run of the first file failed: %v", err)
	}
	lake.drop(chunkedCrashFile...)
	landed := lake.files

	var boundaries []epochBoundary
	mark := func(event Event) {
		if event.Type != EventEpochCommitted {
			return
		}
		read, _ := epochRead(event, "raw")
		boundaries = append(boundaries, epochBoundary{epoch: event.Epoch, mark: store.Len(), end: read.To})
	}
	start := store.Mark()
	if err := runChunkedWith(t, lake, chunkedBound, OnEvent(mark)); err != nil {
		t.Fatalf("the recorded run failed: %v", err)
	}
	if len(boundaries) < 3 {
		t.Fatalf("the big file was read in %d epochs, want several chunks", len(boundaries))
	}
	final := snap(t, lake, chunkedTables)

	// What the tables held at each boundary, and the proof that each
	// boundary is a whole number of records: the offset stops at a record
	// boundary, and the rows committed by then are exactly the records
	// before it.
	for i := range boundaries {
		boundary := &boundaries[i]
		boundary.tables = snap(t, crashLake(t, store.Image(boundary.mark, crashfs.Kill, false), landed), chunkedTables)
		done, partial := partialDone(t, boundary.end)
		if partial {
			if done <= 0 || done >= int64(len(content)) {
				t.Fatalf("epoch %d stopped %d bytes into a file of %d", boundary.epoch, done, len(content))
			}
			if content[done-1] != '\n' {
				t.Fatalf("epoch %d stopped %d bytes in, which is inside a record", boundary.epoch, done)
			}
		} else {
			done = int64(len(content))
		}
		records := strings.Count(content[:done], "\n")
		if rows := len(boundary.tables["bronze"]) - len(chunkedCrashDay); rows != records {
			t.Fatalf("epoch %d committed %d rows of the big file, but its offset is past %d records",
				boundary.epoch, rows, records)
		}
	}
	if !sameTables(boundaries[len(boundaries)-1].tables, final) {
		t.Fatalf("the last boundary is not the end of the run:%s\nwant:%s",
			showTables(boundaries[len(boundaries)-1].tables), showTables(final))
	}

	// The epoch under the matrix: one that reads a middle chunk, neither
	// the first of the file nor the last.
	middle := len(boundaries) / 2
	from, upto := boundaries[middle-1].mark, boundaries[middle].mark
	t.Logf("epochs %d..%d of the big file wrote %d objects in all; epoch %d (a middle chunk) wrote %d:\n%s",
		boundaries[0].epoch, boundaries[len(boundaries)-1].epoch, store.Len()-start,
		boundaries[middle].epoch, upto-from, store.Trace(from, upto))

	survived := map[uint64]int{}
	for at := from; at <= upto; at++ {
		for _, model := range []struct {
			crash crashfs.Model
			torn  bool
		}{{crashfs.Kill, false}, {crashfs.PowerLoss, false}, {crashfs.PowerLoss, true}} {
			name := fmt.Sprintf("at_%d_%s", at-from, model.crash)
			if model.torn {
				name += "_torn"
			}
			t.Run(name, func(t *testing.T) {
				image := store.Image(at, model.crash, model.torn)
				survived[checkChunkedCrash(t, crashLake(t, image, landed), boundaries, final)]++
			})
		}
	}
	// Without this the matrix could pass while every image happened to
	// hold the same epoch, which would prove nothing about cutting one.
	if len(survived) < 2 {
		t.Fatalf("every crash in the epoch left the same epoch committed (%v), so none of them cut it", survived)
	}
}

// checkChunkedCrash checks one store a crash could have left: what the next
// process finds, and that the run after it finishes the file. It returns
// the epoch the crash left committed.
func checkChunkedCrash(t *testing.T, lake *lake, boundaries []epochBoundary,
	final map[string]map[string]int64,
) uint64 {
	t.Helper()
	checkpoint, err := ReadCheckpoint(t.Context(), lake.ckpt, chunkedPipelineName)
	if err != nil {
		t.Fatalf("read the checkpoints after the crash: %v", err)
	}

	// 1. Every table holds the chunks of whole epochs: its contents are
	// what it held at one of the boundaries the recording passed through,
	// never something between two of them. Each table is checked on its
	// own, because a crash between two table commits of one epoch leaves
	// each table at its own boundary.
	got := snap(t, lake, chunkedTables)
	tablesAt := map[string]int{}
	for name, rows := range got {
		held := -1
		for index, boundary := range boundaries {
			if maps.Equal(rows, boundary.tables[name]) {
				held = index
			}
		}
		if held < 0 {
			t.Fatalf("table %s holds %d rows, which is no epoch boundary of the recording (%v), so a chunk is half committed",
				name, len(rows), boundaryRows(boundaries, name))
		}
		tablesAt[name] = held
	}

	// 2. The offset that survives is one the pipeline committed, and a
	// committed epoch is never ahead of the tables: the commit record is
	// written after the tables, so finding it means the rows are there.
	commitAt := -1
	for index, boundary := range boundaries {
		if boundary.epoch == checkpoint.Epoch && bytes.Equal(boundary.end, checkpoint.Ends["raw"]) {
			commitAt = index
		}
	}
	if commitAt < 0 {
		t.Fatalf("epoch %d survived with the offset %s, which no epoch of the recording committed",
			checkpoint.Epoch, checkpoint.Ends["raw"])
	}
	for name, held := range tablesAt {
		if held < commitAt {
			t.Fatalf("epoch %d is committed, but table %s is back at the boundary of epoch %d, with %d rows and not %d",
				checkpoint.Epoch, name, boundaries[held].epoch, len(got[name]), len(boundaries[commitAt].tables[name]))
		}
	}

	// 3. The offset that survived is partway into the file, so the run
	// after the crash has a chunk boundary to pick up from rather than the
	// start of the file.
	done, partial := partialDone(t, checkpoint.Ends["raw"])
	if !partial || done <= 0 {
		t.Fatalf("the offset of epoch %d says nothing about how far into the file it got: %s",
			checkpoint.Epoch, checkpoint.Ends["raw"])
	}

	// 4. The run after the crash reads on from exactly that boundary and
	// finishes the ingestion with the table of a clean run.
	var first *Event
	resume := func(event Event) {
		if event.Type == EventEpochCommitted && first == nil {
			committed := event
			first = &committed
		}
	}
	if err := runChunkedWith(t, lake, chunkedBound, OnEvent(resume)); err != nil {
		t.Fatalf("the run after the crash failed: %v", err)
	}
	if first == nil {
		t.Fatal("the run after the crash committed no epoch, so it never finished the file")
	}
	read, found := epochRead(*first, "raw")
	if !found {
		t.Fatalf("the first epoch after the crash read no file source: %v", first.Sources)
	}
	if !bytes.Equal(read.From, checkpoint.Ends["raw"]) {
		t.Fatalf("the run after the crash read on from %s, want the last commit's %s",
			read.From, checkpoint.Ends["raw"])
	}
	if got := snap(t, lake, chunkedTables); !sameTables(got, final) {
		t.Fatalf("after recovery the tables do not equal a clean run:%s\nwant:%s",
			showTables(got), showTables(final))
	}
	return checkpoint.Epoch
}

// boundaryRows is how many rows a table held at each boundary, for a
// failure that has to say what the table should have held.
func boundaryRows(boundaries []epochBoundary, name string) []int {
	counts := make([]int, len(boundaries))
	for index, boundary := range boundaries {
		counts[index] = len(boundary.tables[name])
	}
	return counts
}

// epochRead is what one epoch's event says a named source read.
func epochRead(event Event, name string) (SourceEvent, bool) {
	for _, read := range event.Sources {
		if read.Name == name {
			return read, true
		}
	}
	return SourceEvent{}, false
}
