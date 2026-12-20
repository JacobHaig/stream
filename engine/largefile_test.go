package engine

import (
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"regexp"
	"runtime"
	"runtime/metrics"
	"slices"
	"strings"
	"testing"

	dyn "github.com/uhstray-io/stream"
	"github.com/uhstray-io/stream/plan"
	"github.com/uhstray-io/stream/source/files"
	"github.com/uhstray-io/stream/storage"
	"github.com/uhstray-io/stream/table"
)

// One source file is one epoch, however large (ADR-0025). A file of more
// than the memory bound goes through the graph in pieces (split.go), and
// these tests hold that path to the one that reads the file whole: the same
// tables, value kinds and quarantined rows included, in one commit. The
// rules that judge the epoch, its sinks and typed sources are in
// split_test.go, and the crash matrix of the same epoch is in
// largefile_acid_test.go.

// wholeBound is a bound no test file comes near, so the file is read whole:
// the fast path, which every comparison here is made with.
const wholeBound = 1 << 30

// copyObjects copies every object of one table to another location.
func copyObjects(t *testing.T, from, into string) {
	t.Helper()
	source, err := storage.Open(t.Context(), from)
	if err != nil {
		t.Fatal(err)
	}
	target, err := storage.Open(t.Context(), into)
	if err != nil {
		t.Fatal(err)
	}
	for info, err := range source.List(t.Context(), "") {
		if err != nil {
			t.Fatal(err)
		}
		reader, err := source.Open(t.Context(), info.Key)
		if err != nil {
			t.Fatal(err)
		}
		content, err := io.ReadAll(reader)
		reader.Close()
		if err != nil {
			t.Fatal(err)
		}
		if err := target.Put(t.Context(), info.Key, strings.NewReader(string(content))); err != nil {
			t.Fatal(err)
		}
	}
}

// countObjects is how many objects a table has under a prefix.
func countObjects(t *testing.T, location, prefix string) int {
	t.Helper()
	bucket, err := storage.Open(t.Context(), location)
	if err != nil {
		t.Fatal(err)
	}
	count := 0
	for _, err := range bucket.List(t.Context(), prefix) {
		if err != nil {
			t.Fatal(err)
		}
		count++
	}
	return count
}

// commitEvents returns the epoch_committed events of a pipeline.
func commitEvents(t *testing.T, lake *lake, pipeline string) []Event {
	t.Helper()
	events, err := ReadEvents(t.Context(), lake.ckpt, pipeline)
	if err != nil {
		t.Fatalf("read the events of %s: %v", pipeline, err)
	}
	return slices.DeleteFunc(events, func(event Event) bool { return event.Type != EventEpochCommitted })
}

// largeLake returns a lake with one file in its landing folder.
func largeLake(t *testing.T, lines []string) *lake {
	testLake := newLake(t)
	testLake.drop(lines...)
	return testLake
}

// TestLargeFileCommitsWhatOneReadCommits: every table, its schema, the rows
// it quarantined and what the events say of them are those of a run that
// reads the file whole, and each table has one commit. An amount turns from
// an Int into a Float partway through the file, and the rows are compared
// with their kinds.
func TestLargeFileCommitsWhatOneReadCommits(t *testing.T) {
	lines := largeRecords(0, 300)
	whole, pieces := largeLake(t, lines), largeLake(t, lines)
	var wholeRounds, rounds roundCounter
	whole.mustRun(largePipeline(whole, wholeBound), wholeRounds.count())
	pieces.mustRun(largePipeline(pieces, largeBound), rounds.count())
	if wholeRounds.most.Load() != 0 || rounds.most.Load() < 20 {
		t.Fatalf("the two runs took %d and %d rounds, want none and many", wholeRounds.most.Load(), rounds.most.Load())
	}

	got, want := snap(t, pieces, largeTables), snap(t, whole, largeTables)
	if len(want["bronze"])+len(want["bronze_quarantine"]) != len(lines) || len(want["bronze_quarantine"]) == 0 || len(want["joined"]) == 0 {
		t.Fatalf("the whole read left too little to compare:%s", showTables(want))
	}
	if !sameTables(got, want) {
		t.Fatalf("read in pieces:%s\nwant:%s", showTables(got), showTables(want))
	}
	for _, name := range largeTables {
		_, gotSchema := readRows(t, plan.TableLocation(pieces.storage, name))
		_, wantSchema := readRows(t, plan.TableLocation(whole.storage, name))
		if !gotSchema.Equal(wantSchema) {
			t.Errorf("%s has schema %v, want %v", name, gotSchema, wantSchema)
		}
		commits, err := table.Log(t.Context(), plan.TableLocation(pieces.storage, name))
		if err != nil || len(commits) != 1 {
			t.Errorf("%s has %d commits (%v), want one for the file", name, len(commits), err)
		}
	}

	gotEvents, wantEvents := commitEvents(t, pieces, "large"), commitEvents(t, whole, "large")
	if len(gotEvents) != 1 || len(wantEvents) != 1 {
		t.Fatalf("%d and %d epochs, want one each", len(gotEvents), len(wantEvents))
	}
	gotRead, wantRead := gotEvents[0].Sources[0], wantEvents[0].Sources[0]
	if gotRead.Rows != int64(len(lines)) || gotRead.Rows != wantRead.Rows || gotRead.Bytes != wantRead.Bytes {
		t.Errorf("the source read %d rows and %d bytes, want %d and %d", gotRead.Rows, gotRead.Bytes, wantRead.Rows, wantRead.Bytes)
	}
	for index, wantTable := range wantEvents[0].Tables {
		gotTable := gotEvents[0].Tables[index]
		if !gotTable.Committed || gotTable.BytesWritten == 0 || gotTable.FilesAdded == 0 {
			t.Errorf("the event of %s does not say what its commit wrote: %+v", wantTable.Name, gotTable)
		}
		// What a run stored in how many files, and how long it took, is
		// its own; the rest is the epoch's.
		for _, event := range []*TableEvent{&gotTable, &wantTable} {
			event.DurationMS, event.BytesWritten, event.BytesData, event.BytesLog, event.FilesAdded = 0, 0, 0, 0, 0
		}
		if gotText, wantText := fmt.Sprintf("%+v", gotTable), fmt.Sprintf("%+v", wantTable); gotText != wantText {
			t.Errorf("the event of %s is %s,\nwant %s", wantTable.Name, gotText, wantText)
		}
	}
}

// TestLargeFileIsReadOnce: a second run with nothing new commits nothing,
// and a file that arrives later carries on from both the offset and the
// operator state the large epoch left, whatever the bound is by then: the
// bound is the node's, and a run may have another than the one before it.
func TestLargeFileIsReadOnce(t *testing.T) {
	testLake := largeLake(t, largeRecords(0, 100))
	testLake.mustRun(largePipeline(testLake, largeBound))
	testLake.mustRun(largePipeline(testLake, largeBound))
	if events := commitEvents(t, testLake, "large"); len(events) != 1 {
		t.Fatalf("%d epochs after a run with nothing new, want 1", len(events))
	}
	for index, bound := range []int64{wholeBound, largeBound} {
		testLake.drop(largeRecords(100*(index+1), 100)...)
		testLake.mustRun(largePipeline(testLake, bound))
	}
	clean := newLake(t)
	for index := range 3 {
		clean.drop(largeRecords(100*index, 100)...)
	}
	clean.mustRun(largePipeline(clean, wholeBound))
	if got, want := snap(t, testLake, largeTables), snap(t, clean, largeTables); !sameTables(got, want) {
		t.Fatalf("three files in three epochs:%s\nwant:%s", showTables(got), showTables(want))
	}
}

// TestLargeFileOutputIsTheSameAtAnyGOMAXPROCS: not only the rows but the
// order they are stored in. (Not parallel: it sets GOMAXPROCS.)
func TestLargeFileOutputIsTheSameAtAnyGOMAXPROCS(t *testing.T) {
	previous := runtime.GOMAXPROCS(0)
	t.Cleanup(func() { runtime.GOMAXPROCS(previous) })
	var outputs [2]map[string]string
	for index, cores := range []int{1, 8} {
		testLake := largeLake(t, largeRecords(0, 300))
		runtime.GOMAXPROCS(cores)
		testLake.mustRun(largePipeline(testLake, largeBound))
		outputs[index] = map[string]string{}
		for _, name := range largeTables {
			outputs[index][name] = storedRows(t, plan.TableLocation(testLake.storage, name))
		}
	}
	for _, name := range largeTables {
		if outputs[0][name] == "" || outputs[0][name] != outputs[1][name] {
			t.Errorf("%s at one core:\n%s\nat eight:\n%s", name, outputs[0][name], outputs[1][name])
		}
	}
}

// storedRows shows a table's rows in the order they are stored.
func storedRows(t *testing.T, location string) string {
	t.Helper()
	snapshot, err := table.Read(t.Context(), location)
	if err != nil {
		t.Fatal(err)
	}
	var text strings.Builder
	for _, change := range snapshot.Rows {
		fmt.Fprintf(&text, "%s x%d\n", render(snapshot.Schema, change.Row), change.Weight)
	}
	return text.String()
}

// TestLargeFileFailsWhole: an epoch that fails partway leaves every table,
// the offset and the storage as they were, and the retry starts the file
// again with the state of the last commit.
func TestLargeFileFailsWhole(t *testing.T) {
	first, second := largeRecords(0, 10), largeRecords(10, 60)
	clean := largeLake(t, first)
	clean.mustRun(largePipeline(clean, largeBound))
	clean.drop(second...)
	clean.mustRun(largePipeline(clean, largeBound))
	want := snap(t, clean, largeTables)

	for _, point := range []hookPoint{hookAfterPiece, hookAfterExec, hookAfterTables, hookAfterState} {
		for _, retries := range []int{0, 2} {
			t.Run(fmt.Sprintf("%s_%d_retries", point, retries), func(t *testing.T) {
				testLake := largeLake(t, first)
				testLake.mustRun(largePipeline(testLake, largeBound))
				before := snap(t, testLake, largeTables)
				testLake.drop(second...)
				// Each attempt but the last fails: on its fourth round, or
				// when it reaches a point that comes once.
				reached, failures, wanted := 0, 0, max(retries, 1)
				_, err := testLake.run(largePipeline(testLake, largeBound), Retries(retries), withHook(func(_ string, passed hookPoint, _ uint64) error {
					if passed != point || failures == wanted {
						return nil
					}
					if reached++; point == hookAfterPiece && reached < 4 {
						return nil
					}
					reached = 0
					failures++
					return errCrash
				}))
				if failures != wanted {
					t.Fatalf("the hook failed %d attempts, want %d: %v", failures, wanted, err)
				}
				if retries > 0 && err != nil {
					t.Fatal(err)
				}
				if retries == 0 {
					if !errors.Is(err, errCrash) {
						t.Fatalf("the run ended with %v", err)
					}
					if point == hookAfterPiece || point == hookAfterExec {
						if got := snap(t, testLake, largeTables); !sameTables(got, before) {
							t.Fatalf("the failed epoch changed a table:%s\nwant:%s", showTables(got), showTables(before))
						}
						checkNothingStaged(t, testLake)
					}
					testLake.mustRun(largePipeline(testLake, largeBound))
				}
				if got := snap(t, testLake, largeTables); !sameTables(got, want) {
					t.Fatalf("after the retry:%s\nwant:%s", showTables(got), showTables(want))
				}
				checkNothingStaged(t, testLake)
			})
		}
	}
}

// checkNothingStaged fails if a table has a data file its log does not
// name, or a staging marker.
func checkNothingStaged(t *testing.T, testLake *lake) {
	t.Helper()
	for _, name := range largeTables {
		location := plan.TableLocation(testLake.storage, name)
		commits, err := table.Log(t.Context(), location)
		if err != nil {
			t.Fatal(err)
		}
		named := 0
		for _, commit := range commits {
			named += len(commit.Adds)
		}
		stored, markers := countObjects(t, location, "data/"), countObjects(t, location, "_staging/")
		if stored != named || markers != 0 {
			t.Errorf("%s has %d data files of which its log names %d, and %d staging markers", name, stored, named, markers)
		}
	}
}

// TestVacuumDuringALargeEpoch: a vacuum with no retention to speak of, run
// after every piece, deletes nothing the epoch is about to commit.
func TestVacuumDuringALargeEpoch(t *testing.T) {
	testLake := largeLake(t, largeRecords(0, 10))
	testLake.mustRun(largePipeline(testLake, largeBound))
	testLake.drop(largeRecords(10, 60)...)
	vacuums := 0
	testLake.mustRun(largePipeline(testLake, largeBound), withHook(func(_ string, point hookPoint, _ uint64) error {
		if point != hookAfterPiece && point != hookAfterExec {
			return nil
		}
		for _, name := range largeTables {
			if _, err := table.Vacuum(t.Context(), plan.TableLocation(testLake.storage, name),
				table.Retention(1), table.AllowShortRetention()); err != nil {
				return err
			}
			vacuums++
		}
		return nil
	}))
	if vacuums < 6*len(largeTables) {
		t.Fatalf("only %d vacuums ran", vacuums)
	}
	clean := largeLake(t, largeRecords(0, 10))
	clean.drop(largeRecords(10, 60)...)
	clean.mustRun(largePipeline(clean, wholeBound))
	if got, want := snap(t, testLake, largeTables), snap(t, clean, largeTables); !sameTables(got, want) {
		t.Fatalf("with a vacuum after every piece:%s\nwant:%s", showTables(got), showTables(want))
	}
}

// TestLargeEpochHoldsOnlyAPiece: the memory of a pipeline does not grow
// with the file. A file sixteen times as large may take no more heap than
// the small one plus a quarter of the difference, though every row of it is
// stored twice, read back by a contract, and changes a total. Its rows
// alone would take more than the file does, so an epoch that held them
// would be several times over the limit.
//
// The test measures in a process of its own (runAlone), and only where the
// epoch waits (heapPeak). Live heap counts every goroutine of the process,
// and in a run of the whole package that includes the work earlier tests
// leave behind.
func TestLargeEpochHoldsOnlyAPiece(t *testing.T) {
	if !runAlone(t) {
		return
	}
	measure := func(records int) (peak, size int64) {
		folder := t.TempDir()
		testLake := &lake{t: t, landing: folder + "/landing", storage: folder + "/lake", ckpt: folder + "/ckpt"}
		testLake.drop(largeRecords(0, records)...)
		pipeline := dyn.NewPipeline("held", dyn.Storage(testLake.storage))
		source := files.Rows("raw", testLake.landing, files.JSON, files.MemoryBound(256<<10))
		pipeline.StreamingTable("bronze", pipeline.FromSource(source),
			dyn.Contract(dyn.Column("id", dyn.Int).NotNull(), dyn.Column("user", dyn.String), dyn.Column("person", dyn.Int),
				dyn.Column("amount", dyn.Float), dyn.Column("note", dyn.String)))
		pipeline.StreamingTable("silver", pipeline.ReadTable("bronze").Select("id", "user", "amount"))
		pipeline.MaterializedView("gold", pipeline.ReadTable("silver").GroupBy("user").Agg(dyn.Sum("amount").As("total")))
		peak = heapPeak(func(sample func()) {
			testLake.mustRun(pipeline, withHook(func(string, hookPoint, uint64) error {
				sample()
				return nil
			}))
		})
		return peak, commitEvents(t, testLake, "held")[0].Sources[0].Bytes
	}
	smallPeak, smallSize := measure(20_000)
	largePeak, largeSize := measure(320_000)
	t.Logf("a file of %d bytes peaked at %d bytes of heap, one of %d at %d", smallSize, smallPeak, largeSize, largePeak)
	if grew := largeSize - smallSize; largePeak > smallPeak+grew/4 {
		t.Fatalf("the file grew by %d bytes and the peak heap by %d, so the epoch holds the file", grew, largePeak-smallPeak)
	}
}

// aloneEnv names the test that runAlone runs in a child process.
const aloneEnv = "STREAM_TEST_ALONE"

// runAlone runs the calling test again in a child process of its own, from
// the same test binary, and reports whether this is that child. It is for
// a test that measures the whole process, as a heap measurement does. The
// parent shows the child's output, and fails if the child fails or does not
// run the test. Only a top-level test can use it.
func runAlone(t *testing.T) bool {
	t.Helper()
	if os.Getenv(aloneEnv) == t.Name() {
		return true
	}
	child := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^"+regexp.QuoteMeta(t.Name())+"$",
		"-test.count=1", "-test.v", "-test.timeout=10m")
	child.Env = append(os.Environ(), aloneEnv+"="+t.Name())
	output, err := child.CombinedOutput()
	t.Logf("in a process of its own:\n%s", output)
	if err != nil {
		t.Fatalf("the test failed in its own process: %v", err)
	}
	if !strings.Contains(string(output), "--- PASS: "+t.Name()+" ") {
		t.Fatal("the test did not run in its own process")
	}
	return false
}

// heapPeak is the most heap held at any of the engine's hook points while
// work ran, above what was held before. Work passes sample to the engine
// as a hook. At a hook point the epoch waits, with its piece, its staged
// output and its state still held, and nothing else of the pipeline runs.
// There sample collects and reads what the collection found live.
//
// It samples only there, on purpose. A collection that runs beside the
// work counts what the work allocates while the collection marks as live,
// even when it is garbage at once. On a busy machine the marking takes
// longer, so more is counted: a sampler on a timer measured up to 10 MB
// for a 2 MB epoch when several suites ran at once. Heap in use would not
// do either: that counts all garbage.
func heapPeak(work func(sample func())) int64 {
	held := func() uint64 {
		runtime.GC()
		measured := []metrics.Sample{{Name: "/gc/heap/live:bytes"}}
		metrics.Read(measured)
		return measured[0].Value.Uint64()
	}
	idle := held()
	highest := idle
	work(func() { highest = max(highest, held()) })
	return int64(highest - idle)
}
