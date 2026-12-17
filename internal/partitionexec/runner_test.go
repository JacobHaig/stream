package partitionexec

import (
	"bytes"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"

	"github.com/uhstray-io/stream/internal/crashfs"
	"github.com/uhstray-io/stream/internal/dataflow"
	"github.com/uhstray-io/stream/plan"
	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/storage"
	"github.com/uhstray-io/stream/table"
	"github.com/uhstray-io/stream/zset"
)

// smaller keeps the tables of a pipeline that the crash tests run: one of
// each kind of keyed operator, a chain of two, streams, and both kinds of
// AUTO CDC. A crash is tried after every write, and each try opens all of
// the tables.
func smaller(pipeline *plan.Pipeline) *plan.Pipeline {
	keep := []string{"left", "semi", "per_person", "pairs", "histogram", "events", "looked_up", "current", "history"}
	pipeline.Tables = slices.DeleteFunc(pipeline.Tables, func(made *plan.Table) bool { return !slices.Contains(keep, made.Name) })
	return pipeline
}

func openRunner(test testing.TB, store *crashfs.Store, pipeline *plan.Pipeline, layout Layout) *Runner {
	test.Helper()
	checkpoints, err := storage.Open(test.Context(), store.URL("checkpoints"))
	if err != nil {
		test.Fatal(err)
	}
	runner, err := Open(test.Context(), pipeline, checkpoints, layout)
	if err != nil {
		test.Fatal(err)
	}
	return runner
}

// drain runs epochs until there is nothing to do, and returns how many.
func drain(test testing.TB, runner *Runner) int {
	test.Helper()
	for ran := 0; ; ran++ {
		result, err := runner.RunEpoch(test.Context())
		if err != nil {
			test.Fatal(err)
		}
		if result == nil {
			return ran
		}
	}
}

// dataFiles returns the bytes of every data file of every table, by table
// and the version that added it.
func dataFiles(test testing.TB, store *crashfs.Store, pipeline *plan.Pipeline) map[string][]byte {
	test.Helper()
	objects := store.Objects()
	found := map[string][]byte{}
	for _, made := range pipeline.Tables {
		commits, err := table.Log(test.Context(), store.URL("lake/"+made.Name))
		if err != nil {
			test.Fatal(err)
		}
		if len(commits) == 0 {
			test.Fatalf("table %s has no commits", made.Name)
		}
		for _, commit := range commits {
			for index, file := range commit.Adds {
				content, ok := objects["lake/"+made.Name+"/"+file.Path]
				if !ok {
					test.Fatalf("table %s: no data file %s", made.Name, file.Path)
				}
				found[fmt.Sprintf("%s@%d (epoch %d) file %d", made.Name, commit.Version, commit.Epoch, index)] = content
			}
		}
	}
	return found
}

// unlike compares the files of two stores, and describes the first
// difference.
func unlike(got, want map[string][]byte) string {
	for _, name := range slices.Sorted(maps.Keys(want)) {
		if content, ok := got[name]; !ok {
			return fmt.Sprintf("data file %s is missing", name)
		} else if !bytes.Equal(content, want[name]) {
			return fmt.Sprintf("data file %s has other bytes", name)
		}
	}
	if len(got) != len(want) || len(want) == 0 {
		return fmt.Sprintf("%d data files, want %d", len(got), len(want))
	}
	return ""
}

func mustHaveFiles(test testing.TB, got, want map[string][]byte) {
	test.Helper()
	if problem := unlike(got, want); problem != "" {
		test.Fatal(problem)
	}
}

// TestRestartWithOtherPartitions stops a pipeline and starts it again after
// every few epochs, each time with another number of partitions. Every data
// file of every table must have the bytes of a run on one partition that
// never stopped, and the tables must hold what one graph gives.
func TestRestartWithOtherPartitions(t *testing.T) {
	const epochs = 12
	sources := newWorld(31, epochs, 12)
	run := func(store *crashfs.Store, counts ...int) {
		for index, partitions := range counts {
			sources.arrive((index + 1) * epochs / len(counts))
			runner := openRunner(t, store, sources.pipeline(store.URL("lake")), mustEven(t, 6, partitions))
			if want := uint64(index * epochs / len(counts)); runner.Epoch() != want {
				t.Fatalf("the run on %d partitions starts after epoch %d, want %d", partitions, runner.Epoch(), want)
			}
			if ran := drain(t, runner); ran != epochs/len(counts) {
				t.Fatalf("the run on %d partitions ran %d epochs", partitions, ran)
			}
		}
	}
	steady := crashfs.New()
	run(steady, 1)
	want := dataFiles(t, steady, sources.pipeline(""))
	for _, counts := range [][]int{{1, 4, 2}, {4, 4, 4, 4}, {3, 1, 6, 2, 5, 1}} {
		t.Run(fmt.Sprint(counts), func(t *testing.T) {
			store := crashfs.New()
			defer store.Forget()
			run(store, counts...)
			mustHaveFiles(t, dataFiles(t, store, sources.pipeline("")), want)
		})
	}

	one := newSingle(t, sources.pipeline(""))
	held := map[string]map[row.Row]int64{}
	for epoch := range epochs {
		for name, delta := range one.step(t, sources.epoch(epoch)) {
			if held[name] == nil {
				held[name] = map[row.Row]int64{}
			}
			zset.Integrate(held[name], delta.Rows)
		}
	}
	for name, rows := range held {
		read, err := table.Read(t.Context(), steady.URL("lake/"+name))
		if err != nil {
			t.Fatal(err)
		}
		if diff := zset.Diff(rows, zset.ToMap(read.Rows)); len(diff) > 0 || len(rows) == 0 {
			t.Errorf("table %s differs from that of one graph, which has %d rows: %v", name, len(rows), diff)
		}
	}
}

// TestCrashAfterEveryWrite stops an epoch on 4 partitions after each of its
// writes, as a killed process and as a machine that lost power. A run with
// another number of partitions takes over, finishes the epoch and runs one
// more. The tables must then have the files of a run that never stopped.
func TestCrashAfterEveryWrite(t *testing.T) {
	const before = 4
	sources := newWorld(17, before+2, 8)
	store := crashfs.New()
	pipeline := smaller(sources.pipeline(store.URL("lake")))
	sources.arrive(before)
	runner := openRunner(t, store, pipeline, mustEven(t, 5, 4))
	drain(t, runner)
	if !hasDeltas(runner.executor) {
		t.Fatal("no state has changes after a full snapshot, so a restart would not read one")
	}
	start := store.Mark()
	sources.arrive(before + 1)
	if ran := drain(t, runner); ran != 1 {
		t.Fatalf("%d epochs ran, want 1", ran)
	}
	crashes := store.Mark()

	sources.arrive(before + 2)
	steady := crashfs.New()
	drain(t, openRunner(t, steady, smaller(sources.pipeline(steady.URL("lake"))), mustEven(t, 5, 1)))
	want := dataFiles(t, steady, pipeline)

	seen := map[string]int{}
	for writes := start; writes <= crashes; writes++ {
		for _, crash := range []struct {
			model crashfs.Model
			tear  bool
		}{{crashfs.Kill, false}, {crashfs.PowerLoss, false}, {crashfs.PowerLoss, true}} {
			label := fmt.Sprintf("%v (torn: %t) after write %d of %d", crash.model, crash.tear, writes-start, crashes-start)
			image := store.Image(writes, crash.model, crash.tear)
			seen[stageOf(t, image, pipeline, before+1)]++
			putBack := image.InPlaceOf(store)
			partitions := []int{1, 2, 4}[writes%3]
			runner := openRunner(t, image, pipeline, mustEven(t, 5, partitions))
			ran := drain(t, runner)
			if runner.Epoch() != before+2 || ran < 1 || ran > 2 {
				t.Fatalf("%s: %d epochs ran, up to epoch %d", label, ran, runner.Epoch())
			}
			if problem := unlike(dataFiles(t, image, pipeline), want); problem != "" {
				t.Fatalf("%s: %s", label, problem)
			}
			putBack()
			image.Forget()
		}
	}
	for _, stage := range []string{"not planned", "planned", "some tables", "all tables", "committed"} {
		if seen[stage] == 0 {
			t.Errorf("no crash was at the stage %q: %v", stage, seen)
		}
	}
}

func hasDeltas(executor *Executor) bool {
	for _, nodes := range executor.chains {
		for _, files := range nodes {
			if len(files) > 1 {
				return true
			}
		}
	}
	return false
}

// stageOf says how far an epoch had come in an image.
func stageOf(test testing.TB, image *crashfs.Store, pipeline *plan.Pipeline, epoch uint64) string {
	test.Helper()
	objects := image.Objects()
	if _, ok := objects["checkpoints/"+recordKey(commitsDir, epoch)]; ok {
		return "committed"
	}
	if _, ok := objects["checkpoints/"+recordKey(offsetsDir, epoch)]; !ok {
		return "not planned"
	}
	committed := 0
	for _, made := range pipeline.Tables {
		commits, err := table.Log(test.Context(), image.URL("lake/"+made.Name))
		if err != nil {
			test.Fatal(err)
		}
		if len(commits) > 0 && commits[len(commits)-1].Epoch == epoch {
			committed++
		}
	}
	switch committed {
	case 0:
		return "planned"
	case len(pipeline.Tables):
		return "all tables"
	}
	return "some tables"
}

// TestReplayReadsThePlan checks that an epoch that was planned and not
// committed reads what was planned, though more has arrived since.
func TestReplayReadsThePlan(t *testing.T) {
	sources := newWorld(6, 3, 10)
	store := crashfs.New()
	pipeline := smaller(sources.pipeline(store.URL("lake")))
	sources.arrive(1)
	for _, source := range sources.all() {
		source.greedy = true // so a new plan would read more
	}
	runner := openRunner(t, store, pipeline, mustEven(t, 4, 2))
	store.FailWrites(func(key string) error {
		if strings.HasPrefix(key, "checkpoints/"+commitsDir) {
			return errors.New("the disk is full")
		}
		return nil
	})
	if _, err := runner.RunEpoch(t.Context()); err == nil {
		t.Fatal("the epoch committed")
	}
	if _, err := runner.RunEpoch(t.Context()); !errors.Is(err, ErrBroken) {
		t.Errorf("the next epoch gave %v", err)
	}
	store.FailWrites(nil)
	sources.arrive(3)
	want := dataFilesOf(t, sources, 1, 3)
	again := openRunner(t, store, pipeline, mustEven(t, 4, 3))
	if again.Epoch() != 0 {
		t.Fatalf("epoch %d is committed", again.Epoch())
	}
	if ran := drain(t, again); ran != 2 {
		t.Errorf("%d epochs ran, want 2: what was planned, and the rest", ran)
	}
	mustHaveFiles(t, dataFiles(t, store, pipeline), want)
}

// dataFilesOf runs the sources on one partition without a stop, with one
// epoch at each number of batches that is there.
func dataFilesOf(test testing.TB, sources *world, arrivals ...int) map[string][]byte {
	test.Helper()
	store := crashfs.New()
	pipeline := smaller(sources.pipeline(store.URL("lake")))
	runner := openRunner(test, store, pipeline, mustEven(test, 4, 1))
	for _, arrived := range arrivals {
		sources.arrive(arrived)
		if ran := drain(test, runner); ran != 1 {
			test.Fatalf("%d epochs ran, want 1", ran)
		}
	}
	return dataFiles(test, store, pipeline)
}

// TestCheckpointOfAnother checks that state is not read into slots or
// operators it is not of.
func TestCheckpointOfAnother(t *testing.T) {
	sources := newWorld(3, 2, 10)
	store := crashfs.New()
	pipeline := smaller(sources.pipeline(store.URL("lake")))
	runner := openRunner(t, store, pipeline, mustEven(t, 4, 2))
	drain(t, runner)
	checkpoints, err := storage.Open(t.Context(), store.URL("checkpoints"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := Open(t.Context(), pipeline, checkpoints, mustEven(t, 8, 2)); !errors.Is(err, ErrCheckpoint) {
		t.Errorf("8 slots over a checkpoint of 4 gave %v", err)
	}
	other := smaller(sources.pipeline(store.URL("lake")))
	other.Tables = other.Tables[:len(other.Tables)-1]
	if _, err := Open(t.Context(), other, checkpoints, mustEven(t, 4, 2)); !errors.Is(err, ErrCheckpoint) {
		t.Errorf("another definition gave %v", err)
	}
	// A state file that is not whole is an error, not less state. Only those
	// that the last checkpoint names count: older ones are not read.
	damaged := map[bool]int{}
	for slot, nodes := range runner.executor.chains {
		for node, files := range nodes {
			for _, file := range files {
				key := stateKey(file.Epoch, dataflow.NodeID(node), slot, file.Delta)
				whole, err := readObject(t.Context(), checkpoints, key)
				if err != nil {
					t.Fatal(err)
				}
				if err := checkpoints.Put(t.Context(), key, strings.NewReader("x")); err != nil {
					t.Fatal(err)
				}
				if _, err := Open(t.Context(), pipeline, checkpoints, mustEven(t, 4, 2)); err == nil {
					t.Errorf("the damaged state file %s was read", key)
				}
				if err := checkpoints.Put(t.Context(), key, bytes.NewReader(whole)); err != nil {
					t.Fatal(err)
				}
				damaged[file.Delta]++
			}
		}
	}
	if damaged[false] == 0 || damaged[true] == 0 {
		t.Errorf("damaged %d full snapshots and %d changes, want some of each", damaged[false], damaged[true])
	}
	if _, err := Open(t.Context(), pipeline, checkpoints, mustEven(t, 4, 1)); err != nil {
		t.Errorf("with every file whole again, Open gave %v", err)
	}
}
