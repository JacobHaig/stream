package engine

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	dyn "github.com/uhstray-io/stream"
	"github.com/uhstray-io/stream/internal/membudget"
	"github.com/uhstray-io/stream/plan"
	"github.com/uhstray-io/stream/storage"
)

// tightLimit is the smallest limit for that many pipelines. An epoch then
// gets 8 MiB, so only one runs at a time, and one source of it reads 1 MiB
// at once.
func tightLimit(pipelines int) int64 { return membudget.Least(pipelines, 0) }

// heavyRecords are count records of about 1 KiB, each with its own id.
func heavyRecords(first, count int) []string {
	note := strings.Repeat("n", 960)
	lines := make([]string, count)
	for index := range lines {
		number := first + index
		lines[index] = fmt.Sprintf(`{"id":%d,"user":"u%d","amount":%d,"note":"%s"}`, number, number%7, number%11, note)
	}
	return lines
}

// heavyPipeline keeps the records and adds them up.
func heavyPipeline(name string, lake *lake) *dyn.Pipeline {
	pipeline := dyn.NewPipeline(name, dyn.Storage(lake.storage))
	pipeline.StreamingTable("bronze", pipeline.ReadFiles("raw", lake.landing, dyn.JSON))
	pipeline.MaterializedView("gold", pipeline.ReadTable("bronze").GroupBy("user").
		Agg(dyn.Sum("amount").As("total"), dyn.Count().As("n")))
	return pipeline
}

var heavyTables = []string{"bronze", "gold"}

// dataFiles returns the sizes of the data files of a table, in order.
func dataFiles(t *testing.T, lake *lake, name string) []int64 {
	t.Helper()
	bucket, err := storage.Open(t.Context(), plan.TableLocation(lake.storage, name))
	if err != nil {
		t.Fatal(err)
	}
	var sizes []int64
	for info, err := range bucket.List(t.Context(), "") {
		if err != nil {
			t.Fatal(err)
		}
		if strings.HasSuffix(info.Key, ".parquet") {
			sizes = append(sizes, info.Size)
		}
	}
	slices.Sort(sizes)
	return sizes
}

// usageOf returns what an engine with a limit holds.
func usageOf(t *testing.T, engine *Engine) MemoryUsage {
	t.Helper()
	usage, ok := engine.MemoryUsage()
	if !ok {
		t.Fatal("the engine has a memory limit and says it has none")
	}
	return usage
}

// holdsNothing checks that everything was given back.
func holdsNothing(t *testing.T, engine *Engine) {
	t.Helper()
	if usage := usageOf(t, engine); usage.State != 0 || usage.Epochs != 0 || usage.Running != 0 || usage.Waiting != 0 {
		t.Errorf("after the end the engine holds %+v, want nothing", usage)
	}
}

// waitFor waits until the engine's usage is as asked.
func waitFor(t *testing.T, engine *Engine, what string, reached func(MemoryUsage) bool) {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for {
		usage, ok := engine.MemoryUsage()
		if ok && reached(usage) {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("waiting for %s: %+v", what, usage)
		}
		time.Sleep(time.Millisecond)
	}
}

// TestPipelinesShareOneMemoryLimit runs three pipelines at once, each with
// a file of three times what one source may read at a time. What they hold
// together never passes the limit, they wait for each other, and they end
// with the tables of an engine without a limit. The data files are those of
// a run in which each had the engine to itself: the load decides when an
// epoch runs and not how a file is read.
func TestPipelinesShareOneMemoryLimit(t *testing.T) {
	names := []string{"east", "north", "west"}
	limit := tightLimit(len(names))
	run := func(lakes []*lake, options ...Option) *Engine {
		t.Helper()
		engine := New(testOpts(memURL("ckpt"), options...)...)
		for index, name := range names {
			if err := engine.Add(heavyPipeline(name, lakes[index]), Triggered()); err != nil {
				t.Fatal(err)
			}
		}
		if err := engine.Run(t.Context()); err != nil {
			t.Fatal(err)
		}
		return engine
	}
	days := make([][]string, len(names))
	for index := range days {
		days[index] = heavyRecords(1+index*10_000, 3<<10)
	}
	// lakes returns a lake per pipeline, with the files of those that are on.
	lakes := func(on func(index int) bool) []*lake {
		made := make([]*lake, len(names))
		for index := range made {
			made[index] = newLake(t)
			if on(index) {
				made[index].drop(days[index]...)
			}
		}
		return made
	}
	all := func(int) bool { return true }

	plain := lakes(all)
	if _, ok := run(plain).MemoryUsage(); ok {
		t.Error("an engine without a limit says it has one")
	}

	var engine atomic.Pointer[Engine]
	var most atomic.Int64
	var running, pieces, midway atomic.Int64
	shared := lakes(all)
	watched := withHook(func(_ string, point hookPoint, _ uint64) error {
		if point == hookAfterPiece {
			pieces.Add(1)
		}
		if usage, ok := engine.Load().MemoryUsage(); ok {
			most.Store(max(most.Load(), usage.State+usage.Epochs))
			running.Store(max(running.Load(), int64(usage.Running)))
			if point == hookAfterPiece {
				midway.Store(max(midway.Load(), usage.State))
			}
		}
		return nil
	})
	together := New(testOpts(memURL("ckpt"), MemoryLimit(limit), watched)...)
	engine.Store(together)
	for index, name := range names {
		if err := together.Add(heavyPipeline(name, shared[index]), Triggered()); err != nil {
			t.Fatal(err)
		}
	}
	if err := together.Run(t.Context()); err != nil {
		t.Fatal(err)
	}
	usage := usageOf(t, together)
	if usage.Peak > limit || most.Load() > limit {
		t.Errorf("held %d at the most (%d seen), over the limit of %d", usage.Peak, most.Load(), limit)
	}
	if usage.Waits == 0 || running.Load() != 1 {
		t.Errorf("%d epochs waited and %d ran at once, want some and 1", usage.Waits, running.Load())
	}
	if midway.Load() == 0 {
		t.Error("the state was not counted before the epoch committed")
	}
	if pieces.Load() < int64(3*len(names)) {
		t.Errorf("the large files were read in %d pieces, want at least 3 each", pieces.Load())
	}
	holdsNothing(t, together)

	for index := range names {
		alone := lakes(func(other int) bool { return other == index })
		run(alone, MemoryLimit(limit))
		want := snap(t, plain[index], heavyTables)
		if got := snap(t, shared[index], heavyTables); !sameTables(got, want) {
			t.Errorf("%s: the tables differ from those of a run without a limit", names[index])
		}
		for _, name := range heavyTables {
			got, want := dataFiles(t, shared[index], name), dataFiles(t, alone[index], name)
			if !slices.Equal(got, want) {
				t.Errorf("%s.%s: data files of %v bytes under load, %v alone", names[index], name, got, want)
			}
		}
	}
}

// parked is a pair of live pipelines of which the first stops inside an
// epoch, holding the memory of it, so that the second has to wait.
type parked struct {
	engine  *Engine
	lakes   [2]*lake
	arm     func()
	inside  chan struct{}
	release func()
}

func park(t *testing.T, options ...Option) *parked {
	t.Helper()
	made := &parked{lakes: [2]*lake{newLake(t), newLake(t)}, inside: make(chan struct{})}
	for index, one := range made.lakes {
		one.drop(heavyRecords(1+1000*index, 5)...)
	}
	var armed atomic.Bool
	leave := make(chan struct{})
	made.arm = func() { armed.Store(true) }
	made.release = sync.OnceFunc(func() { close(leave) })
	options = append([]Option{MemoryLimit(tightLimit(2)), withHook(func(name string, point hookPoint, _ uint64) error {
		if name == "first" && point == hookAfterExec && armed.CompareAndSwap(true, false) {
			close(made.inside)
			<-leave
		}
		return nil
	})}, options...)
	made.engine = serving(t, made.lakes[0].ckpt, []Pipeline{heavyPipeline("first", made.lakes[0]), heavyPipeline("second", made.lakes[1])}, options...)
	t.Cleanup(made.release) // before the engine stops
	return made
}

// hold makes the first pipeline stop inside an epoch. The channel closes
// when its update has ended.
func (made *parked) hold(t *testing.T) (ended chan struct{}) {
	t.Helper()
	made.lakes[0].drop(heavyRecords(101, 5)...)
	made.arm()
	ended = make(chan struct{})
	go func() {
		defer close(ended)
		if _, err := made.engine.RunPipeline(context.WithoutCancel(t.Context()), "first", RunOptions{}); err != nil && !errors.Is(err, ErrStopped) {
			t.Errorf("the pipeline that holds the memory: %v", err)
		}
	}()
	<-made.inside
	return ended
}

func oneWaits(usage MemoryUsage) bool { return usage.Waiting == 1 }

// TestCanceledWhileWaitingForMemory: an update that waits for memory ends
// with the cause of its context, or when the engine stops. It leaves the
// queue, writes nothing, and the next update of the pipeline runs.
func TestCanceledWhileWaitingForMemory(t *testing.T) {
	made := park(t)
	engine := made.engine
	mustUpdate(t, engine, "first", RunOptions{})
	ended := made.hold(t)

	gaveUp := errors.New("the page was closed")
	ctx, cancel := context.WithCancelCause(t.Context())
	updated := make(chan error, 1)
	go func() {
		_, err := engine.RunPipeline(ctx, "second", RunOptions{})
		updated <- err
	}()
	waitFor(t, engine, "the second pipeline to wait", oneWaits)
	cancel(gaveUp)
	if err := <-updated; !errors.Is(err, gaveUp) {
		t.Errorf("canceled: %v, want its cause", err)
	}
	if usage := usageOf(t, engine); usage.Waiting != 0 || usage.Running != 1 {
		t.Errorf("after the cancel %+v, want only the first pipeline", usage)
	}
	if rows, _ := made.lakes[1].rows("bronze"); len(rows) != 0 {
		t.Errorf("the canceled update wrote %d rows", len(rows))
	}

	made.release()
	<-ended
	if result := mustUpdate(t, engine, "second", RunOptions{}); result.Epochs != 1 {
		t.Errorf("the update after it: %+v", result)
	}
	if rows, _ := made.lakes[1].rows("bronze"); len(rows) != 5 {
		t.Errorf("%d rows after the second update, want 5", len(rows))
	}
}

// TestStopEndsAWaitForMemory: Stop ends an update that has no memory yet
// while another still holds it, and at the end everything is given back.
func TestStopEndsAWaitForMemory(t *testing.T) {
	made := park(t)
	engine := made.engine
	mustUpdate(t, engine, "first", RunOptions{})
	ended := made.hold(t)
	updated := make(chan error, 1)
	go func() {
		_, err := engine.RunPipeline(t.Context(), "second", RunOptions{})
		updated <- err
	}()
	waitFor(t, engine, "the second pipeline to wait", oneWaits)

	brief, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	stopped := make(chan error, 1)
	go func() { stopped <- engine.Stop(brief) }()
	if err := <-updated; !errors.Is(err, ErrStopped) {
		t.Errorf("the update that waited: %v, want ErrStopped", err)
	}
	made.release()
	<-ended
	if err := <-stopped; err != nil && !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("stop: %v", err)
	}
	holdsNothing(t, engine)
}

// TestReplaceUnderAMemoryLimit: a Replace needs memory to compile the new
// definition, so it waits like an epoch, can be given up, and the old
// definition then stays. After the swap the old state is given back and the
// pipeline's next update counts the new one.
func TestReplaceUnderAMemoryLimit(t *testing.T) {
	made := park(t)
	engine := made.engine
	mustUpdate(t, engine, "first", RunOptions{})
	mustUpdate(t, engine, "second", RunOptions{})
	edited := heavyPipeline("second", made.lakes[1])
	edited.MaterializedView("count", edited.ReadTable("bronze").GroupBy("amount").Agg(dyn.Count().As("n")))
	ended := made.hold(t)

	gaveUp := errors.New("the editor was closed")
	ctx, cancel := context.WithCancelCause(t.Context())
	replaced := make(chan error, 1)
	go func() { replaced <- engine.Replace(ctx, "second", edited) }()
	waitFor(t, engine, "the Replace to wait", oneWaits)
	cancel(gaveUp)
	if err := <-replaced; !errors.Is(err, gaveUp) {
		t.Errorf("canceled: %v, want its cause", err)
	}
	if tables := statusOf(t, engine, "second").Tables; len(tables) != 2 {
		t.Errorf("after the cancel the pipeline has %d tables, want the old 2", len(tables))
	}

	go func() { replaced <- engine.Replace(t.Context(), "second", edited) }()
	waitFor(t, engine, "the second Replace to wait", oneWaits)
	made.release()
	<-ended
	if err := <-replaced; err != nil {
		t.Fatal(err)
	}
	between := usageOf(t, engine)
	if between.Running != 0 || between.Epochs != 0 {
		t.Errorf("after the Replace %+v, want no epoch", between)
	}
	mustUpdate(t, engine, "second", RunOptions{})
	if after := usageOf(t, engine); after.State <= between.State {
		t.Errorf("state is %d with the new definition and was %d without one", after.State, between.State)
	}
	if rows, _ := made.lakes[1].rows("count"); len(rows) == 0 {
		t.Error("the new table is empty")
	}
	if err := engine.Stop(t.Context()); err != nil {
		t.Fatal(err)
	}
	holdsNothing(t, engine)
}

// TestRecomputeUnderAMemoryLimit: an edit that recomputes from history asks
// for a second state beside the first, and ends with the tables of an
// engine without a limit.
func TestRecomputeUnderAMemoryLimit(t *testing.T) {
	first := revision{rule: "id > 0", small: "amount < 100", where: "amount >= 0"}
	second := revision{rule: "id > 0", small: "amount < 8", where: "amount >= 2"}
	tables := func(options ...Option) (map[string]map[string]int64, *Engine) {
		lake := newLake(t)
		for _, day := range largeDays() {
			lake.drop(day...)
		}
		engine := serving(t, lake.ckpt, []Pipeline{revisedPipeline(lake, largeBound, first)}, options...)
		mustUpdate(t, engine, "revised", RunOptions{})
		mustReplace(t, engine, revisedPipeline(lake, largeBound, second))
		mustUpdate(t, engine, "revised", RunOptions{})
		if got := decisionsOf(t, engine, "revised"); got["silver"] != DecisionRecompute {
			t.Fatalf("decisions %v, want silver computed from history", got)
		}
		return snap(t, lake, []string{"bronze", "silver", "gold", "people", "joined"}), engine
	}
	want, _ := tables()
	got, engine := tables(MemoryLimit(tightLimit(1)))
	if !sameTables(got, want) {
		t.Errorf("with a limit:%s\nwithout:%s", showTables(got), showTables(want))
	}
	if usage := usageOf(t, engine); usage.Running != 0 || usage.Epochs != 0 || usage.State == 0 {
		t.Errorf("after the recompute %+v, want the state and no epoch", usage)
	}
}

// TestFailingPipelineGivesItsMemoryBack: a pipeline that waits to try again
// holds nothing, so another runs to its end meanwhile. Each attempt asks
// again.
func TestFailingPipelineGivesItsMemoryBack(t *testing.T) {
	failing, healthy := newLake(t), newLake(t)
	failing.drop(heavyRecords(1, 5)...)
	healthy.drop(heavyRecords(1, 5)...)
	var done atomic.Bool
	var failures atomic.Int64
	engine := serving(t, failing.ckpt, []Pipeline{heavyPipeline("failing", failing), heavyPipeline("healthy", healthy)},
		MemoryLimit(tightLimit(2)), Retries(1000), Backoff(5*time.Millisecond, 5*time.Millisecond),
		withHook(func(name string, point hookPoint, _ uint64) error {
			if name == "failing" && point == hookAfterExec && !done.Load() {
				failures.Add(1)
				return errors.New("the disk is full")
			}
			return nil
		}))
	var load sync.WaitGroup
	load.Go(func() {
		if _, err := engine.RunPipeline(t.Context(), "failing", RunOptions{}); err != nil {
			t.Errorf("the failing pipeline: %v", err)
		}
	})
	for failures.Load() == 0 {
		time.Sleep(time.Millisecond)
	}
	if result := mustUpdate(t, engine, "healthy", RunOptions{}); result.Epochs != 1 {
		t.Errorf("the healthy pipeline: %+v", result)
	}
	done.Store(true)
	load.Wait()
	if got, want := snap(t, failing, heavyTables), snap(t, healthy, heavyTables); !sameTables(got, want) {
		t.Errorf("after the failures:%s\nwant:%s", showTables(got), showTables(want))
	}
}

// TestStateOverItsShareStillRuns: state in maps has no bound. An engine
// whose state is past the whole limit says so once and goes on, one epoch
// at a time.
func TestStateOverItsShareStillRuns(t *testing.T) {
	lakes := []*lake{newLake(t), newLake(t)}
	var said bytes.Buffer
	limit := tightLimit(len(lakes))
	names := []string{"east", "west"}
	var pipelines []Pipeline
	for index, lake := range lakes {
		pipeline := dyn.NewPipeline(names[index], dyn.Storage(lake.storage))
		pipeline.StreamingTable("bronze", pipeline.ReadFiles("raw", lake.landing, dyn.JSON))
		pipeline.MaterializedView("wide", pipeline.ReadTable("bronze").GroupBy("id", "note").Agg(dyn.Count().As("n")))
		pipelines = append(pipelines, pipeline)
	}
	engine := serving(t, lakes[0].ckpt, pipelines, MemoryLimit(limit),
		Logger(slog.New(slog.NewTextHandler(&said, &slog.HandlerOptions{Level: slog.LevelWarn}))))
	const rows = 6 << 10
	for round := range 3 {
		for index, lake := range lakes {
			lake.drop(heavyRecords(1+round*rows, rows)...)
			if result := mustUpdate(t, engine, names[index], RunOptions{}); result.Epochs != 1 {
				t.Fatalf("round %d of %s: %+v", round, names[index], result)
			}
		}
	}
	if usage := usageOf(t, engine); usage.State <= limit || usage.Peak <= limit {
		t.Fatalf("%+v: this case wants state past the limit", usage)
	}
	for _, name := range names {
		if warned := strings.Count(said.String(), "pipeline="+name); warned != 1 {
			t.Errorf("%d warnings about %s, want 1:\n%s", warned, name, said.String())
		}
	}
	for index, lake := range lakes {
		if got, _ := lake.rows("wide"); len(got) != 3*rows {
			t.Errorf("%s has %d groups, want %d", names[index], len(got), 3*rows)
		}
	}
}

// TestMemoryLimitIsCheckedAtTheStart: a limit that cannot be divided, or
// state on disk without one, is an error before anything is read. It leaves
// the checkpoints free for the next engine.
func TestMemoryLimitIsCheckedAtTheStart(t *testing.T) {
	for _, one := range []struct {
		name, want string
		options    []Option
	}{
		{"too small", "too small for 1 pipelines", []Option{MemoryLimit(1 << 20)}},
		{"negative", "too small for 1 pipelines", []Option{MemoryLimit(-1)}},
		{"no limit", "needs a MemoryLimit", []Option{StateOnDisk(t.TempDir())}},
	} {
		t.Run(one.name, func(t *testing.T) {
			lake := newLake(t)
			lake.drop(`{"id":1,"user":"ann","amount":2}`)
			if _, err := lake.run(heavyPipeline("heavy", lake), one.options...); err == nil || !strings.Contains(err.Error(), one.want) {
				t.Errorf("Run: %v, want %q", err, one.want)
			}
			live := serving(t, lake.ckpt, []Pipeline{heavyPipeline("heavy", lake)}, one.options...)
			if _, err := live.RunPipeline(t.Context(), "heavy", RunOptions{}); err == nil || !strings.Contains(err.Error(), one.want) {
				t.Errorf("RunPipeline: %v, want %q", err, one.want)
			}
			lake.mustRun(heavyPipeline("heavy", lake), MemoryLimit(tightLimit(1)))
			if got, _ := lake.rows("gold"); !maps.Equal(got, map[string]int64{"user=ann:string total=2:int n=1:int": 1}) {
				t.Errorf("gold after the engines that did not start: %v", got)
			}
		})
	}
}

// TestJoinStateOnDiskUnderLoad runs two joins at once with their state on
// disk. Each keeps to its own share and its own directory.
func TestJoinStateOnDiskUnderLoad(t *testing.T) {
	lakes := []*lake{newLake(t), newLake(t)}
	plain := newLake(t)
	named := func(name string, lake *lake) *dyn.Pipeline {
		pipeline := dyn.NewPipeline(name, dyn.Storage(lake.storage))
		pipeline.StreamingTable("events", pipeline.ReadFiles("raw", lake.landing, dyn.JSON))
		people := pipeline.ReadTable("events").Where("kind = 'person'").SelectExpr("user AS person", "city")
		sales := pipeline.ReadTable("events").Where("kind = 'sale'").Select("user", "amount")
		pipeline.MaterializedView("by_city", sales.Join(people, "user = person").GroupBy("city").Agg(dyn.Sum("amount").As("total")))
		return pipeline
	}
	const limit = 24 << 20 // a join on disk needs a few MiB of its share
	engine := serving(t, lakes[0].ckpt, []Pipeline{named("east", lakes[0]), named("west", lakes[1])},
		MemoryLimit(limit), StateOnDisk(t.TempDir()))
	for _, day := range joinDays {
		var load sync.WaitGroup
		for index, name := range []string{"east", "west"} {
			lakes[index].drop(day...)
			load.Go(func() { mustUpdate(t, engine, name, RunOptions{}) })
		}
		load.Wait()
		plain.drop(day...)
		plain.mustRun(named("plain", plain))
	}
	if usage := usageOf(t, engine); usage.Peak > limit || usage.State == 0 {
		t.Errorf("%+v, want some state and a peak within the limit", usage)
	}
	tables := []string{"events", "by_city"}
	want := snap(t, plain, tables)
	for index := range lakes {
		if got := snap(t, lakes[index], tables); !sameTables(got, want) {
			t.Errorf("pipeline %d:%s\nwant:%s", index, showTables(got), showTables(want))
		}
	}
}
