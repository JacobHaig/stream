package engine

import (
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	dyn "github.com/uhstray-io/stream"
	"github.com/uhstray-io/stream/plan"
)

func mustCreate(t *testing.T, engine *Engine, pipeline Pipeline, opts ...PipelineOption) {
	t.Helper()
	if err := engine.Create(t.Context(), pipeline, opts...); err != nil {
		t.Fatal(err)
	}
}

func names(engine *Engine) []string {
	var found []string
	for _, status := range engine.Status() {
		found = append(found, status.Pipeline)
	}
	return found
}

// TestCreateServesANewPipeline: a pipeline added while another runs gives
// the tables of a clean run, and the other goes on.
func TestCreateServesANewPipeline(t *testing.T) {
	lake, other := newLake(t), newLake(t)
	lake.drop(redefineDays[0]...)
	other.drop(`{"id":1}`)
	engine := serving(t, lake.ckpt, []Pipeline{lone(other)})
	mustUpdate(t, engine, "lone", RunOptions{})

	mustCreate(t, engine, tiers(lake, "amount > 5"))
	if got := names(engine); !slices.Equal(got, []string{"lone", "tiers"}) {
		t.Errorf("status lists %v, want lone and tiers", got)
	}
	if got := statusOf(t, engine, "tiers").State; got != StatePending {
		t.Errorf("a created pipeline is %s, want pending", got)
	}
	mustUpdate(t, engine, "tiers", RunOptions{})
	lake.drop(redefineDays[1]...)
	other.drop(`{"id":2}`)
	mustUpdate(t, engine, "tiers", RunOptions{})
	mustUpdate(t, engine, "lone", RunOptions{})
	sameAs(t, lake, tiersAt("amount > 5"), "bronze", "silver")
	if got, _ := readRows(t, plan.TableLocation(other.storage, "kept")); len(got) != 2 {
		t.Errorf("lone holds %v, want two rows", got)
	}
}

// TestCreateStartsTheEngine: Create on an engine that has not started
// takes the checkpoint location as RunPipeline would.
func TestCreateStartsTheEngine(t *testing.T) {
	lake := newLake(t)
	lake.drop(redefineDays[0]...)
	engine := serving(t, lake.ckpt, nil)
	mustCreate(t, engine, tiers(lake, ""))
	mustUpdate(t, engine, "tiers", RunOptions{})
	sameAs(t, lake, tiersAt(""), "bronze", "silver")
	if err := New(testOpts(lake.ckpt)...).Start(t.Context()); !errors.Is(err, ErrCheckpointsInUse) {
		t.Errorf("a second engine started with %v, want ErrCheckpointsInUse", err)
	}
}

// TestCreateContinuesFromCheckpoints: a pipeline that ran under the same
// name before goes on from its checkpoints, as a restart with it would,
// and writes no row twice.
func TestCreateContinuesFromCheckpoints(t *testing.T) {
	lake, other := newLake(t), newLake(t)
	lake.drop(redefineDays[0]...)
	first := New(testOpts(lake.ckpt)...)
	if err := first.Add(tiers(lake, ""), Triggered()); err != nil {
		t.Fatal(err)
	}
	mustUpdate(t, first, "tiers", RunOptions{})
	if err := first.Stop(t.Context()); err != nil {
		t.Fatal(err)
	}

	lake.drop(redefineDays[1]...)
	engine := serving(t, lake.ckpt, []Pipeline{lone(other)})
	mustCreate(t, engine, tiers(lake, ""))
	result := mustUpdate(t, engine, "tiers", RunOptions{})
	if result.FirstEpoch != 2 {
		t.Errorf("the update began at epoch %d, want 2 after the stored one", result.FirstEpoch)
	}
	sameAs(t, lake, tiersAt(""), "bronze", "silver")
}

// TestCreateRefuses: what Add and Start would refuse, Create refuses, and
// the engine is as it was.
func TestCreateRefuses(t *testing.T) {
	lake, other := newLake(t), newLake(t)
	lake.drop(redefineDays[0]...)
	engine := serving(t, lake.ckpt, []Pipeline{tiers(lake, "")})
	mustUpdate(t, engine, "tiers", RunOptions{})

	clash := dyn.NewPipeline("clash", dyn.Storage(lake.storage))
	clash.StreamingTable("bronze", clash.ReadFiles("raw", other.landing, dyn.JSON))
	broken := dyn.NewPipeline("broken", dyn.Storage(other.storage))
	broken.MaterializedView("silver", broken.ReadFiles("raw", lake.landing, dyn.JSON).Select("missing"))
	cases := []struct {
		name     string
		pipeline Pipeline
		opts     []PipelineOption
		want     string
	}{
		{"twice", tiers(lake, "amount > 1"), nil, "added already"},
		{"location", clash, nil, "both stored at"},
		{"depends", lone(other), []PipelineOption{DependsOn("nobody")}, "which was not added"},
		{"refresh", lone(other), []PipelineOption{FullRefresh()}, "FullRefresh"},
		{"columns", broken, nil, "missing"},
	}
	for _, refused := range cases {
		t.Run(refused.name, func(t *testing.T) {
			err := engine.Create(t.Context(), refused.pipeline, refused.opts...)
			if err == nil || !strings.Contains(err.Error(), refused.want) {
				t.Fatalf("Create returned %v, want an error with %q", err, refused.want)
			}
		})
	}
	if got := names(engine); !slices.Equal(got, []string{"tiers"}) {
		t.Errorf("status lists %v after refusals, want tiers alone", got)
	}
	if err := engine.Create(t.Context(), nil); err == nil {
		t.Error("Create took a nil pipeline")
	}
	// The refused names are free.
	mustCreate(t, engine, lone(other))
}

// TestCreateRefusesACycle: a new pipeline that would close a loop of
// table reads is refused.
func TestCreateRefusesACycle(t *testing.T) {
	lake := newLake(t)
	loopStorage := memURL("loop")
	first := dyn.NewPipeline("first", dyn.Storage(lake.storage))
	first.MaterializedView("out", first.ReadTable(plan.TableLocation(loopStorage, "back")).Select("*"))
	engine := serving(t, lake.ckpt, []Pipeline{first})
	second := dyn.NewPipeline("second", dyn.Storage(loopStorage))
	second.MaterializedView("back", second.ReadTable(plan.TableLocation(lake.storage, "out")).Select("*"))
	if err := engine.Create(t.Context(), second); err == nil || !strings.Contains(err.Error(), "cycle") {
		t.Fatalf("Create returned %v, want a cycle", err)
	}
}

// TestCreateNeedsARestartWithAMemoryLimit: the shares of a memory limit
// were divided at start, so a new pipeline waits for a restart.
func TestCreateNeedsARestartWithAMemoryLimit(t *testing.T) {
	lake, other := newLake(t), newLake(t)
	engine := serving(t, lake.ckpt, []Pipeline{lone(other)}, MemoryLimit(256<<20))
	mustUpdate(t, engine, "lone", RunOptions{})
	err := engine.Create(t.Context(), tiers(lake, ""))
	if !errors.Is(err, ErrRestartNeeded) || !strings.Contains(err.Error(), "restart") {
		t.Fatalf("Create returned %v, want ErrRestartNeeded", err)
	}
	if got := names(engine); !slices.Equal(got, []string{"lone"}) {
		t.Errorf("status lists %v, want lone alone", got)
	}
}

// TestCreateBecomesAnUpstream: a pipeline that read a table nobody wrote
// waits for it; once the writer is created, it depends on it and reads
// what it commits.
func TestCreateBecomesAnUpstream(t *testing.T) {
	lake := newLake(t)
	downStorage := memURL("down")
	up, down := upDown(lake, downStorage)
	lake.drop(redefineDays[0]...)
	engine := serving(t, lake.ckpt, []Pipeline{down})
	if result := mustUpdate(t, engine, "down", RunOptions{}); result.State != StateWaiting {
		t.Fatalf("down is %s before its upstream exists, want waiting", result.State)
	}
	mustCreate(t, engine, up)
	if got := statusOf(t, engine, "down").Upstreams; !slices.Equal(got, []string{"up"}) {
		t.Errorf("down has upstreams %v, want up", got)
	}
	mustUpdate(t, engine, "up", RunOptions{})
	mustUpdate(t, engine, "down", RunOptions{})
	got, _ := readRows(t, plan.TableLocation(downStorage, "silver"))
	if want := map[string]int64{"id=1:int": 1, "id=2:int": 1}; !maps.Equal(got, want) {
		t.Errorf("silver %v, want %v", got, want)
	}
}

// TestCreateWaitsForTheTurns: Create waits while a pipeline the new one
// reads from, or one that reads the new one, holds its turn, as a running
// update does.
func TestCreateWaitsForTheTurns(t *testing.T) {
	for _, holder := range []string{"up", "down"} {
		t.Run(holder, func(t *testing.T) {
			lake := newLake(t)
			middleStorage, downStorage := memURL("middle"), memURL("down")
			up, _ := upDown(lake, memURL("unused"))
			middle := dyn.NewPipeline("middle", dyn.Storage(middleStorage))
			middle.MaterializedView("copy", middle.ReadTable(plan.TableLocation(lake.storage, "bronze")).Select("id"))
			down := dyn.NewPipeline("down", dyn.Storage(downStorage))
			down.MaterializedView("silver", down.ReadTable(plan.TableLocation(middleStorage, "copy")).Select("id"))
			lake.drop(redefineDays[0]...)
			engine := serving(t, lake.ckpt, []Pipeline{up, down})
			mustUpdate(t, engine, "up", RunOptions{})
			engine.mu.Lock()
			held := engine.live.topo.runners[holder]
			engine.mu.Unlock()
			if err := takeTurn(t.Context(), held); err != nil {
				t.Fatal(err)
			}
			created := make(chan error, 1)
			go func() { created <- engine.Create(t.Context(), middle) }()
			select {
			case err := <-created:
				t.Fatalf("Create returned %v while %s held its turn", err, holder)
			case <-time.After(100 * time.Millisecond):
			}
			<-held.turn
			if err := <-created; err != nil {
				t.Fatal(err)
			}
			if got := statusOf(t, engine, "down").Upstreams; !slices.Equal(got, []string{"middle"}) {
				t.Errorf("down has upstreams %v, want middle", got)
			}
			mustUpdate(t, engine, "middle", RunOptions{})
			mustUpdate(t, engine, "down", RunOptions{})
			got, _ := readRows(t, plan.TableLocation(downStorage, "silver"))
			if want := map[string]int64{"id=1:int": 1, "id=2:int": 1}; !maps.Equal(got, want) {
				t.Errorf("silver %v, want %v", got, want)
			}
		})
	}
}

// TestCreateUnderARefreshThatIsDue: a pipeline that would read from one
// whose full refresh is due is refused until the refresh ran.
func TestCreateUnderARefreshThatIsDue(t *testing.T) {
	lake := newLake(t)
	downStorage := memURL("down")
	up, down := upDown(lake, downStorage)
	lake.drop(redefineDays[0]...)
	var fail atomic.Bool
	engine := serving(t, lake.ckpt, []Pipeline{up}, withHook(func(name string, point hookPoint, _ uint64) error {
		if name == "up" && point == hookRefreshAfterSinks && fail.Load() {
			return permanent(errCrash)
		}
		return nil
	}))
	mustUpdate(t, engine, "up", RunOptions{})
	fail.Store(true)
	if _, err := engine.RunPipeline(t.Context(), "up", RunOptions{FullRefresh: true}); !errors.Is(err, errCrash) {
		t.Fatal(err)
	}
	if err := engine.Create(t.Context(), down); !errors.Is(err, ErrUpstreamRefreshPending) {
		t.Fatalf("Create under a due refresh returned %v, want ErrUpstreamRefreshPending", err)
	}
	fail.Store(false)
	mustUpdate(t, engine, "up", RunOptions{})
	mustCreate(t, engine, down)
	mustUpdate(t, engine, "down", RunOptions{})
	got, _ := readRows(t, plan.TableLocation(downStorage, "silver"))
	if want := map[string]int64{"id=1:int": 1, "id=2:int": 1}; !maps.Equal(got, want) {
		t.Errorf("silver %v, want %v", got, want)
	}
}

// TestCreateAtOnce: Creates race with each other, with a Replace that
// would close a cycle with one of them, and with updates. Each name is
// taken once, no cycle gets in, and every pipeline that got in runs.
func TestCreateAtOnce(t *testing.T) {
	lake := newLake(t)
	loopStorage := memURL("loop")
	lake.drop(redefineDays[0]...)
	engine := serving(t, lake.ckpt, []Pipeline{tiers(lake, "")})
	mustUpdate(t, engine, "tiers", RunOptions{})

	// back reads silver of tiers; tiers redefined to read back closes a
	// loop. Each is fine alone.
	back := dyn.NewPipeline("back", dyn.Storage(loopStorage))
	back.MaterializedView("loop", back.ReadTable(plan.TableLocation(lake.storage, "silver")).Select("id", "amount"))
	looped := dyn.NewPipeline("tiers", dyn.Storage(lake.storage))
	looped.StreamingTable("bronze", looped.ReadFiles("raw", lake.landing, dyn.JSON))
	looped.StreamingTable("silver", looped.ReadTable("bronze").Select("id", "amount"))
	looped.MaterializedView("seen", looped.ReadTable(plan.TableLocation(loopStorage, "loop")).Select("id"))

	const copies = 4
	var wins atomic.Int32
	var group sync.WaitGroup
	results := make(chan error, copies+copies+1)
	stop := make(chan struct{})
	group.Go(func() {
		for {
			select {
			case <-stop:
				return
			default:
			}
			if _, err := engine.RunPipeline(t.Context(), "tiers", RunOptions{}); err != nil {
				t.Errorf("update tiers: %v", err)
				return
			}
		}
	})
	// Every racer plans against the same topology while tiers's turn is
	// held, so all but the first to place find it changed.
	engine.mu.Lock()
	gate := engine.live.topo.runners["tiers"]
	engine.mu.Unlock()
	if err := takeTurn(t.Context(), gate); err != nil {
		t.Fatal(err)
	}
	var racers sync.WaitGroup
	for range copies {
		racers.Go(func() {
			err := engine.Create(t.Context(), back)
			if err == nil {
				wins.Add(1)
			}
			results <- err
		})
	}
	for i := range copies {
		racers.Go(func() {
			own := dyn.NewPipeline(fmt.Sprintf("own%d", i), dyn.Storage(memURL(fmt.Sprintf("own%d", i))))
			own.MaterializedView("copy", own.ReadTable(plan.TableLocation(lake.storage, "bronze")).Select("id"))
			results <- engine.Create(t.Context(), own)
		})
	}
	var replaced error
	racers.Go(func() { replaced = engine.Replace(t.Context(), "tiers", looped) })
	time.Sleep(100 * time.Millisecond)
	<-gate.turn
	racers.Wait()
	close(stop)
	group.Wait()
	close(results)

	failures := 0
	for err := range results {
		if err != nil {
			failures++
		}
	}
	created := wins.Load()
	switch {
	case replaced == nil && created != 0:
		t.Fatalf("both the Replace and a Create of back got in: a cycle")
	case replaced != nil && created != 1:
		t.Fatalf("%d Creates of back got in, want 1 (Replace: %v)", created, replaced)
	}
	if want := copies - int(created); failures != want {
		t.Errorf("%d Creates failed, want %d", failures, want)
	}
	for i := range copies {
		mustUpdate(t, engine, fmt.Sprintf("own%d", i), RunOptions{})
	}
	mustUpdate(t, engine, "tiers", RunOptions{})
	if created == 1 {
		mustUpdate(t, engine, "back", RunOptions{})
		if got, _ := readRows(t, plan.TableLocation(loopStorage, "loop")); len(got) != 2 {
			t.Errorf("back holds %v, want the two rows of silver", got)
		}
	}
	if len(names(engine)) != 1+copies+int(created) {
		t.Errorf("status lists %v", names(engine))
	}
}

// TestStopEndsACreateThatWaits: Stop ends a Create that waits for a turn,
// and the pipeline is not added.
func TestStopEndsACreateThatWaits(t *testing.T) {
	lake := newLake(t)
	downStorage := memURL("down")
	up, down := upDown(lake, downStorage)
	lake.drop(redefineDays[0]...)
	inside, release := make(chan struct{}), make(chan struct{})
	engine := serving(t, lake.ckpt, []Pipeline{up}, withHook(func(_ string, point hookPoint, _ uint64) error {
		if point == hookAfterExec {
			close(inside)
			<-release
		}
		return nil
	}))
	var load sync.WaitGroup
	load.Go(func() { engine.RunPipeline(t.Context(), "up", RunOptions{}) })
	<-inside
	waited := make(chan error, 1)
	go func() { waited <- engine.Create(t.Context(), down) }()
	time.Sleep(50 * time.Millisecond)
	load.Go(func() {
		if err := engine.Stop(t.Context()); err != nil {
			t.Error(err)
		}
	})
	select {
	case err := <-waited:
		if !errors.Is(err, ErrStopped) {
			t.Errorf("Create ended with %v, want ErrStopped", err)
		}
	case <-time.After(10 * time.Second):
		t.Error("Create still waits after Stop")
	}
	close(release)
	load.Wait()
	if got := names(engine); !slices.Equal(got, []string{"up"}) {
		t.Errorf("status lists %v, want up alone", got)
	}
	if err := engine.Create(t.Context(), down); !errors.Is(err, ErrStopped) {
		t.Errorf("Create after Stop returned %v, want ErrStopped", err)
	}
}

// TestCreateFinishesAnInterruptedRefresh: a full refresh that a crash
// interrupted under the name is finished by the first update of the
// created pipeline. While another pipeline reads its tables, the refresh
// would have to reach that one too, so Create asks for a restart.
func TestCreateFinishesAnInterruptedRefresh(t *testing.T) {
	lake := newLake(t)
	downStorage := memURL("down")
	up, down := upDown(lake, downStorage)
	lake.drop(redefineDays[0]...)
	first := New(testOpts(lake.ckpt, withHook(func(name string, point hookPoint, _ uint64) error {
		if name == "up" && point == hookRefreshAfterSinks {
			return permanent(errCrash)
		}
		return nil
	}))...)
	if err := first.Add(up, Triggered()); err != nil {
		t.Fatal(err)
	}
	mustUpdate(t, first, "up", RunOptions{})
	if _, err := first.RunPipeline(t.Context(), "up", RunOptions{FullRefresh: true}); !errors.Is(err, errCrash) {
		t.Fatalf("the refresh ended with %v, want the crash", err)
	}
	if err := first.Stop(t.Context()); err != nil {
		t.Fatal(err)
	}

	reader := serving(t, lake.ckpt, []Pipeline{down})
	if err := reader.Create(t.Context(), up); !errors.Is(err, ErrRestartNeeded) {
		t.Fatalf("Create with a reader returned %v, want ErrRestartNeeded", err)
	}
	if err := reader.Stop(t.Context()); err != nil {
		t.Fatal(err)
	}

	lake.drop(redefineDays[1]...)
	engine := serving(t, lake.ckpt, nil)
	mustCreate(t, engine, up)
	if result := mustUpdate(t, engine, "up", RunOptions{}); !result.Started {
		t.Error("the update did not start the pipeline")
	}
	sameAs(t, lake, upOnly, "bronze")
}

func upOnly(lake *lake) *dyn.Pipeline {
	up, _ := upDown(lake, memURL("unused"))
	return up
}
