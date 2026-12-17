package engine

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	dyn "github.com/uhstray-io/stream"
	"github.com/uhstray-io/stream/budget"
	"github.com/uhstray-io/stream/internal/crashfs"
	"github.com/uhstray-io/stream/plan"
	"github.com/uhstray-io/stream/storage"
	"github.com/uhstray-io/stream/typed"
	"github.com/uhstray-io/stream/typed/typedtest"
)

func mustReplace(t *testing.T, e *Engine, p Pipeline) {
	t.Helper()
	if err := e.Replace(t.Context(), p.Name(), p); err != nil {
		t.Fatal(err)
	}
}

// decisionsOf returns the decision of each table in the pipeline's status.
func decisionsOf(t *testing.T, e *Engine, name string) map[string]Decision {
	t.Helper()
	decisions := map[string]Decision{}
	for _, one := range statusOf(t, e, name).Tables {
		decisions[one.Name] = one.Decision
	}
	return decisions
}

// lone is a pipeline of its own folder that nothing else touches.
func lone(lake *lake) *dyn.Pipeline {
	pipeline := dyn.NewPipeline("lone", dyn.Storage(lake.storage))
	pipeline.StreamingTable("kept", pipeline.ReadFiles("raw", lake.landing, dyn.JSON))
	return pipeline
}

// TestReplaceUnderLoad swaps definitions while updates of the pipeline and
// of an unrelated one run without a pause and data keeps landing. After
// every swap the next update decides as a restart would, and at the end
// the tables equal a clean run of the last definition.
func TestReplaceUnderLoad(t *testing.T) {
	lake, other := newLake(t), newLake(t)
	lake.drop(`{"id":1,"amount":10}`, `{"id":2,"amount":3}`)
	other.drop(`{"id":1}`)

	// The decisions of each update, in order, as the engine emits them.
	var lock sync.Mutex
	var updates []map[string]Decision
	var active, overlap atomic.Int32
	watch := OnEvent(func(event Event) {
		if event.Pipeline != "tiers" {
			return
		}
		lock.Lock()
		defer lock.Unlock()
		switch event.Type {
		case EventRunStarted:
			if active.Add(1) > 1 {
				overlap.Add(1)
			}
			updates = append(updates, map[string]Decision{})
		case EventRunCompleted, EventRunFailed, EventRunStopped:
			active.Add(-1)
		case EventTableDecision:
			updates[len(updates)-1][event.Table] = event.Decision
		}
	})
	engine := serving(t, lake.ckpt, []Pipeline{tiers(lake, ""), lone(other)}, watch)
	mustUpdate(t, engine, "tiers", RunOptions{})
	mustUpdate(t, engine, "lone", RunOptions{})

	stop := make(chan struct{})
	var load sync.WaitGroup
	for _, name := range []string{"tiers", "tiers", "lone"} {
		load.Go(func() {
			for {
				select {
				case <-stop:
					return
				default:
				}
				if _, err := engine.RunPipeline(t.Context(), name, RunOptions{}); err != nil {
					t.Errorf("update %s: %v", name, err)
					return
				}
			}
		})
	}
	const swaps = 12
	edit := ""
	for round := range swaps {
		lake.drop(fmt.Sprintf(`{"id":%d,"amount":%d}`, 10+round, round))
		other.drop(fmt.Sprintf(`{"id":%d}`, 10+round))
		edit = fmt.Sprintf("amount > %d", round%4)
		mustReplace(t, engine, tiers(lake, edit))
		// This update starts after the swap, so each edit is computed once
		// before the next one replaces it.
		mustUpdate(t, engine, "tiers", RunOptions{})
	}
	close(stop)
	load.Wait()
	mustUpdate(t, engine, "tiers", RunOptions{})
	mustUpdate(t, engine, "lone", RunOptions{})

	if overlap.Load() != 0 {
		t.Errorf("%d updates of one pipeline overlapped", overlap.Load())
	}
	recomputes := 0
	for _, decisions := range updates[1:] {
		if decisions["bronze"] != DecisionUnchanged {
			t.Errorf("bronze was decided %q, want unchanged: its definition never was", decisions["bronze"])
		}
		switch decisions["silver"] {
		case DecisionRecompute:
			recomputes++
		case DecisionUnchanged:
		default:
			t.Errorf("silver was decided %q", decisions["silver"])
		}
	}
	if recomputes != swaps {
		t.Errorf("%d updates recomputed silver after %d swaps, want one for each", recomputes, swaps)
	}
	sameAs(t, lake, tiersAt(edit), "bronze", "silver")
	sameAs(t, other, lone, "kept")
	if status := statusOf(t, engine, "lone"); status.Retries != 0 || status.State != StateCompleted {
		t.Errorf("the unrelated pipeline: %+v", status)
	}
}

// TestReplaceDecides: the update after a swap decides what a new process
// with that definition would decide, for each kind of change.
func TestReplaceDecides(t *testing.T) {
	policy := dyn.RefreshPolicy(dyn.RefreshNewDataOnly)
	for _, test := range []struct {
		name   string
		next   func(*lake) *dyn.Pipeline
		silver Decision
		fails  string
	}{
		{name: "same", next: tiersAt(""), silver: DecisionUnchanged},
		{name: "filter", next: tiersAt("amount > 5"), silver: DecisionRecompute},
		{name: "policy", next: func(lake *lake) *dyn.Pipeline { return tiers(lake, "amount > 5", policy) }, silver: DecisionNewDataOnly},
		{name: "column", next: func(lake *lake) *dyn.Pipeline { return widerTiers(lake, "amount + 1") }, silver: DecisionRecompute},
		{name: "drop", next: func(lake *lake) *dyn.Pipeline {
			pipeline := dyn.NewPipeline("tiers", dyn.Storage(lake.storage))
			pipeline.StreamingTable("bronze", pipeline.ReadFiles("raw", lake.landing, dyn.JSON))
			pipeline.StreamingTable("silver", pipeline.ReadTable("bronze").Select("id"))
			return pipeline
		}, silver: DecisionBreaking, fails: "full refresh needed"},
	} {
		t.Run(test.name, func(t *testing.T) {
			decide := func(update func(*lake) (*Engine, error)) (*lake, map[string]Decision, error) {
				lake := newLake(t)
				lake.drop(redefineDays[0]...)
				engine, err := update(lake)
				return lake, decisionsOf(t, engine, "tiers"), err
			}
			first, swapped, err := decide(func(lake *lake) (*Engine, error) {
				engine := serving(t, lake.ckpt, []Pipeline{tiers(lake, "")})
				mustUpdate(t, engine, "tiers", RunOptions{})
				lake.drop(redefineDays[1]...)
				mustReplace(t, engine, test.next(lake))
				result, err := engine.RunPipeline(t.Context(), "tiers", RunOptions{})
				if !result.Started {
					t.Error("the update after the swap continued from memory")
				}
				return engine, err
			})
			again, restarted, restartErr := decide(func(lake *lake) (*Engine, error) {
				lake.mustRun(tiers(lake, ""))
				lake.drop(redefineDays[1]...)
				return lake.run(test.next(lake))
			})
			if !maps.Equal(swapped, restarted) || swapped["silver"] != test.silver || swapped["bronze"] != DecisionUnchanged {
				t.Errorf("after the swap %v, after a restart %v, want silver %s", swapped, restarted, test.silver)
			}
			for _, failure := range []error{err, restartErr} {
				if test.fails == "" && failure != nil || test.fails != "" && (failure == nil || !strings.Contains(failure.Error(), test.fails)) {
					t.Errorf("the update ended with %v, want %q", failure, test.fails)
				}
			}
			names := []string{"bronze", "silver"}
			if got, want := snap(t, first, names), snap(t, again, names); !sameTables(got, want) {
				t.Errorf("after the swap:%s\nafter a restart:%s", showTables(got), showTables(want))
			}
		})
	}
}

// TestReplaceKeepsTheOldDefinition: a definition that could not run is
// refused, and the pipeline goes on from memory as if nothing had happened.
func TestReplaceKeepsTheOldDefinition(t *testing.T) {
	lake := newLake(t)
	up, down := upDown(lake, memURL("down"))
	lake.drop(redefineDays[0]...)
	engine := serving(t, lake.ckpt, []Pipeline{up, down})
	mustUpdate(t, engine, "up", RunOptions{})
	mustUpdate(t, engine, "down", RunOptions{})
	before := statusOf(t, engine, "up")

	named := func(name string, build func(*dyn.Pipeline)) Pipeline {
		pipeline := dyn.NewPipeline(name, dyn.Storage(lake.storage))
		build(pipeline)
		return pipeline
	}
	var missing *dyn.Pipeline
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	for _, test := range []struct {
		name string
		ctx  context.Context
		on   string
		next Pipeline
		want string
		is   error
	}{
		{name: "nil", next: missing, want: "nil pipeline"},
		{name: "another name", next: named("upper", func(pipeline *dyn.Pipeline) {
			pipeline.StreamingTable("bronze", pipeline.ReadFiles("raw", lake.landing, dyn.JSON))
		}), want: `named "upper"`},
		{name: "unknown pipeline", on: "nope", next: named("nope", func(*dyn.Pipeline) {}), is: ErrUnknownPipeline},
		{name: "unknown column", next: named("up", func(pipeline *dyn.Pipeline) {
			pipeline.StreamingTable("bronze", pipeline.ReadFiles("raw", lake.landing, dyn.JSON).Select("amuont"))
		}), want: "amuont"},
		{name: "a table of another pipeline", next: named("up", func(pipeline *dyn.Pipeline) {
			pipeline.StreamingTable("bronze", pipeline.ReadFiles("raw", lake.landing, dyn.JSON), dyn.Location(statusOf(t, engine, "down").Tables[0].Location))
		}), want: "both stored at"},
		{name: "a cycle", next: named("up", func(pipeline *dyn.Pipeline) {
			pipeline.StreamingTable("bronze", pipeline.ReadTable(statusOf(t, engine, "down").Tables[0].Location))
		}), want: "cycle"},
		{name: "a typed definition", next: func() Pipeline {
			pipeline := typed.NewPipeline("up", typed.Storage(lake.storage))
			pipeline.StreamingTable("bronze", pipeline.Read(typedtest.NewSource[Item]("raw")))
			return pipeline
		}(), want: "typed definition cannot replace a dynamic one"},
		{name: "canceled", ctx: canceled, next: up, is: context.Canceled},
	} {
		ctx, on := test.ctx, test.on
		if ctx == nil {
			ctx = t.Context()
		}
		if on == "" {
			on = "up"
		}
		err := engine.Replace(ctx, on, test.next)
		if err == nil || !strings.Contains(err.Error(), test.want) || test.is != nil && !errors.Is(err, test.is) {
			t.Errorf("%s: %v, want %q %v", test.name, err, test.want, test.is)
		}
	}

	after := statusOf(t, engine, "up")
	if fmt.Sprintf("%+v", after.Tables) != fmt.Sprintf("%+v", before.Tables) || after.State != before.State {
		t.Errorf("status %+v, want %+v", after, before)
	}
	lake.drop(redefineDays[1]...)
	for _, name := range []string{"up", "down"} {
		if result := mustUpdate(t, engine, name, RunOptions{}); result.Started || result.Epochs != 1 {
			t.Errorf("%s after the refusals: %+v, want an epoch from memory", name, result)
		}
	}
}

// TestReplaceWaitsForTheTurns: Replace waits for the running update of a
// downstream pipeline, an unrelated one updates meanwhile, and a cancel
// or a stop of the engine ends the wait with the old definition in place.
func TestReplaceWaitsForTheTurns(t *testing.T) {
	lake, other := newLake(t), newLake(t)
	up, down := upDown(lake, memURL("down"))
	lake.drop(redefineDays[0]...)
	other.drop(`{"id":1}`)
	inside, release := make(chan struct{}), make(chan struct{})
	var armed atomic.Bool
	engine := serving(t, lake.ckpt, []Pipeline{up, down, lone(other)}, withHook(func(name string, point hookPoint, _ uint64) error {
		if name == "down" && point == hookAfterExec && armed.CompareAndSwap(true, false) {
			close(inside)
			<-release
		}
		return nil
	}))
	mustUpdate(t, engine, "up", RunOptions{})
	mustUpdate(t, engine, "lone", RunOptions{})
	armed.Store(true)
	var load sync.WaitGroup
	load.Go(func() { mustUpdate(t, engine, "down", RunOptions{}) })
	<-inside

	edited, _ := upDown(lake, "")
	edited.StreamingTable("extra", edited.ReadTable("bronze").Where("amount > 5"))
	renamed := dyn.NewPipeline("up", dyn.Storage(lake.storage))
	renamed.StreamingTable("copper", renamed.ReadFiles("raw", lake.landing, dyn.JSON))
	ctx, cancel := context.WithCancelCause(t.Context())
	gaveUp := errors.New("the editor was closed")
	waited := make(chan error, 1)
	go func() { waited <- engine.Replace(ctx, "up", edited) }()
	other.drop(`{"id":2}`)
	if result := mustUpdate(t, engine, "lone", RunOptions{}); result.Epochs != 1 {
		t.Errorf("the unrelated pipeline during the wait: %+v", result)
	}
	select {
	case err := <-waited:
		t.Fatalf("Replace returned %v while a downstream update ran", err)
	case <-time.After(50 * time.Millisecond):
	}
	cancel(gaveUp)
	if err := <-waited; !errors.Is(err, gaveUp) {
		t.Errorf("canceled: %v, want its cause", err)
	}
	if tables := statusOf(t, engine, "up").Tables; len(tables) != 1 {
		t.Errorf("after the cancel the pipeline has %d tables, want the old one", len(tables))
	}

	// A definition without the table the downstream reads waits as well.
	brief, cancelBrief := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancelBrief()
	if err := engine.Replace(brief, "up", renamed); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("without the table the running update reads: %v, want it to wait", err)
	}

	// The next one gets its turn when the update ends.
	go func() { waited <- engine.Replace(t.Context(), "up", edited) }()
	close(release)
	if err := <-waited; err != nil {
		t.Fatal(err)
	}
	load.Wait()
	mustUpdate(t, engine, "up", RunOptions{})
	if got := decisionsOf(t, engine, "up"); got["bronze"] != DecisionUnchanged || got["extra"] != DecisionRecompute {
		t.Errorf("decisions %v, want extra computed from history", got)
	}
	if err := engine.Stop(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := engine.Replace(t.Context(), "up", up); !errors.Is(err, ErrStopped) {
		t.Errorf("after Stop: %v, want ErrStopped", err)
	}
}

// TestStopEndsAReplaceThatWaits: Stop does not wait for a swap that waits
// for an update.
func TestStopEndsAReplaceThatWaits(t *testing.T) {
	lake := newLake(t)
	lake.drop(redefineDays[0]...)
	inside, release := make(chan struct{}), make(chan struct{})
	engine := serving(t, lake.ckpt, []Pipeline{tiers(lake, "")}, withHook(func(_ string, point hookPoint, _ uint64) error {
		if point == hookAfterExec {
			close(inside)
			<-release
		}
		return nil
	}))
	var load sync.WaitGroup
	load.Go(func() { engine.RunPipeline(t.Context(), "tiers", RunOptions{}) })
	<-inside
	waited := make(chan error, 1)
	go func() { waited <- engine.Replace(t.Context(), "tiers", tiers(lake, "amount > 5")) }()
	time.Sleep(50 * time.Millisecond)
	load.Go(func() {
		if err := engine.Stop(t.Context()); err != nil {
			t.Error(err)
		}
	})
	select {
	case err := <-waited:
		if !errors.Is(err, ErrStopped) {
			t.Errorf("Replace ended with %v, want ErrStopped", err)
		}
	case <-time.After(10 * time.Second):
		t.Error("Replace still waits after Stop")
	}
	close(release)
	load.Wait()
}

// TestReplaceAfterAFailedUpdate: the update after a swap fails with some
// tables committed. A further change, or the old definition again, gives
// exactly the rows of a clean run, in the same process.
func TestReplaceAfterAFailedUpdate(t *testing.T) {
	for _, test := range []struct{ crashed, next string }{
		{"", "amount > 5"},
		{"amount > 5", "amount > 8"},
		{"amount > 5", ""},
	} {
		for _, point := range []hookPoint{hookAfterOffsets, hookAfterExec, hookAfterTables, hookAfterState} {
			lake := newLake(t)
			var armed atomic.Bool
			engine := serving(t, lake.ckpt, []Pipeline{tiers(lake, "")}, withHook(func(_ string, reached hookPoint, _ uint64) error {
				if reached == point && armed.CompareAndSwap(true, false) {
					return permanent(errCrash)
				}
				return nil
			}))
			lake.drop(redefineDays[0]...)
			mustUpdate(t, engine, "tiers", RunOptions{})
			lake.drop(redefineDays[1]...)
			if test.crashed != "" {
				mustReplace(t, engine, tiers(lake, test.crashed))
			}
			armed.Store(true)
			if _, err := engine.RunPipeline(t.Context(), "tiers", RunOptions{}); !errors.Is(err, errCrash) {
				t.Fatalf("the update that should fail: %v", err)
			}
			mustReplace(t, engine, tiers(lake, test.next))
			mustUpdate(t, engine, "tiers", RunOptions{})
			sameAs(t, lake, tiersAt(test.next), "bronze", "silver")
			lake.drop(redefineDays[2]...)
			if result := mustUpdate(t, engine, "tiers", RunOptions{}); result.Started || result.Epochs != 1 {
				t.Errorf("the update after the recovery: %+v", result)
			}
			sameAs(t, lake, tiersAt(test.next), "bronze", "silver")
			if t.Failed() {
				t.Fatalf("crashed %q at %s, then %q", test.crashed, point, test.next)
			}
		}
	}
}

// lapse removes the dead engine's hold on the checkpoints, as time would.
func lapse(t *testing.T, image *crashfs.Store) {
	t.Helper()
	bucket, err := storage.Open(t.Context(), image.URL(""))
	if err != nil {
		t.Fatal(err)
	}
	for key := range image.Objects() {
		if strings.Contains(key, "/_lease/") {
			if err := bucket.Delete(t.Context(), key); err != nil {
				t.Fatal(err)
			}
		}
	}
}

// TestReplaceCrashReplaysTheRecompute cuts the recompute after a swap at
// every write. A new process with the new definition must replay that
// recompute, under the same epoch, and end with the rows of a clean run.
func TestReplaceCrashReplaysTheRecompute(t *testing.T) {
	names := []string{"bronze", "silver"}
	record := crashfs.New()
	lake := crashLake(t, record, 0)
	lake.landing = memURL("landing") // keep the source's fingerprint: see acid_redefine_test.go
	engine := serving(t, lake.ckpt, []Pipeline{tiers(lake, "")})
	lake.drop(redefineDays[0]...)
	mustUpdate(t, engine, "tiers", RunOptions{})
	before := snap(t, lake, names)
	lake.drop(redefineDays[1]...)
	edited := tiers(lake, "amount > 5")
	mark := record.Mark()
	mustReplace(t, engine, edited)
	if wrote := record.Len() - mark; wrote != 0 {
		t.Errorf("Replace wrote %d objects, want none:\n%s", wrote, record.Trace(mark, record.Len()))
	}
	mustUpdate(t, engine, "tiers", RunOptions{})
	after := snap(t, lake, names)
	sameAs(t, lake, tiersAt("amount > 5"), names...)

	replayed := 0
	for at := mark; at <= record.Len(); at++ {
		for _, model := range []crashfs.Model{crashfs.Kill, crashfs.PowerLoss} {
			image := record.Image(at, model, false)
			lapse(t, image)
			crashed := crashLake(t, image, lake.files)
			crashed.landing = lake.landing
			checkpoint, err := ReadCheckpoint(t.Context(), crashed.ckpt, "tiers")
			if err != nil {
				t.Fatal(err)
			}
			for name, rows := range snap(t, crashed, names) {
				if !maps.Equal(rows, before[name]) && !maps.Equal(rows, after[name]) {
					t.Fatalf("at %d %s: %s is a mix: %v", at-mark, model, name, sorted(rows))
				}
			}
			second := crashed.mustRun(tiers(crashed, "amount > 5"))
			if got := snap(t, crashed, names); !sameTables(got, after) {
				t.Fatalf("at %d %s: %s\nwant:%s", at-mark, model, showTables(got), showTables(after))
			}
			if epoch := committedEpoch(t, crashed, "tiers"); epoch != 2 {
				t.Errorf("at %d %s: recovered in epoch %d, want 2", at-mark, model, epoch)
			}
			if !checkpoint.Pending {
				continue
			}
			replayed++
			if !checkpoint.PendingRecompute || lastCommit(t, crashed.ckpt, "tiers").Cause != CauseRecompute {
				t.Errorf("at %d %s: the planned recompute was not replayed as one", at-mark, model)
			}
			if !hasEvent(t, crashed.ckpt, "tiers", func(event Event) bool {
				return event.Type == EventRecovered && strings.Contains(event.Message, "recompute epoch 2 was planned but not committed: replaying it")
			}) {
				t.Errorf("at %d %s: no recovery that replays the recompute", at-mark, model)
			}
			if got := decisionsOf(t, second, "tiers"); got["silver"] != DecisionRecompute || got["bronze"] != DecisionUnchanged {
				t.Errorf("at %d %s: decisions %v", at-mark, model, got)
			}
		}
	}
	if replayed == 0 {
		t.Fatal("no crash left the recompute planned; nothing was tested")
	}
}

// TestReplaceChangesDependencies: a definition that reads another
// pipeline's table depends on it from the swap on, and one that stops
// reading it does not.
func TestReplaceChangesDependencies(t *testing.T) {
	lake := newLake(t)
	downStorage := memURL("down")
	up, reads := upDown(lake, downStorage)
	alone := dyn.NewPipeline("down", dyn.Storage(downStorage))
	alone.MaterializedView("silver", alone.ReadFiles("raw", lake.landing, dyn.JSON).Select("id"))
	lake.drop(redefineDays[0]...)
	var fail atomic.Bool
	engine := serving(t, lake.ckpt, []Pipeline{alone, up}, withHook(func(name string, point hookPoint, _ uint64) error {
		if name == "up" && point == hookRefreshAfterSinks && fail.Load() {
			return permanent(errCrash)
		}
		return nil
	}))
	mustUpdate(t, engine, "up", RunOptions{})
	mustUpdate(t, engine, "down", RunOptions{})
	mustReplace(t, engine, reads)
	if got := statusOf(t, engine, "down").Upstreams; len(got) != 1 || got[0] != "up" {
		t.Errorf("upstreams %v, want up", got)
	}
	mustUpdate(t, engine, "down", RunOptions{})

	// The cascade of a full refresh follows the new definition.
	fail.Store(true)
	if _, err := engine.RunPipeline(t.Context(), "up", RunOptions{FullRefresh: true}); !errors.Is(err, errCrash) {
		t.Fatal(err)
	}
	if _, err := engine.RunPipeline(t.Context(), "down", RunOptions{}); !errors.Is(err, ErrUpstreamRefreshPending) {
		t.Fatalf("down while up's refresh is due: %v", err)
	}
	mustReplace(t, engine, alone)
	if got := statusOf(t, engine, "down").Upstreams; len(got) != 0 {
		t.Errorf("upstreams %v, want none", got)
	}
	mustUpdate(t, engine, "down", RunOptions{})
	fail.Store(false)
	mustUpdate(t, engine, "up", RunOptions{})
	got, _ := readRows(t, plan.TableLocation(downStorage, "silver"))
	if want := map[string]int64{"id=1:int": 1, "id=2:int": 1}; !maps.Equal(got, want) {
		t.Errorf("silver %v, want %v", got, want)
	}
}

// TestReplaceBeforeTheUpstreamCommits: a downstream pipeline compiled
// against the schema its upstream had compiled, because the upstream's
// first update failed. The upstream changes before it ever commits, and the
// downstream must follow the new schema.
func TestReplaceBeforeTheUpstreamCommits(t *testing.T) {
	lake := newLake(t)
	downStorage := memURL("down")
	define := func(column string) *dyn.Pipeline {
		pipeline := dyn.NewPipeline("up", dyn.Storage(lake.storage))
		pipeline.StreamingTable("bronze", pipeline.ReadFiles("raw", lake.landing, dyn.JSON).SelectExpr("id", column))
		return pipeline
	}
	down := dyn.NewPipeline("down", dyn.Storage(downStorage))
	down.MaterializedView("silver", down.ReadTable(plan.TableLocation(lake.storage, "bronze")).Select("*"))
	lake.drop(`{"id":1,"amount":10}`)
	var fail atomic.Bool
	fail.Store(true)
	engine := serving(t, lake.ckpt, []Pipeline{define("1 AS first"), down}, withHook(func(name string, point hookPoint, _ uint64) error {
		if name == "up" && point == hookAfterExec && fail.Load() {
			return permanent(errCrash)
		}
		return nil
	}))
	if _, err := engine.RunPipeline(t.Context(), "up", RunOptions{}); !errors.Is(err, errCrash) {
		t.Fatal(err)
	}
	mustUpdate(t, engine, "down", RunOptions{})
	bronze := plan.TableLocation(lake.storage, "bronze")
	known := engine.hint(bronze)
	if known == nil {
		t.Fatalf("the upstream left no schema; nothing was tested")
	}
	if _, found := known.Index("first"); !found {
		t.Fatalf("the downstream compiled against %v, want the upstream's schema; nothing was tested", known)
	}
	mustReplace(t, engine, define("amount AS second"))
	if known := engine.hint(bronze); known != nil {
		t.Errorf("a new downstream would compile against %v, which no definition has", known)
	}
	if result := mustUpdate(t, engine, "down", RunOptions{}); !result.Started {
		t.Error("the downstream kept the graph it compiled for the old schema")
	}
	fail.Store(false)
	mustUpdate(t, engine, "up", RunOptions{})
	mustUpdate(t, engine, "down", RunOptions{})
	got, _ := readRows(t, plan.TableLocation(downStorage, "silver"))
	if want := map[string]int64{"id=1:int second=10:int": 1}; !maps.Equal(got, want) {
		t.Errorf("silver %v, want %v", got, want)
	}
}

// TestReplaceAtOnce: two swaps that are each fine alone, checked while both
// wait for a turn. Together they make a cycle, so the second is checked
// again and refused.
func TestReplaceAtOnce(t *testing.T) {
	lake := newLake(t)
	lake.drop(redefineDays[0]...)
	define := func(name, reads string) *dyn.Pipeline {
		pipeline := dyn.NewPipeline(name, dyn.Storage(lake.storage))
		input := pipeline.ReadFiles("raw", lake.landing, dyn.JSON)
		if reads != "" {
			input = pipeline.ReadTable(plan.TableLocation(lake.storage, "of_"+reads))
		}
		pipeline.MaterializedView("of_"+name, input.Select("id", "amount"))
		return pipeline
	}
	var inside sync.WaitGroup
	inside.Add(2)
	release := make(chan struct{})
	engine := serving(t, lake.ckpt, []Pipeline{define("one", ""), define("two", "")}, withHook(func(_ string, point hookPoint, _ uint64) error {
		if point == hookAfterExec {
			inside.Done()
			<-release
		}
		return nil
	}))
	var load sync.WaitGroup
	for _, name := range []string{"one", "two"} {
		load.Go(func() { mustUpdate(t, engine, name, RunOptions{}) })
	}
	inside.Wait()
	ended := make(chan error, 2)
	go func() { ended <- engine.Replace(t.Context(), "one", define("one", "two")) }()
	go func() { ended <- engine.Replace(t.Context(), "two", define("two", "one")) }()
	time.Sleep(50 * time.Millisecond) // both wait now; if not, the test still holds
	close(release)
	first, second := <-ended, <-ended
	load.Wait()
	if first == nil {
		first, second = second, first
	}
	if second != nil || first == nil || !strings.Contains(first.Error(), "cycle") {
		t.Errorf("the swaps ended with %v and %v, want one refused for a cycle", first, second)
	}
}

// TestReplaceChangesWhatAnUpdateWaitsFor: an update is about to take its
// turn when its pipeline gets an upstream whose full refresh is due. It
// must see that, and not read tables that are about to be dropped.
func TestReplaceChangesWhatAnUpdateWaitsFor(t *testing.T) {
	lake := newLake(t)
	downStorage := memURL("down")
	up, reads := upDown(lake, downStorage)
	alone := dyn.NewPipeline("down", dyn.Storage(downStorage))
	alone.MaterializedView("silver", alone.ReadFiles("raw", lake.landing, dyn.JSON).Select("id"))
	lake.drop(redefineDays[0]...)
	var armed atomic.Bool
	var engine *Engine
	engine = serving(t, lake.ckpt, []Pipeline{up, alone}, withHook(func(name string, point hookPoint, _ uint64) error {
		switch {
		case name == "up" && point == hookRefreshAfterSinks:
			return permanent(errCrash)
		case name == "down" && point == hookBeforeTurn && armed.CompareAndSwap(true, false):
			return engine.Replace(t.Context(), "down", reads)
		}
		return nil
	}))
	mustUpdate(t, engine, "up", RunOptions{})
	mustUpdate(t, engine, "down", RunOptions{})
	if _, err := engine.RunPipeline(t.Context(), "up", RunOptions{FullRefresh: true}); !errors.Is(err, errCrash) {
		t.Fatal(err)
	}
	armed.Store(true)
	if _, err := engine.RunPipeline(t.Context(), "down", RunOptions{}); !errors.Is(err, ErrUpstreamRefreshPending) {
		t.Errorf("the update ended with %v, want ErrUpstreamRefreshPending", err)
	}
}

// TestReplaceWidensARefresh: a full refresh is about to take its turns when
// a pipeline becomes downstream of it and starts an update. The refresh has
// to wait for that update, because it drops the table the update reads.
func TestReplaceWidensARefresh(t *testing.T) {
	lake := newLake(t)
	downStorage := memURL("down")
	up, reads := upDown(lake, downStorage)
	alone := dyn.NewPipeline("down", dyn.Storage(downStorage))
	alone.MaterializedView("silver", alone.ReadFiles("raw", lake.landing, dyn.JSON).Select("id"))
	lake.drop(redefineDays[0]...)
	var refreshing, updating atomic.Bool
	inside, release := make(chan struct{}), make(chan struct{})
	var load sync.WaitGroup
	var engine *Engine
	engine = serving(t, lake.ckpt, []Pipeline{up, alone}, withHook(func(name string, point hookPoint, _ uint64) error {
		switch {
		case name == "up" && point == hookBeforeTurn && refreshing.CompareAndSwap(true, false):
			if err := engine.Replace(t.Context(), "down", reads); err != nil {
				return err
			}
			updating.Store(true)
			load.Go(func() { mustUpdate(t, engine, "down", RunOptions{}) })
			<-inside
		case name == "down" && point == hookAfterExec && updating.CompareAndSwap(true, false):
			close(inside)
			<-release
		}
		return nil
	}))
	mustUpdate(t, engine, "up", RunOptions{})
	mustUpdate(t, engine, "down", RunOptions{})
	refreshing.Store(true)
	ended := make(chan struct{})
	load.Go(func() {
		defer close(ended)
		mustUpdate(t, engine, "up", RunOptions{FullRefresh: true})
	})
	select {
	case <-ended:
		t.Error("the refresh dropped the table while a downstream update read it")
	case <-time.After(100 * time.Millisecond):
	}
	close(release)
	load.Wait()
}

// TestReplaceWaitsForANewUpstream: the check of a definition reads the
// tables of its upstreams, so it waits for an update that may drop them.
func TestReplaceWaitsForANewUpstream(t *testing.T) {
	lake := newLake(t)
	downStorage := memURL("down")
	up, reads := upDown(lake, downStorage)
	alone := dyn.NewPipeline("down", dyn.Storage(downStorage))
	alone.MaterializedView("silver", alone.ReadFiles("raw", lake.landing, dyn.JSON).Select("id"))
	lake.drop(redefineDays[0]...)
	var armed atomic.Bool
	inside, release := make(chan struct{}), make(chan struct{})
	engine := serving(t, lake.ckpt, []Pipeline{up, alone}, withHook(func(name string, point hookPoint, _ uint64) error {
		if name == "up" && point == hookRefreshAfterSinks && armed.Load() {
			close(inside)
			<-release
		}
		return nil
	}))
	mustUpdate(t, engine, "up", RunOptions{})
	mustUpdate(t, engine, "down", RunOptions{})
	armed.Store(true)
	var load sync.WaitGroup
	load.Go(func() { mustUpdate(t, engine, "up", RunOptions{FullRefresh: true}) })
	<-inside
	brief, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	if err := engine.Replace(brief, "down", reads); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("during the upstream's refresh: %v, want it to wait", err)
	}
	close(release)
	load.Wait()
	mustReplace(t, engine, reads)
	mustUpdate(t, engine, "down", RunOptions{})
}

// TestReplaceDuringARefreshThatIsDue: a full refresh has been accepted and
// has not finished. A definition with a sink that cannot take part in it is
// refused; another one is taken, and the refresh then runs under it.
func TestReplaceDuringARefreshThatIsDue(t *testing.T) {
	lake := memURL("s")
	items := typedtest.NewSource[Item]("items")
	items.Insert(Item{SKU: "a", Qty: 1})
	define := func(opts ...typed.Option) *typed.Pipeline {
		pipeline := typed.NewPipeline("shop", typed.Storage(lake))
		pipeline.StreamingTable("sold", pipeline.Read[Item](items), opts...)
		return pipeline
	}
	var fail atomic.Bool
	engine := serving(t, memURL("ckpt"), []Pipeline{define()}, withHook(func(_ string, point hookPoint, _ uint64) error {
		if point == hookRefreshAfterSinks && fail.Load() {
			return permanent(errCrash)
		}
		return nil
	}))
	mustUpdate(t, engine, "shop", RunOptions{})
	fail.Store(true)
	if _, err := engine.RunPipeline(t.Context(), "shop", RunOptions{FullRefresh: true}); !errors.Is(err, errCrash) {
		t.Fatal(err)
	}
	fail.Store(false)
	plain := define(typed.ExportTo[Item](recordingSink[Item]{name: "plain", log: &orderLog{}}))
	if err := engine.Replace(t.Context(), "shop", plain); err == nil || !strings.Contains(err.Error(), "sink plain cannot be reset") {
		t.Errorf("a sink that cannot be reset: %v", err)
	}
	mustReplace(t, engine, define())
	refreshes := func() int {
		return countEvents(t, engine.cfg.checkpoints, "shop", func(event Event) bool { return event.Type == EventFullRefresh })
	}
	before := refreshes()
	mustUpdate(t, engine, "shop", RunOptions{})
	if ran := refreshes() - before; ran != 1 {
		t.Errorf("the update after the swap ran %d full refreshes, want the one that was due", ran)
	}
	mustReplace(t, engine, plain) // no refresh is due any more
}

// TestReplaceThatOnlyCompilesFromNothing: a by-name union starts with the
// columns that are stored, so a new column type does not compile on top of
// them. The swap is taken, because a full refresh can run it.
func TestReplaceThatOnlyCompilesFromNothing(t *testing.T) {
	lake := newLake(t)
	lake.drop(redefineDays[0]...)
	define := func(amount string) *dyn.Pipeline {
		pipeline := dyn.NewPipeline("flows", dyn.Storage(lake.storage))
		input := pipeline.ReadFiles("raw", lake.landing, dyn.JSON).SelectExpr("id", amount+" AS amount")
		pipeline.StreamingTable("both", input.Where("id < 2"))
		pipeline.AppendFlow("both", input.Where("id >= 2"))
		return pipeline
	}
	engine := serving(t, lake.ckpt, []Pipeline{define("amount")})
	mustUpdate(t, engine, "flows", RunOptions{})
	mustReplace(t, engine, define("CAST(amount AS STRING)"))
	if _, err := engine.RunPipeline(t.Context(), "flows", RunOptions{}); err == nil {
		t.Error("the update kept the rows of the old column type")
	}
	mustUpdate(t, engine, "flows", RunOptions{FullRefresh: true})
	got, _ := lake.rows("both")
	if want := map[string]int64{"id=1:int amount=10:string": 1, "id=2:int amount=3:string": 1}; !maps.Equal(got, want) {
		t.Errorf("both %v, want %v", got, want)
	}
}

// TestReplaceBudget: a budget that the definition declares follows it.
func TestReplaceBudget(t *testing.T) {
	lake := newLake(t)
	lake.drop(redefineDays[0]...)
	limited := func(rows float64) *dyn.Pipeline {
		pipeline := dyn.NewPipeline("lone", dyn.Storage(lake.storage),
			dyn.Budget(budget.Declare(budget.RowsPerEpoch, rows, budget.Warn)))
		pipeline.StreamingTable("kept", pipeline.ReadFiles("raw", lake.landing, dyn.JSON))
		return pipeline
	}
	engine := serving(t, lake.ckpt, []Pipeline{limited(100)})
	mustUpdate(t, engine, "lone", RunOptions{})
	var watching sync.WaitGroup
	watching.Go(func() { // a dashboard reads the budget during the swap
		for range 100 {
			engine.BudgetStatus("lone")
		}
	})
	mustReplace(t, engine, limited(7))
	watching.Wait()
	lake.drop(redefineDays[1]...)
	mustUpdate(t, engine, "lone", RunOptions{})
	if status := engine.BudgetStatus("lone"); len(status) != 1 || status[0].Limit != 7 {
		t.Errorf("budget %+v, want the limit of the new definition", status)
	}
}

// TestReplaceAndRefreshDoNotDeadlock runs swaps that turn a dependency
// round, full refreshes and updates against each other.
func TestReplaceAndRefreshDoNotDeadlock(t *testing.T) {
	lake := newLake(t)
	lake.drop(redefineDays[0]...)
	names := []string{"first", "second", "third"}
	// define gives a pipeline that reads the landing folder, or the table
	// of another pipeline.
	define := func(name, reads string) *dyn.Pipeline {
		pipeline := dyn.NewPipeline(name, dyn.Storage(lake.storage))
		input := pipeline.ReadFiles("raw", lake.landing, dyn.JSON)
		if reads != "" {
			input = pipeline.ReadTable(plan.TableLocation(lake.storage, "of_"+reads))
		}
		pipeline.MaterializedView("of_"+name, input.Select("id", "amount"))
		return pipeline
	}
	var defs []Pipeline
	for _, name := range names {
		defs = append(defs, define(name, ""))
	}
	engine := serving(t, lake.ckpt, defs)
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	var load sync.WaitGroup
	var swapped atomic.Int32
	for index, name := range names {
		load.Go(func() {
			for round := range 15 {
				reads := ""
				if round%3 != 0 {
					reads = names[(index+round%3)%len(names)]
				}
				err := engine.Replace(ctx, name, define(name, reads))
				switch {
				case err == nil:
					swapped.Add(1)
				case !strings.Contains(err.Error(), "cycle"):
					t.Errorf("replace %s: %v", name, err)
				}
			}
		})
		load.Go(func() {
			for round := range 15 {
				_, err := engine.RunPipeline(ctx, name, RunOptions{FullRefresh: round%2 == 0})
				if err != nil && errors.Is(err, context.DeadlineExceeded) {
					t.Errorf("update %s: %v", name, err)
				}
			}
		})
	}
	load.Wait()
	if ctx.Err() != nil {
		t.Fatal("the updates and the swaps waited for each other")
	}
	if swapped.Load() == 0 {
		t.Fatal("no swap was accepted; nothing was tested")
	}
	for _, name := range names {
		mustReplace(t, engine, define(name, ""))
	}
	for _, name := range names {
		mustUpdate(t, engine, name, RunOptions{FullRefresh: true})
		rows, _ := lake.rows("of_" + name)
		if want := map[string]int64{"id=1:int amount=10:int": 1, "id=2:int amount=3:int": 1}; !maps.Equal(rows, want) {
			t.Errorf("of_%s = %v, want %v", name, rows, want)
		}
	}
}
