package engine

import (
	"context"
	"errors"
	"maps"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	dyn "github.com/uhstray-io/stream"
	"github.com/uhstray-io/stream/plan"
	"github.com/uhstray-io/stream/typed/typedtest"
)

// upDown is two pipelines: up stores bronze from the landing files, and
// down reads bronze into silver.
func upDown(l *lake, downStorage string) (up, down *dyn.Pipeline) {
	up = dyn.NewPipeline("up", dyn.Storage(l.storage))
	up.StreamingTable("bronze", up.ReadFiles("raw", l.landing, dyn.JSON))
	down = dyn.NewPipeline("down", dyn.Storage(downStorage))
	down.MaterializedView("silver", down.ReadTable(plan.TableLocation(l.storage, "bronze")).Select("id"))
	return up, down
}

// serving returns an engine with the pipelines added, for RunPipeline, and
// stops it when the test ends.
func serving(t *testing.T, ckpt string, ps []Pipeline, opts ...Option) *Engine {
	t.Helper()
	e := New(testOpts(ckpt, opts...)...)
	for _, p := range ps {
		if err := e.Add(p, Triggered()); err != nil {
			t.Fatal(err)
		}
	}
	t.Cleanup(func() {
		if err := e.Stop(context.Background()); err != nil {
			t.Errorf("stop: %v", err)
		}
	})
	return e
}

func mustUpdate(t *testing.T, e *Engine, name string, opts RunOptions) UpdateResult {
	t.Helper()
	res, err := e.RunPipeline(t.Context(), name, opts)
	if err != nil {
		t.Fatalf("update %s: %v", name, err)
	}
	return res
}

// TestRunPipelineKeepsState: the first update compiles the pipeline and
// loads its state; later updates continue from memory and read only the
// new files.
func TestRunPipelineKeepsState(t *testing.T) {
	l := newLake(t)
	l.landing = countingURL("landing")
	l.drop(`{"id":1,"amount":10}`, `{"id":2,"amount":3}`)
	e := serving(t, l.ckpt, []Pipeline{tiers(l, "")})

	res := mustUpdate(t, e, "tiers", RunOptions{Cause: "manual"})
	if !res.Started || res.State != StateCompleted || res.Epochs != 1 || res.FirstEpoch != 1 || res.LastEpoch != 1 || res.Rows == 0 {
		t.Errorf("first update %+v", res)
	}
	opened(l)
	l.drop(`{"id":3,"amount":4}`)
	res = mustUpdate(t, e, "tiers", RunOptions{Cause: "schedule"})
	if res.Started || res.State != StateCompleted || res.Epochs != 1 || res.FirstEpoch != 2 {
		t.Errorf("second update %+v: want one epoch from memory", res)
	}
	if n := opened(l); n["day-001.json"] != 0 || n["day-002.json"] == 0 {
		t.Errorf("second update opened %v, want only the new file", n)
	}
	res = mustUpdate(t, e, "tiers", RunOptions{})
	if res.Epochs != 0 || res.State != StateCompleted {
		t.Errorf("update with no new data %+v", res)
	}
	st := statusOf(t, e, "tiers")
	if st.Updates != 3 || st.LastUpdate == nil || st.LastUpdate.Epochs != 0 || st.LastEpoch != 2 {
		t.Errorf("status %+v", st)
	}
	if !hasEvent(t, l.ckpt, "tiers", func(ev Event) bool { return ev.Type == EventRunStarted && ev.Cause == "schedule" }) {
		t.Error("no run_started event with the cause")
	}
	sameAs(t, l, tiersAt(""), "bronze", "silver")

	// A new engine (a new process) continues from the checkpoints, once
	// the old one has stopped and let go of them.
	if err := e.Stop(t.Context()); err != nil {
		t.Fatal(err)
	}
	l.drop(`{"id":4,"amount":5}`)
	e2 := serving(t, l.ckpt, []Pipeline{tiers(l, "")})
	if res := mustUpdate(t, e2, "tiers", RunOptions{}); !res.Started || res.FirstEpoch != 3 {
		t.Errorf("update of a new engine %+v", res)
	}
	sameAs(t, l, tiersAt(""), "bronze", "silver")
	if err := e2.Run(t.Context()); err == nil {
		t.Error("Run of an engine that runs updates: no error")
	}
	if err := e2.Add(medallion(l, ""), Triggered()); err == nil {
		t.Error("Add to an engine that runs updates: no error")
	}
	if _, err := e2.RunPipeline(t.Context(), "nope", RunOptions{}); !errors.Is(err, ErrUnknownPipeline) {
		t.Errorf("unknown pipeline: %v", err)
	}
}

// TestRunPipelineSamePipelineSerialised: two updates of one pipeline at the
// same time run one after the other.
func TestRunPipelineSamePipelineSerialised(t *testing.T) {
	l := newLake(t)
	l.drop(`{"id":1,"amount":10}`)
	var active, overlap atomic.Int32
	watch := OnEvent(func(ev Event) {
		switch ev.Type {
		case EventRunStarted:
			if active.Add(1) > 1 {
				overlap.Add(1)
			}
		case EventRunCompleted, EventRunFailed, EventRunStopped:
			active.Add(-1)
		}
	})
	slow := withHook(func(_ string, p hookPoint, _ uint64) error {
		if p == hookAfterExec {
			time.Sleep(20 * time.Millisecond)
		}
		return nil
	})
	e := serving(t, l.ckpt, []Pipeline{tiers(l, "")}, watch, slow)
	var wg sync.WaitGroup
	results := make([]UpdateResult, 4)
	for i := range results {
		l.drop(`{"id":9,"amount":1}`) // new data for some of the updates
		wg.Go(func() { results[i] = mustUpdate(t, e, "tiers", RunOptions{}) })
	}
	wg.Wait()
	if overlap.Load() != 0 {
		t.Errorf("%d updates of one pipeline overlapped", overlap.Load())
	}
	var epochs int64
	for _, r := range results {
		epochs += r.Epochs
	}
	if st := statusOf(t, e, "tiers"); st.Updates != 4 || int64(st.LastEpoch) != epochs {
		t.Errorf("4 updates committed %d epochs; status %+v", epochs, st)
	}
	sameAs(t, l, tiersAt(""), "bronze", "silver")
}

// TestRunPipelineConcurrent: updates of independent pipelines run at the
// same time. Each holds its epoch until the other one reached the same
// point, which would never happen if they ran one after the other.
func TestRunPipelineConcurrent(t *testing.T) {
	a, b := newLake(t), newLake(t)
	b.ckpt = a.ckpt
	a.drop(`{"id":1,"amount":10}`)
	b.drop(`{"id":2,"amount":3}`)
	pa := tiers(a, "")
	pb := dyn.NewPipeline("other", dyn.Storage(b.storage))
	pb.StreamingTable("bronze", pb.ReadFiles("raw", b.landing, dyn.JSON))
	reached := map[string]chan struct{}{"tiers": make(chan struct{}), "other": make(chan struct{})}
	meet := withHook(func(p string, point hookPoint, _ uint64) error {
		if point != hookAfterExec {
			return nil
		}
		close(reached[p])
		other := map[string]string{"tiers": "other", "other": "tiers"}[p]
		select {
		case <-reached[other]:
			return nil
		case <-time.After(5 * time.Second):
			return permanent(errors.New("the other pipeline did not run at the same time"))
		}
	})
	e := serving(t, a.ckpt, []Pipeline{pa, pb}, meet)
	var wg sync.WaitGroup
	for _, name := range []string{"tiers", "other"} {
		wg.Go(func() { mustUpdate(t, e, name, RunOptions{}) })
	}
	wg.Wait()
}

// TestRunPipelineWaitsForUpstream: an update of a downstream pipeline waits
// for the running update of its upstream, and then reads what it
// committed.
func TestRunPipelineWaitsForUpstream(t *testing.T) {
	l := newLake(t)
	downStorage := memURL("down")
	up, down := upDown(l, downStorage)
	l.drop(`{"id":1,"amount":10}`)
	release := make(chan struct{})
	var held atomic.Bool
	hold := withHook(func(p string, point hookPoint, _ uint64) error {
		if p == "up" && point == hookAfterExec && held.CompareAndSwap(false, true) {
			<-release
		}
		return nil
	})
	var downStarted atomic.Bool
	watch := OnEvent(func(ev Event) {
		if ev.Pipeline == "down" && ev.Type == EventRunStarted {
			downStarted.Store(true)
		}
	})
	e := serving(t, l.ckpt, []Pipeline{up, down}, hold, watch)
	upDone := make(chan UpdateResult)
	go func() {
		res, _ := e.RunPipeline(context.Background(), "up", RunOptions{})
		upDone <- res
	}()
	for statusOf(t, e, "up").State != StateRunning {
		time.Sleep(time.Millisecond)
	}
	downDone := make(chan UpdateResult)
	go func() {
		res, _ := e.RunPipeline(context.Background(), "down", RunOptions{})
		downDone <- res
	}()
	time.Sleep(50 * time.Millisecond)
	if downStarted.Load() {
		t.Error("down started while its upstream's update ran")
	}
	close(release)
	<-upDone
	if res := <-downDone; res.State != StateCompleted || res.Epochs != 1 {
		t.Errorf("down %+v", res)
	}
	got, _ := readRows(t, plan.TableLocation(downStorage, "silver"))
	if want := map[string]int64{"id=1:int": 1}; !maps.Equal(got, want) {
		t.Errorf("silver %v, want %v", got, want)
	}
}

// TestRunPipelineCancel: a cancel during the commit of an epoch lets it
// finish; a cancel before the commit leaves the epoch planned, and the next
// update replays it. Either way the tables are exact.
func TestRunPipelineCancel(t *testing.T) {
	for _, point := range []hookPoint{hookAfterExec, hookAfterTables, hookAfterNodes} {
		t.Run(string(point), func(t *testing.T) {
			l := newLake(t)
			l.drop(`{"id":1,"amount":10}`)
			ctx, cancel := context.WithCancel(t.Context())
			once := withHook(func(_ string, p hookPoint, epoch uint64) error {
				if p == point && epoch == 2 {
					cancel()
				}
				return nil
			})
			e := serving(t, l.ckpt, []Pipeline{tiers(l, "")}, once)
			mustUpdate(t, e, "tiers", RunOptions{})
			l.drop(`{"id":2,"amount":3}`)
			res, err := e.RunPipeline(ctx, "tiers", RunOptions{})
			if !errors.Is(err, context.Canceled) || res.State != StateStopped {
				t.Fatalf("canceled update: %+v, %v", res, err)
			}
			cp, err := ReadCheckpoint(t.Context(), l.ckpt, "tiers")
			if err != nil {
				t.Fatal(err)
			}
			committed := point != hookAfterExec
			if (cp.Epoch == 2) != committed || cp.Pending == committed {
				t.Errorf("after a cancel at %s: %+v; want epoch 2 committed: %v", point, cp, committed)
			}
			res = mustUpdate(t, e, "tiers", RunOptions{})
			if !res.Started || res.Epochs != map[bool]int64{true: 0, false: 1}[committed] {
				t.Errorf("update after the cancel %+v", res)
			}
			sameAs(t, l, tiersAt(""), "bronze", "silver")
		})
	}
}

// TestRunPipelineStop: Stop waits for the epoch being committed, and then
// RunPipeline returns ErrStopped.
func TestRunPipelineStop(t *testing.T) {
	l := newLake(t)
	l.drop(`{"id":1,"amount":10}`)
	inCommit := make(chan struct{})
	var commitDone atomic.Bool
	var e *Engine
	slow := withHook(func(_ string, p hookPoint, _ uint64) error {
		if p == hookAfterTables {
			close(inCommit)
			time.Sleep(50 * time.Millisecond)
			commitDone.Store(true)
		}
		return nil
	})
	e = New(testOpts(l.ckpt, slow)...)
	if err := e.Add(tiers(l, ""), Triggered()); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		_, err := e.RunPipeline(context.Background(), "tiers", RunOptions{})
		done <- err
	}()
	<-inCommit
	if err := e.Stop(t.Context()); err != nil {
		t.Fatalf("stop: %v", err)
	}
	// Stop waits for the epoch being committed, so the hook that commit
	// runs has finished. Whether the goroutine around RunPipeline has been
	// scheduled since is up to the machine, so wait for it rather than
	// look once.
	if !commitDone.Load() {
		t.Error("Stop returned while the epoch was still being committed")
	}
	select {
	case err := <-done:
		if !errors.Is(err, ErrStopped) {
			t.Errorf("stopped update: %v, want ErrStopped", err)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("the update did not return after Stop")
	}
	if cp, _ := ReadCheckpoint(t.Context(), l.ckpt, "tiers"); cp.Epoch != 1 || cp.Pending {
		t.Errorf("after Stop: %+v, want epoch 1 committed", cp)
	}
	if _, err := e.RunPipeline(t.Context(), "tiers", RunOptions{}); !errors.Is(err, ErrStopped) {
		t.Errorf("RunPipeline after Stop: %v", err)
	}
}

// TestRunPipelineFullRefresh: a full refresh of an upstream refreshes the
// downstream at its next update. A downstream whose upstream has a refresh
// pending does not run.
func TestRunPipelineFullRefresh(t *testing.T) {
	l := newLake(t)
	downStorage := memURL("down")
	up, down := upDown(l, downStorage)
	l.drop(`{"id":1,"amount":10}`, `{"id":2,"amount":3}`)
	var crash atomic.Bool
	hook := withHook(func(p string, point hookPoint, _ uint64) error {
		if p == "up" && point == hookRefreshAfterSinks && crash.Load() {
			return permanent(errCrash)
		}
		return nil
	})
	e := serving(t, l.ckpt, []Pipeline{up, down}, hook)
	mustUpdate(t, e, "up", RunOptions{})
	mustUpdate(t, e, "down", RunOptions{})

	// The refresh of up fails: down must not run.
	crash.Store(true)
	if _, err := e.RunPipeline(t.Context(), "up", RunOptions{FullRefresh: true}); !errors.Is(err, errCrash) {
		t.Fatalf("crashed refresh: %v", err)
	}
	if _, err := e.RunPipeline(t.Context(), "down", RunOptions{}); !errors.Is(err, ErrUpstreamRefreshPending) {
		t.Fatalf("down during up's refresh: %v, want ErrUpstreamRefreshPending", err)
	}
	crash.Store(false)
	if res := mustUpdate(t, e, "up", RunOptions{}); !res.Started || res.Epochs != 1 {
		t.Errorf("up's refresh %+v", res)
	}
	if res := mustUpdate(t, e, "down", RunOptions{}); !res.Started {
		t.Errorf("down after up's refresh %+v: want a restart", res)
	}
	if !hasEvent(t, l.ckpt, "down", func(ev Event) bool { return ev.Type == EventFullRefresh && ev.Cause == "upstream up" }) {
		t.Error("down was not refreshed")
	}
	got, _ := readRows(t, plan.TableLocation(downStorage, "silver"))
	if want := map[string]int64{"id=1:int": 1, "id=2:int": 1}; !maps.Equal(got, want) {
		t.Errorf("silver %v, want %v", got, want)
	}

	// A later update continues from memory.
	l.drop(`{"id":3,"amount":1}`)
	mustUpdate(t, e, "up", RunOptions{})
	if res := mustUpdate(t, e, "down", RunOptions{}); res.Started || res.Epochs != 1 {
		t.Errorf("down's next update %+v", res)
	}
	got, _ = readRows(t, plan.TableLocation(downStorage, "silver"))
	if want := map[string]int64{"id=1:int": 1, "id=2:int": 1, "id=3:int": 1}; !maps.Equal(got, want) {
		t.Errorf("silver %v, want %v", got, want)
	}
}

// TestRunPipelineRefreshPendingRace forces the interleaving in which a
// downstream update passes its first refresh check, and an upstream full
// refresh is planned and starts dropping tables before the downstream
// takes its turn. The downstream must still refuse to run.
func TestRunPipelineRefreshPendingRace(t *testing.T) {
	l := newLake(t)
	up, down := upDown(l, memURL("down"))
	l.drop(`{"id":1,"amount":10}`)
	downChecked := make(chan struct{})
	upRefreshing := make(chan struct{})
	downDone := make(chan struct{})
	var armed atomic.Bool
	hook := withHook(func(p string, point hookPoint, _ uint64) error {
		if !armed.Load() {
			return nil
		}
		switch {
		case p == "down" && point == hookBeforeTurn:
			close(downChecked)
			<-upRefreshing // checked; now the upstream refreshes
		case p == "up" && point == hookRefreshAfterSinks:
			close(upRefreshing)
			select { // hold the refresh while down tries to run
			case <-downDone:
			case <-time.After(5 * time.Second):
			}
		}
		return nil
	})
	e := serving(t, l.ckpt, []Pipeline{up, down}, hook)
	mustUpdate(t, e, "up", RunOptions{})
	mustUpdate(t, e, "down", RunOptions{})

	armed.Store(true)
	downErr := make(chan error)
	go func() {
		_, err := e.RunPipeline(context.Background(), "down", RunOptions{})
		close(downDone)
		downErr <- err
	}()
	<-downChecked
	upRes := make(chan error)
	go func() {
		_, err := e.RunPipeline(context.Background(), "up", RunOptions{FullRefresh: true})
		upRes <- err
	}()
	if err := <-downErr; !errors.Is(err, ErrUpstreamRefreshPending) {
		t.Errorf("down during up's refresh: %v, want ErrUpstreamRefreshPending", err)
	}
	if err := <-upRes; err != nil {
		t.Fatalf("up's refresh: %v", err)
	}
	armed.Store(false)
	if res := mustUpdate(t, e, "down", RunOptions{}); !res.Started {
		t.Errorf("down after up's refresh: %+v, want its cascaded refresh", res)
	}
}

// TestRunPipelineDecisions: every update decides for every table, in
// table_decision events of the update and in the Status. A table that was
// new in the first update is unchanged in the next, and schema_grew when a
// column arrives; a table created by an earlier epoch of the same update
// becomes schema_grew too.
func TestRunPipelineDecisions(t *testing.T) {
	l := newLake(t)
	var mu sync.Mutex
	var decided map[string]string // table -> decision: reason, in the update
	watch := OnEvent(func(ev Event) {
		if ev.Type == EventTableDecision {
			mu.Lock()
			decided[ev.Table] = string(ev.Decision) + ": " + ev.Message
			mu.Unlock()
		}
	})
	e := serving(t, l.ckpt, []Pipeline{medallion(l, "")}, watch)
	update := func(want map[string]string) {
		t.Helper()
		mu.Lock()
		decided = map[string]string{}
		mu.Unlock()
		mustUpdate(t, e, "shop", RunOptions{})
		mu.Lock()
		defer mu.Unlock()
		st := statusOf(t, e, "shop")
		for _, ts := range st.Tables {
			w, ok := want[ts.Name]
			if !ok {
				w = "unchanged: same definition and schema"
			}
			if decided[ts.Name] != w || string(ts.Decision)+": "+ts.Reason != w {
				t.Errorf("%s: event %q, status %s: %s; want %q", ts.Name, decided[ts.Name], ts.Decision, ts.Reason, w)
			}
		}
	}
	l.drop(`{"id":1,"user":"a","amount":10}`)
	update(map[string]string{"bronze": "new: first run", "silver_all": "new: first run", "silver_cols": "new: first run", "gold": "new: first run"})
	l.drop(`{"id":2,"user":"b","amount":3}`)
	update(nil)
	l.drop(`{"id":3,"user":"a","amount":5,"seq":7}`)
	grew := "schema_grew: column seq added upstream"
	update(map[string]string{"bronze": grew, "silver_all": grew})
	l.drop(`{"id":4,"user":"a","amount":1,"seq":8}`)
	update(nil)

	// One update, two epochs: the first creates the table, and the second
	// brings a column (its file arrives while the first epoch runs).
	l2 := newLake(t)
	one := func(l *lake) *dyn.Pipeline {
		p := dyn.NewPipeline("one", dyn.Storage(l.storage))
		p.StreamingTable("bronze", p.ReadFiles("raw", l.landing, dyn.JSON))
		return p
	}
	l2.drop(`{"id":1}`)
	arrive := withHook(func(_ string, p hookPoint, epoch uint64) error {
		if p == hookAfterExec && epoch == 1 {
			putFile(t, l2.landing, "day-002.json", `{"id":2,"seq":1}`+"\n")
		}
		return nil
	})
	e2 := serving(t, l2.ckpt, []Pipeline{one(l2)}, arrive)
	if res := mustUpdate(t, e2, "one", RunOptions{}); res.Epochs != 2 {
		t.Fatalf("update %+v, want 2 epochs", res)
	}
	if ts := statusOf(t, e2, "one").Tables[0]; ts.Decision != DecisionSchemaGrew || ts.Reason != "column seq added upstream" {
		t.Errorf("bronze: %s (%s), want schema_grew", ts.Decision, ts.Reason)
	}
}

// TestTypedDecisions: a typed pipeline decides for every table on every
// update: new on the first, then unchanged, and full_refresh.
func TestTypedDecisions(t *testing.T) {
	items := typedtest.NewSource[Item]("items")
	items.Insert(Item{SKU: "a", Qty: 1})
	e := serving(t, memURL("ckpt"), []Pipeline{inventoryPipeline(memURL("inv"), items)})
	for i, want := range []string{"new: first run", "unchanged: same definition", "full_refresh: full refresh requested", "unchanged: same definition"} {
		items.Insert(Item{SKU: "b", Qty: int64(i)})
		mustUpdate(t, e, "inventory", RunOptions{FullRefresh: i == 2})
		st := statusOf(t, e, "inventory")
		if len(st.Tables) != 2 {
			t.Fatalf("tables %+v", st.Tables)
		}
		for _, ts := range st.Tables {
			if got := string(ts.Decision) + ": " + ts.Reason; got != want {
				t.Errorf("update %d: %s: %q, want %q", i+1, ts.Name, got, want)
			}
		}
	}
}

// TestRunPipelineYield: an update whose Yield is closed ends between two
// epochs, as completed, and the next update reads the rest. A Yield that
// is never closed changes nothing.
func TestRunPipelineYield(t *testing.T) {
	l := newLake(t)
	l.drop(`{"id":1,"amount":10}`)
	e := serving(t, l.ckpt, []Pipeline{tiers(l, "")})
	open := make(chan struct{})
	if res := mustUpdate(t, e, "tiers", RunOptions{Yield: open}); res.State != StateCompleted || res.Epochs != 1 {
		t.Fatalf("update with an open Yield %+v", res)
	}
	l.drop(`{"id":2,"amount":3}`)
	closed := make(chan struct{})
	close(closed)
	if res := mustUpdate(t, e, "tiers", RunOptions{Yield: closed}); res.State != StateCompleted || res.Epochs != 0 {
		t.Fatalf("update that yields at once %+v: want no epoch", res)
	}
	if res := mustUpdate(t, e, "tiers", RunOptions{Settings: "settings-hash"}); res.State != StateCompleted || res.Epochs != 1 || res.FirstEpoch != 2 {
		t.Fatalf("the update after it %+v: want the waiting file", res)
	}
	sameAs(t, l, tiersAt(""), "bronze", "silver")
	if !hasEvent(t, l.ckpt, "tiers", func(ev Event) bool { return ev.Type == EventRunStarted && ev.Settings == "settings-hash" }) {
		t.Error("no run_started event with the settings")
	}
}
