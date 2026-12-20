package schedule_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	stream "github.com/uhstray-io/stream"
	"github.com/uhstray-io/stream/engine"
	"github.com/uhstray-io/stream/observe"
	"github.com/uhstray-io/stream/schedule"
)

// lake is a temp folder with a landing folder, table storage and
// checkpoints.
type lake struct {
	landing, storage, checkpoints string
	n                             int
}

func newLake(t testing.TB) *lake {
	dir := t.TempDir()
	l := &lake{landing: filepath.Join(dir, "landing"), storage: filepath.Join(dir, "lake"), checkpoints: filepath.Join(dir, "ckpt")}
	for _, d := range []string{l.landing, l.storage, l.checkpoints} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	return l
}

// drop writes a JSON Lines file with n rows into the landing folder.
func (lake *lake) drop(t testing.TB, rows int) {
	t.Helper()
	lake.n++
	var b strings.Builder
	for i := range rows {
		fmt.Fprintf(&b, `{"user_id": %d, "page": "p%d"}`+"\n", i, i%3)
	}
	tmp := filepath.Join(lake.landing, fmt.Sprintf(".tmp-%03d", lake.n))
	if err := os.WriteFile(tmp, []byte(b.String()), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(tmp, filepath.Join(lake.landing, fmt.Sprintf("part-%03d.json", lake.n))); err != nil {
		t.Fatal(err)
	}
}

// ingest reads the landing folder into a streaming table "views". The
// options go to the folder it reads, such as SettleFor for a writer that
// appends to a file under its final name.
func (lake *lake) ingest(opts ...stream.ReadOption) *stream.Pipeline {
	p := stream.NewPipeline("ingest", stream.Storage(lake.storage))
	raw := p.ReadFiles("view_files", lake.landing+"/", stream.JSON, opts...)
	p.StreamingTable("views", raw)
	return p
}

// analytics counts views per page from the change feed of "views".
func (lake *lake) analytics() *stream.Pipeline {
	p := stream.NewPipeline("analytics", stream.Storage(lake.storage))
	feed := p.ReadTableFeed("views_feed", filepath.Join(lake.storage, "views"))
	p.MaterializedView("per_page", feed.GroupBy("page").Agg(stream.Count().As("n")))
	return p
}

func quiet() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

type harness struct {
	t    testing.TB
	svc  *schedule.Service
	rec  *observe.Recorder
	stop context.CancelFunc
	done chan error
}

func start(t testing.TB, l *lake, add func(ctx context.Context, s *schedule.Service), opts ...schedule.Option) *harness {
	t.Helper()
	met := observe.NewMetrics()
	rec := observe.NewRecorder(observe.WithMetrics(met), observe.Persist(l.checkpoints), observe.Logger(quiet()))
	opts = append([]schedule.Option{schedule.Checkpoints(l.checkpoints), schedule.Logger(quiet()),
		schedule.ContinuousIdle(20 * time.Millisecond), schedule.EngineOptions(engine.Backoff(time.Millisecond, time.Millisecond))}, opts...)
	svc := schedule.New(rec, met, opts...)
	ctx, cancel := context.WithCancel(t.Context())
	add(ctx, svc)
	h := &harness{t: t, svc: svc, rec: rec, stop: cancel, done: make(chan error, 1)}
	go func() { h.done <- svc.Run(ctx) }()
	// Ready, not Healthy. Healthy is true the moment Run begins, before
	// it has read a single checkpoint, so a test that took it as its
	// starting line could ask a service that had not yet loaded the state
	// it was about to be asked about. Ready is true once the checkpoints
	// and the budget state are loaded and the pipelines are about to run,
	// which is the state every test here goes on to use.
	waitFor(t, "the service to be ready", func() bool { ready, _ := svc.Ready(); return ready })
	t.Cleanup(func() {
		cancel()
		select {
		case <-h.done:
		case <-time.After(10 * time.Second):
			t.Error("Run did not return after cancel")
		}
	})
	return h
}

// waitFor polls cond until it holds or 10s pass.
func waitFor(t testing.TB, what string, cond func() bool) {
	t.Helper()
	waitWithin(t, 10*time.Second, what, cond)
}

func waitWithin(test testing.TB, limit time.Duration, what string, cond func() bool) {
	test.Helper()
	deadline := time.Now().Add(limit)
	for !cond() {
		if time.Now().After(deadline) {
			test.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// updates returns the finished updates of a pipeline, oldest first.
func (h *harness) updates(name string) []*observe.Update { return h.rec.History(name) }

func (h *harness) waitUpdate(name string, match func(u *observe.Update) bool, what string) *observe.Update {
	h.t.Helper()
	var found *observe.Update
	waitFor(h.t, name+": "+what, func() bool {
		for _, u := range h.updates(name) {
			if match(u) {
				found = u
				return true
			}
		}
		return false
	})
	return found
}

func mustAdd(t testing.TB, ctx context.Context, s *schedule.Service, p engine.Pipeline, tr schedule.Trigger, opts ...schedule.PipelineOption) {
	t.Helper()
	if err := s.Add(ctx, p, tr, opts...); err != nil {
		t.Fatal(err)
	}
}

func TestEveryAndUpstreamWake(t *testing.T) {
	l := newLake(t)
	l.drop(t, 4)
	h := start(t, l, func(ctx context.Context, s *schedule.Service) {
		mustAdd(t, ctx, s, l.ingest(), schedule.Every(30*time.Millisecond))
		mustAdd(t, ctx, s, l.analytics(), schedule.Every(time.Hour)) // only upstream commits wake it
	})

	first := h.waitUpdate("ingest", func(u *observe.Update) bool { return u.State == observe.UpdateCompleted && u.Rows == 4 }, "first update")
	if first.Cause != observe.CauseStartup || first.ID != 1 || len(first.Flows) != 1 || first.Flows[0].Table != "views" {
		t.Errorf("first update = %+v", first.Summary())
	}
	if f := first.Flows[0]; f.State != observe.FlowCompleted || f.RowsAdded != 4 || f.Decision == nil || f.Decision.Kind != "new" {
		t.Errorf("flow = %+v", f)
	}
	h.waitUpdate("analytics", func(u *observe.Update) bool { return u.State == observe.UpdateCompleted && u.Rows > 0 }, "first analytics update")

	// A new file is picked up at the next check, and wakes analytics.
	l.drop(t, 2)
	u := h.waitUpdate("ingest", func(u *observe.Update) bool {
		return u.Cause == observe.CauseNewData && u.State == observe.UpdateCompleted
	}, "new data update")
	if u.Rows != 2 || u.RowsRead != 2 {
		t.Errorf("new data update rows = %d read = %d, want 2", u.Rows, u.RowsRead)
	}
	h.waitUpdate("analytics", func(u *observe.Update) bool { return u.Cause == observe.CauseUpstream && u.Rows > 0 }, "upstream-woken update")

	// No new data: no new updates.
	n := len(h.updates("ingest"))
	time.Sleep(150 * time.Millisecond)
	if m := len(h.updates("ingest")); m != n {
		t.Errorf("updates without new data: %d -> %d", n, m)
	}
	p, _ := h.svc.Snapshot("ingest")
	if p.State != observe.PipelineIdle || p.NextCheck == nil || len(p.Downstreams) != 1 || p.Downstreams[0] != "analytics" {
		t.Errorf("snapshot = %+v", p)
	}
	src := h.svc.Sources("ingest")
	if len(src) != 1 || src[0].Kind != "files" || src[0].Backlog == nil || *src[0].Backlog != 0 || src[0].Offset != "2 files" || src[0].LastCheck == nil {
		t.Errorf("sources = %+v", src)
	}
	if ok, why := h.svc.Ready(); !ok {
		t.Errorf("not ready: %s", why)
	}
}

func TestControl(t *testing.T) {
	l := newLake(t)
	l.drop(t, 3)
	h := start(t, l, func(ctx context.Context, s *schedule.Service) {
		mustAdd(t, ctx, s, l.ingest(), schedule.Every(20*time.Millisecond))
		mustAdd(t, ctx, s, l.analytics(), schedule.Manual())
	})
	h.waitUpdate("ingest", func(u *observe.Update) bool { return u.Rows == 3 }, "first update")
	h.waitUpdate("analytics", func(u *observe.Update) bool { return u.Cause == observe.CauseUpstream }, "woken")

	// Pause: new files wait.
	if err := h.svc.Pause("ingest"); err != nil {
		t.Fatal(err)
	}
	n := len(h.updates("ingest"))
	l.drop(t, 1)
	time.Sleep(150 * time.Millisecond)
	if m := len(h.updates("ingest")); m != n {
		t.Fatalf("paused pipeline ran: %d -> %d updates", n, m)
	}
	if p, _ := h.svc.Snapshot("ingest"); p.State != observe.PipelinePaused || !p.Paused {
		t.Errorf("paused state = %s", p.State)
	}
	if err := h.svc.Resume("ingest"); err != nil {
		t.Fatal(err)
	}
	h.waitUpdate("ingest", func(u *observe.Update) bool { return u.ID > int64(n) && u.Rows == 1 }, "update after resume")

	// Run now on a manual pipeline.
	if err := h.svc.RunNow("analytics"); err != nil {
		t.Fatal(err)
	}
	h.waitUpdate("analytics", func(u *observe.Update) bool { return u.Cause == observe.CauseManual }, "manual update")

	if err := h.svc.RunNow("nope"); !errors.Is(err, schedule.ErrUnknownPipeline) {
		t.Errorf("RunNow unknown = %v", err)
	}

	// Full refresh cascades to analytics, after ingest.
	if err := h.svc.FullRefresh("ingest"); err != nil {
		t.Fatal(err)
	}
	ri := h.waitUpdate("ingest", func(u *observe.Update) bool { return u.FullRefresh && u.State == observe.UpdateCompleted }, "ingest refresh")
	if ri.Rows != 4 {
		t.Errorf("refresh rows = %d, want 4 (every file again)", ri.Rows)
	}
	ra := h.waitUpdate("analytics", func(u *observe.Update) bool { return u.FullRefresh && u.State == observe.UpdateCompleted }, "analytics refresh")
	if ra.Started.Before(*ri.Ended) {
		t.Errorf("analytics refreshed at %s, before ingest finished at %s", ra.Started, ri.Ended)
	}
}

func TestCancelRunning(t *testing.T) {
	l := newLake(t)
	l.drop(t, 1)
	block := make(chan struct{})
	var once sync.Once
	slow := stream.NewPipeline("slow", stream.Storage(l.storage))
	raw := slow.ReadFiles("files", l.landing+"/", stream.JSON)
	f := stream.Func("block", func(v int64) int64 {
		once.Do(func() { <-block })
		return v
	})
	slow.StreamingTable("t", raw.SelectExpr("user_id").WithColumn("x", f.Call(stream.Col("user_id"))))
	h := start(t, l, func(ctx context.Context, s *schedule.Service) {
		mustAdd(t, ctx, s, slow, schedule.Manual())
	})
	if _, err := h.svc.Cancel("slow"); !errors.Is(err, schedule.ErrNotRunning) {
		t.Errorf("Cancel idle = %v, want ErrNotRunning", err)
	}
	if err := h.svc.RunNow("slow"); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "running", func() bool { u, ok := h.rec.Current("slow"); return ok && u.State == observe.UpdateRunning })
	id, err := h.svc.Cancel("slow")
	if err != nil || id != 1 {
		t.Fatalf("Cancel = %d, %v", id, err)
	}
	close(block)
	u := h.waitUpdate("slow", func(u *observe.Update) bool { return u.ID == 1 }, "canceled update")
	if u.State != observe.UpdateCanceled {
		t.Errorf("state = %s, want canceled", u.State)
	}
	// The next update processes the file exactly once.
	if err := h.svc.RunNow("slow"); err != nil {
		t.Fatal(err)
	}
	u2 := h.waitUpdate("slow", func(u *observe.Update) bool { return u.ID == 2 }, "second update")
	if u2.State != observe.UpdateCompleted || u2.Rows != 1 {
		t.Errorf("second update = %s rows %d, want completed 1", u2.State, u2.Rows)
	}
}

func TestOnceReturns(t *testing.T) {
	l := newLake(t)
	l.drop(t, 2)
	met := observe.NewMetrics()
	rec := observe.NewRecorder(observe.WithMetrics(met))
	svc := schedule.New(rec, met, schedule.Checkpoints(l.checkpoints), schedule.Logger(quiet()))
	ctx := t.Context()
	// analytics is added first but runs after ingest.
	mustAdd(t, ctx, svc, l.analytics(), schedule.Once())
	mustAdd(t, ctx, svc, l.ingest(), schedule.Once())
	done := make(chan error, 1)
	go func() { done <- svc.Run(ctx) }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("Run did not return")
	}
	a, i := rec.History("analytics"), rec.History("ingest")
	if len(i) != 1 || i[0].Rows != 2 || i[0].Cause != observe.CauseOnce {
		t.Fatalf("ingest history = %+v", i)
	}
	if len(a) != 1 || a[0].Rows == 0 || a[0].Started.Before(*i[0].Ended) {
		t.Fatalf("analytics history = %+v", a)
	}
	for _, p := range svc.Pipelines() {
		if p.State != observe.PipelineCompleted {
			t.Errorf("%s state = %s, want completed", p.Name, p.State)
		}
	}
}

func TestShutdownAndHistoryPersists(t *testing.T) {
	l := newLake(t)
	l.drop(t, 2)
	h := start(t, l, func(ctx context.Context, s *schedule.Service) {
		mustAdd(t, ctx, s, l.ingest(), schedule.Continuous())
	})
	h.waitUpdate("ingest", func(u *observe.Update) bool { return u.Rows == 2 }, "first update")
	h.stop()
	select {
	case err := <-h.done:
		if err != nil {
			t.Fatalf("Run after cancel = %v, want nil", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Run did not return")
	}
	if ok, _ := h.svc.Ready(); ok || h.svc.Healthy() {
		t.Error("ready or healthy after Run returned")
	}
	h.done <- nil // for the cleanup

	// A new service over the same checkpoints keeps the history and counts
	// on.
	l.drop(t, 1)
	h2 := start(t, l, func(ctx context.Context, s *schedule.Service) {
		mustAdd(t, ctx, s, l.ingest(), schedule.Continuous())
	})
	u := h2.waitUpdate("ingest", func(u *observe.Update) bool { return u.Rows == 1 }, "update after restart")
	if u.ID != 2 {
		t.Errorf("id after restart = %d, want 2", u.ID)
	}
	if hist := h2.updates("ingest"); len(hist) < 2 || hist[0].ID != 1 {
		t.Errorf("history after restart = %d updates", len(hist))
	}
}

func TestPlanErrors(t *testing.T) {
	l := newLake(t)
	svc := schedule.New(nil, nil, schedule.Checkpoints(l.checkpoints), schedule.Logger(quiet()))
	ctx := t.Context()
	mustAdd(t, ctx, svc, l.ingest(), schedule.Every(time.Second), schedule.DependsOn("missing"))
	if err := svc.Add(ctx, l.ingest(), schedule.Manual()); err == nil {
		t.Error("added twice")
	}
	if err := svc.Run(ctx); err == nil || !strings.Contains(err.Error(), "missing") {
		t.Errorf("Run = %v, want the missing dependency", err)
	}
}

// A source that cannot be read fails an update, so the error shows in the
// history, and the next try waits for the failure backoff.
func TestSourceErrorFails(t *testing.T) {
	l := newLake(t)
	l.drop(t, 2)
	h := start(t, l, func(ctx context.Context, s *schedule.Service) {
		mustAdd(t, ctx, s, l.ingest(), schedule.Every(20*time.Millisecond))
	})
	h.waitUpdate("ingest", func(u *observe.Update) bool { return u.State == observe.UpdateCompleted }, "first update")
	if err := os.WriteFile(filepath.Join(l.landing, "part-bad.json"), []byte("{\"n\": 1}\nnot json\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	u := h.waitUpdate("ingest", func(u *observe.Update) bool { return u.State == observe.UpdateFailed }, "failed update")
	if !strings.Contains(u.Error, "part-bad.json") {
		t.Errorf("error = %q, want the bad file named", u.Error)
	}
	// The update is in the history a moment before the pipeline's own
	// state follows it, so wait for the state rather than look once.
	waitFor(t, "the pipeline to show the failure", func() bool {
		p, _ := h.svc.Snapshot("ingest")
		return p.State == observe.PipelineFailed
	})
	time.Sleep(200 * time.Millisecond)
	failed := 0
	for _, u := range h.updates("ingest") {
		if u.State == observe.UpdateFailed {
			failed++
		}
	}
	if failed != 1 {
		t.Errorf("%d failed updates, want 1 before the failure backoff", failed)
	}
	if p, _ := h.svc.Snapshot("ingest"); p.State != observe.PipelineFailed {
		t.Errorf("state = %s, want failed", p.State)
	}
	if src := h.svc.Sources("ingest"); len(src) != 1 || src[0].Error == "" {
		t.Errorf("sources = %+v, want the read error", src)
	}
	// The summary counts the source with the error, so a list of
	// pipelines can show it.
	if summary, _ := h.svc.Snapshot("ingest"); summary.SourceErrors != 1 {
		t.Errorf("source errors = %d, want 1", summary.SourceErrors)
	}

	// Once the bad file is gone, a successful update clears the error.
	if err := os.Remove(filepath.Join(l.landing, "part-bad.json")); err != nil {
		t.Fatal(err)
	}
	l.drop(t, 1)
	if err := h.svc.RunNow("ingest"); err != nil {
		t.Fatal(err)
	}
	h.waitUpdate("ingest", func(u *observe.Update) bool {
		return u.Cause == observe.CauseManual && u.State == observe.UpdateCompleted
	}, "recovery")
	waitFor(t, "the source error to clear", func() bool {
		src := h.svc.Sources("ingest")
		return len(src) == 1 && src[0].Error == ""
	})
	if summary, _ := h.svc.Snapshot("ingest"); summary.SourceErrors != 0 {
		t.Errorf("source errors = %d after the recovery, want 0", summary.SourceErrors)
	}
}
