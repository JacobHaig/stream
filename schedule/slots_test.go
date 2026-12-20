package schedule_test

import (
	"context"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/uhstray-io/stream/engine"
	"github.com/uhstray-io/stream/internal/metrics"
	"github.com/uhstray-io/stream/observe"
	"github.com/uhstray-io/stream/schedule"
)

// TestAFullPoolServesByPriority: in a full pool, the update with the
// higher priority goes first, and updates of one priority go in the order
// they started to wait. Each says why it waits, with the slots in use and
// how many wait before it, and the pool's metrics count them.
func TestAFullPoolServesByPriority(t *testing.T) {
	lake := newLake(t)
	names := []string{"blocker", "low", "later", "high"}
	for _, name := range names {
		folder := filepath.Join(lake.landing, name)
		if err := os.MkdirAll(folder, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(folder, "part-001.json"), []byte(`{"user_id": 1, "page": "p1"}`+"\n"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	started, release := make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	handler := onRunStarted{Handler: quiet().Handler(), once: &sync.Once{}, act: func() {
		close(started)
		<-release
	}}
	met := observe.NewMetrics()
	rec := observe.NewRecorder(observe.WithMetrics(met), observe.Persist(lake.checkpoints), observe.Logger(quiet()))
	priorities := map[string]int{"blocker": 0, "low": 0, "later": 0, "high": 5}
	svc := schedule.New(rec, met, schedule.Checkpoints(lake.checkpoints), schedule.Logger(quiet()),
		schedule.ComputePool("large", 1), schedule.EngineOptions(engine.Logger(slog.New(handler))))
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	for _, name := range names {
		mustAdd(t, ctx, svc, ownIngest(t, lake, name), schedule.Manual(), schedule.Compute("large"),
			schedule.WithPolicy(schedule.Policy{Priority: priorities[name]}))
	}
	done := make(chan error, 1)
	go func() { done <- svc.Run(ctx) }()
	defer func() {
		unblock()
		cancel()
		<-done
	}()
	waitFor(t, "the service to be ready", func() bool { ready, _ := svc.Ready(); return ready })

	if err := svc.RunNow("blocker"); err != nil {
		t.Fatal(err)
	}
	<-started
	queuedFor := func(name, reason string) {
		t.Helper()
		waitFor(t, name+" to wait: "+reason, func() bool {
			snapshot, _ := svc.Snapshot(name)
			return snapshot.State == observe.PipelineQueued && snapshot.Queued != nil && snapshot.Queued.Reason == reason &&
				snapshot.Queued.Pool == "large"
		})
	}
	for _, name := range []string{"low", "later", "high"} {
		if err := svc.RunNow(name); err != nil {
			t.Fatal(err)
		}
		// Queue them one by one, so that low waits before later.
		switch name {
		case "low":
			queuedFor("low", "waiting for a slot in pool large (1 of 1 in use)")
		case "later":
			queuedFor("later", "waiting for a slot in pool large (1 of 1 in use, 1 waiting before it)")
		}
	}
	queuedFor("high", "waiting for a slot in pool large (1 of 1 in use)")
	queuedFor("low", "waiting for a slot in pool large (1 of 1 in use, 1 waiting before it)")
	queuedFor("later", "waiting for a slot in pool large (1 of 1 in use, 2 waiting before it)")
	for _, pool := range svc.Pools() {
		if pool.Name == "large" && (pool.Queued != 3 || pool.Running != 1) {
			t.Fatalf("pool large: %+v, want 3 queued and 1 running", pool)
		}
	}
	if text := exposition(t, met.Registry); !strings.Contains(text, `stream_pool_queued{pool="large"} 3`) ||
		!strings.Contains(text, `stream_pool_slots{pool="large"} 1`) || !strings.Contains(text, `stream_pool_slots_in_use{pool="large"} 1`) {
		t.Fatalf("pool metrics:\n%s", text)
	}

	unblock()
	startedAt := map[string]time.Time{}
	waitFor(t, "every update to complete", func() bool {
		for _, name := range names {
			last, found := rec.Last(name)
			if !found || last.State != observe.UpdateCompleted || last.Started == nil {
				return false
			}
			startedAt[name] = *last.Started
		}
		return true
	})
	if !startedAt["high"].Before(startedAt["low"]) || !startedAt["low"].Before(startedAt["later"]) {
		t.Fatalf("started at %v: want high, then low, then later", startedAt)
	}
	text := exposition(t, met.Registry)
	if !strings.Contains(text, `stream_pool_queue_seconds_count{pool="large"} 4`) || !strings.Contains(text, `stream_pool_queued{pool="large"} 0`) {
		t.Fatalf("pool metrics after:\n%s", text)
	}
}

// exposition renders a registry in the Prometheus text format.
func exposition(t *testing.T, registry *metrics.Registry) string {
	t.Helper()
	var out strings.Builder
	if err := registry.WriteText(&out); err != nil {
		t.Fatal(err)
	}
	return out.String()
}
