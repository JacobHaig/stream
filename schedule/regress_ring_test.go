package schedule_test

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/uhstray-io/stream/engine"
	"github.com/uhstray-io/stream/observe"
	"github.com/uhstray-io/stream/schedule"
)

// An idle pipeline used to publish a snapshot on each check, evicting
// real events from the ring used for SSE catch-up.
func TestReviewIdleSnapshotsEvictEventLog(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		lake := newLake(t)
		lake.drop(t, 2)
		rec := observe.NewRecorder(observe.EventBuffer(200), observe.Logger(quiet()))
		svc := schedule.New(rec, nil, schedule.Checkpoints(lake.checkpoints), schedule.Logger(quiet()),
			schedule.ContinuousIdle(10*time.Millisecond), schedule.EngineOptions(engine.Backoff(time.Millisecond, time.Millisecond)))
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		mustAdd(t, ctx, svc, lake.ingest(), schedule.Continuous())
		done := make(chan error, 1)
		go func() { done <- svc.Run(ctx) }()
		waitFor(t, "first update", func() bool { _, ok := rec.Last("ingest"); return ok })
		if err := svc.Pause("ingest"); err != nil {
			t.Fatal(err)
		}
		if err := svc.Resume("ingest"); err != nil {
			t.Fatal(err)
		}
		seq0 := rec.Seq()
		synctest.Wait()
		time.Sleep(3 * time.Second) // 300 idle checks, enough to fill the ring
		synctest.Wait()
		sources := svc.Sources("ingest")
		if len(sources) != 1 || sources[0].LastCheck == nil || time.Since(*sources[0].LastCheck) > 10*time.Millisecond {
			t.Fatalf("expected the idle pipeline to keep polling, got %+v", sources)
		}
		evs := rec.Events(observe.EventFilter{Pipeline: "ingest", Type: "paused"})
		t.Logf("messages published while idle: %d", rec.Seq()-seq0)
		if len(evs) == 0 {
			t.Errorf("the paused event was evicted from the event log by %d no-change pipeline snapshots in 3s of idling", rec.Seq()-seq0)
		}
		cancel()
		<-done
	})
}
