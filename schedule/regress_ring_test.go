package schedule_test

import (
	"context"
	"testing"
	"time"

	"github.com/uhstray-io/stream/engine"
	"github.com/uhstray-io/stream/observe"
	"github.com/uhstray-io/stream/schedule"
)

// Every idle loop iteration publishes a pipeline snapshot into the same
// ring as the event log, even when nothing changed. An idle continuous
// pipeline therefore evicts real events from /api/events and SSE
// catch-up: with the defaults (ring 5000, idle 1s) ten idle pipelines
// keep about eight minutes of event log.
func TestReviewIdleSnapshotsEvictEventLog(t *testing.T) {
	l := newLake(t)
	l.drop(t, 2)
	rec := observe.NewRecorder(observe.EventBuffer(200), observe.WithLogger(quiet()))
	svc := schedule.New(rec, nil, schedule.Checkpoints(l.checkpoints), schedule.Logger(quiet()),
		schedule.ContinuousIdle(10*time.Millisecond), schedule.EngineOptions(engine.Backoff(time.Millisecond, time.Millisecond)))
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	mustAdd(t, ctx, svc, l.ingest(), schedule.Continuous())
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
	time.Sleep(3 * time.Second) // no new input: nothing happens
	evs := rec.Events(observe.EventFilter{Pipeline: "ingest", Type: "paused"})
	t.Logf("messages published while idle: %d", rec.Seq()-seq0)
	if len(evs) == 0 {
		t.Errorf("the paused event was evicted from the event log by %d no-change pipeline snapshots in 3s of idling", rec.Seq()-seq0)
	}
	cancel()
	<-done
}
