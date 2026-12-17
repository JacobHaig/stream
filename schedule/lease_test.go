package schedule_test

import (
	"context"
	"errors"
	"log/slog"
	"testing"
	"testing/synctest"
	"time"

	"github.com/uhstray-io/stream/engine"
	"github.com/uhstray-io/stream/observe"
	"github.com/uhstray-io/stream/schedule"
	"github.com/uhstray-io/stream/storage"
)

// A competing service must fail before becoming ready or treating a live
// update as one left open by a crash. Exercise both sides of the first run.
func TestLeaseRefusalBeforeServiceReady(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		lake := newLake(t)
		lake.drop(t, 1)
		add := func(ctx context.Context, service *schedule.Service) {
			mustAdd(t, ctx, service, lake.ingest(), schedule.Manual())
		}
		proceed := make(chan struct{})
		defer close(proceed)
		logger := slog.New(commitGate{quiet().Handler(), proceed})
		owner := start(t, lake, add, schedule.EngineOptions(engine.Logger(logger)))
		compete := func(options ...engine.Option) {
			t.Helper()
			recorder := observe.NewRecorder(observe.Persist(lake.checkpoints), observe.Logger(quiet()),
				observe.Opener(func(ctx context.Context, location string) (storage.Bucket, error) {
					t.Error("competitor opened history without a lease")
					return storage.Open(ctx, location)
				}))
			other := schedule.New(recorder, nil, schedule.Checkpoints(lake.checkpoints), schedule.Logger(quiet()),
				schedule.EngineOptions(options...))
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			add(ctx, other)
			done := make(chan error, 1)
			go func() { done <- other.Run(ctx) }()
			synctest.Wait()
			if ready, _ := other.Ready(); ready {
				t.Error("competing service became ready")
			}
			select {
			case err := <-done:
				if !errors.Is(err, engine.ErrCheckpointsInUse) {
					t.Errorf("competing service returned %v, want ErrCheckpointsInUse", err)
				}
			default:
				t.Error("competing service did not refuse startup")
			}
			if update, ok := recorder.Last("ingest"); ok {
				t.Errorf("competitor recorded update %d as %s", update.ID, update.State)
			}
		}
		compete()
		if err := owner.svc.RunNow("ingest"); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		events, err := engine.ReadEvents(t.Context(), lake.checkpoints, "ingest")
		if err != nil || len(events) == 0 || events[0].Type != engine.EventRunStarted {
			t.Fatalf("expected an open run on disk, got %v, %v", events, err)
		}
		// An engine option cannot move the lease away from the service's history.
		compete(engine.Checkpoints(t.TempDir()))
		disk := observe.NewRecorder(observe.Persist(lake.checkpoints))
		if err := disk.Load(t.Context(), "ingest"); err != nil {
			t.Fatal(err)
		}
		if update, ok := disk.Last("ingest"); ok {
			t.Errorf("competitor persisted update %d as %s", update.ID, update.State)
		}
		select {
		case proceed <- struct{}{}:
		default:
			t.Fatal("owner did not reach the commit")
		}
		synctest.Wait()
		finished, ok := owner.rec.Last("ingest")
		if !ok || finished.State != observe.UpdateCompleted || finished.Rows != 1 {
			t.Fatalf("owner failed to finish: %+v", finished)
		}
		stopService(t, owner)
		successor := start(t, lake, add)
		sameJSON(t, "history after takeover", owner.updates("ingest"), successor.updates("ingest"))
	})
}

func TestCancelWhileLoadingHistoryReleasesLease(t *testing.T) {
	lake := newLake(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	recorder := observe.NewRecorder(observe.Persist(lake.checkpoints), observe.Logger(quiet()),
		observe.Opener(func(ctx context.Context, location string) (storage.Bucket, error) {
			cancel()
			return nil, context.Canceled
		}))
	service := schedule.New(recorder, nil, schedule.Checkpoints(lake.checkpoints), schedule.Logger(quiet()))
	mustAdd(t, ctx, service, lake.ingest(), schedule.Manual())
	if err := service.Run(ctx); err != nil {
		t.Fatal(err)
	}
	if ctx.Err() == nil {
		t.Fatal("service never loaded history")
	}
	start(t, lake, func(ctx context.Context, next *schedule.Service) {
		mustAdd(t, ctx, next, lake.ingest(), schedule.Manual())
	})
}

// Once returns without canceling its caller's context. Its history reader
// must stop at that point, or it will record a successor's updates too.
func TestOnceStopsFollowingHistoryAtTakeover(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		lake := newLake(t)
		run := func() *observe.Recorder {
			t.Helper()
			recorder := observe.NewRecorder(observe.Persist(lake.checkpoints), observe.Logger(quiet()))
			service := schedule.New(recorder, nil, schedule.Checkpoints(lake.checkpoints), schedule.Logger(quiet()))
			mustAdd(t, t.Context(), service, lake.ingest(), schedule.Once())
			if err := service.Run(t.Context()); err != nil {
				t.Fatal(err)
			}
			return recorder
		}
		lake.drop(t, 1)
		first := run()
		lake.drop(t, 2)
		second := run()
		time.Sleep(2 * time.Second)
		synctest.Wait()
		if updates := second.History("ingest"); len(updates) != 2 || updates[1].Rows != 2 {
			t.Fatalf("unexpected successor history: %+v", updates)
		}
		if updates := first.History("ingest"); len(updates) != 1 || updates[0].Rows != 1 {
			t.Fatalf("stopped service followed successor history: %+v", updates)
		}
	})
}
