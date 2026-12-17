package schedule_test

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	stream "github.com/uhstray-io/stream"
	"github.com/uhstray-io/stream/budget"
	"github.com/uhstray-io/stream/engine"
	"github.com/uhstray-io/stream/freshness"
	"github.com/uhstray-io/stream/observe"
	"github.com/uhstray-io/stream/plan"
	"github.com/uhstray-io/stream/schedule"
)

func sqlIngest(lake *lake, landing, filter string) *stream.Pipeline {
	pipeline := stream.NewPipeline("ingest", stream.Storage(lake.storage))
	pipeline.SQLFile("ingest.sql", fmt.Sprintf("CREATE STREAMING TABLE views AS SELECT * FROM STREAM read_files('%s/', format => 'json') WHERE %s;", landing, filter))
	return pipeline
}

// History can close before the loop finishes refreshing its source status.
func replaceIdle(t *testing.T, service *schedule.Service, name string, prepare func() (engine.Pipeline, string, error)) int64 {
	t.Helper()
	var updateID int64
	waitFor(t, "an idle "+name, func() bool {
		var err error
		updateID, err = service.Replace(t.Context(), name, prepare)
		if errors.Is(err, schedule.ErrBusy) {
			return false
		}
		if err != nil || updateID == 0 {
			t.Fatalf("Replace returned %d, %v", updateID, err)
		}
		return true
	})
	return updateID
}

func refuseBusy(t *testing.T, service *schedule.Service, name string) {
	t.Helper()
	updateID, err := service.Replace(t.Context(), name, func() (engine.Pipeline, string, error) {
		t.Fatal("prepare ran on a busy pipeline")
		return nil, "", nil
	})
	if updateID != 0 || !errors.Is(err, schedule.ErrBusy) {
		t.Fatalf("busy Replace returned %d, %v", updateID, err)
	}
}

func TestReplaceReservesManualUpdateAcrossScheduledCheck(t *testing.T) {
	lake, other := newLake(t), newLake(t)
	lake.drop(t, 2)
	// Recompute must still see the file from the first epoch.
	if err := os.Link(filepath.Join(lake.landing, "part-001.json"), filepath.Join(other.landing, "part-001.json")); err != nil {
		t.Fatal(err)
	}
	other.n = 10
	other.drop(t, 4)
	old := sqlIngest(lake, lake.landing, "user_id >= 0")
	next := sqlIngest(lake, other.landing, "user_id > 0")
	runner := start(t, lake, func(ctx context.Context, service *schedule.Service) {
		mustAdd(t, ctx, service, old, schedule.Every(20*time.Millisecond), schedule.Origin("sql", "ingest"))
	})
	service := runner.svc
	first := runner.waitUpdate("ingest", func(update *observe.Update) bool { return update.State == observe.UpdateCompleted }, "startup")
	updateID := replaceIdle(t, service, "ingest", func() (engine.Pipeline, string, error) {
		refuseBusy(t, service, "ingest")
		if !errors.Is(service.RunNow("ingest"), schedule.ErrBusy) || !errors.Is(service.FullRefresh("ingest"), schedule.ErrBusy) {
			t.Fatal("a control request displaced the deployment")
		}
		lake.drop(t, 7)
		// The old source now has data. Hold the reservation past the
		// scheduled check, then verify no other update took this ID.
		snapshot, _ := service.Snapshot("ingest")
		if snapshot.NextCheck != nil {
			time.Sleep(time.Until(*snapshot.NextCheck) + 20*time.Millisecond)
		}
		if err := service.Pause("ingest"); err != nil {
			t.Fatal(err)
		}
		return next, "edited", nil
	})
	deployed := runner.waitUpdate("ingest", func(update *observe.Update) bool { return update.ID == updateID }, "deployment")
	if deployed.ID != first.ID+1 || deployed.Cause != observe.CauseManual || deployed.Reason != "deploy revision edited" || deployed.State != observe.UpdateCompleted {
		t.Fatalf("wrong update %+v", deployed.Summary())
	}
	if current, _ := service.Pipeline("ingest"); current != next {
		t.Fatal("Pipeline returned the old definition")
	}
	info, _ := service.Info("ingest")
	if info != runner.rec.Info("ingest") || info.Path != "ingest" || info.Origin != "sql" || len(info.Sources) != 1 || !strings.Contains(info.Sources[0].Path, other.landing) {
		t.Fatalf("stale description %+v", info)
	}
	waitFor(t, "the manual pause to remain in effect", func() bool {
		snapshot, _ := service.Snapshot("ingest")
		return snapshot.Paused && snapshot.State == observe.PipelinePaused
	})
	other.drop(t, 6)
	if err := service.Resume("ingest"); err != nil {
		t.Fatal(err)
	}
	follow := runner.waitUpdate("ingest", func(update *observe.Update) bool { return update.ID > updateID }, "new source poll")
	if follow.Cause != observe.CauseNewData || follow.Rows != 5 || follow.RowsRead != 6 {
		t.Fatalf("wrong poll %+v", follow.Summary())
	}
}

func TestReplaceFailureKeepsOldDefinition(t *testing.T) {
	lake := newLake(t)
	lake.drop(t, 3)
	old := lake.ingest()
	runner := start(t, lake, func(ctx context.Context, service *schedule.Service) {
		mustAdd(t, ctx, service, old, schedule.Manual())
	})
	service := runner.svc
	before, _ := service.Info("ingest")
	conflict := errors.New("file changed")
	if updateID, err := service.Replace(t.Context(), "ingest", func() (engine.Pipeline, string, error) {
		return nil, "", conflict
	}); updateID != 0 || !errors.Is(err, conflict) {
		t.Fatalf("prepare error = %d, %v", updateID, err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	if updateID, err := service.Replace(ctx, "ingest", func() (engine.Pipeline, string, error) {
		cancel()
		return lake.ingest(), "canceled", nil
	}); updateID != 0 || !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled preparation = %d, %v", updateID, err)
	}
	if updateID, err := service.Replace(t.Context(), "ingest", func() (engine.Pipeline, string, error) {
		return sqlIngest(lake, lake.landing, "missing_column > 1"), "bad", nil
	}); updateID != 0 || err == nil || !strings.Contains(err.Error(), "missing_column") {
		t.Fatalf("engine refusal = %d, %v", updateID, err)
	}
	if after, _ := service.Pipeline("ingest"); after != old || runner.rec.Info("ingest") != before {
		t.Fatal("failed replacement published a new definition")
	}
	if err := service.RunNow("ingest"); err != nil {
		t.Fatal(err)
	}
	first := runner.waitUpdate("ingest", func(update *observe.Update) bool { return true }, "old definition")
	if first.ID != 1 || first.State != observe.UpdateCompleted || first.Rows != 3 {
		t.Fatalf("old definition lost %+v", first.Summary())
	}
}

func TestReplaceRewiresManualWakeups(t *testing.T) {
	lake := newLake(t)
	lake.drop(t, 2)
	producer := func(name string) *stream.Pipeline {
		pipeline := stream.NewPipeline(name, stream.Storage(lake.storage))
		pipeline.StreamingTable(name, pipeline.ReadFiles("raw", lake.landing+"/", stream.JSON))
		return pipeline
	}
	consumer := func(name string) *stream.Pipeline {
		pipeline := stream.NewPipeline("reader", stream.Storage(lake.storage))
		pipeline.MaterializedView("copy", pipeline.ReadTableFeed("feed", filepath.Join(lake.storage, name)))
		return pipeline
	}
	runner := start(t, lake, func(ctx context.Context, service *schedule.Service) {
		mustAdd(t, ctx, service, producer("before"), schedule.Manual())
		mustAdd(t, ctx, service, producer("after"), schedule.Manual())
		mustAdd(t, ctx, service, consumer("before"), schedule.Manual())
	})
	service := runner.svc
	updateID := replaceIdle(t, service, "reader", func() (engine.Pipeline, string, error) { return consumer("after"), "switch", nil })
	runner.waitUpdate("reader", func(update *observe.Update) bool { return update.ID == updateID }, "deployment")
	before, _ := service.Snapshot("before")
	after, _ := service.Snapshot("after")
	reader, _ := service.Snapshot("reader")
	if len(before.Downstreams) != 0 || !slices.Equal(after.Downstreams, []string{"reader"}) || !slices.Equal(reader.Upstreams, []string{"after"}) {
		t.Fatalf("wrong edges %v %v %v", before.Downstreams, after.Downstreams, reader.Upstreams)
	}
	if err := service.RunNow("after"); err != nil {
		t.Fatal(err)
	}
	woken := runner.waitUpdate("reader", func(update *observe.Update) bool { return update.ID > updateID }, "new upstream wake")
	if woken.State != observe.UpdateCompleted || woken.Cause != observe.CauseUpstream || woken.Rows != 2 {
		t.Fatalf("wrong wake %+v", woken.Summary())
	}
}

// Keep the manual update behind an upstream's first run. No recorder ID
// existed at this point before deployments could reserve one.
func TestReplaceQueuedUpdateEnds(t *testing.T) {
	for _, action := range []string{"cancel", "stop"} {
		t.Run(action, func(t *testing.T) {
			lake := newLake(t)
			lake.drop(t, 2)
			runner := start(t, lake, func(ctx context.Context, service *schedule.Service) {
				mustAdd(t, ctx, service, ingestNamed(t, lake, "blocker"), schedule.Every(time.Hour))
				mustAdd(t, ctx, service, lake.ingest(), schedule.Manual(), schedule.DependsOn("blocker"))
				if err := service.Pause("blocker"); err != nil {
					t.Fatal(err)
				}
			})
			service := runner.svc
			updateID := replaceIdle(t, service, "ingest", func() (engine.Pipeline, string, error) {
				return lake.ingest(), "queued", nil
			})
			waitFor(t, "the upstream wait", func() bool {
				snapshot, _ := service.Snapshot("ingest")
				return snapshot.Queued != nil && strings.Contains(snapshot.Queued.Reason, "blocker")
			})
			refuseBusy(t, service, "ingest")
			if !errors.Is(service.RunNow("ingest"), schedule.ErrBusy) || !errors.Is(service.FullRefresh("blocker"), schedule.ErrBusy) {
				t.Fatal("run or cascading refresh displaced a queued deployment")
			}
			if action == "stop" {
				runner.shutdown()
			} else if canceled, err := service.Cancel("ingest"); err != nil || canceled != updateID {
				t.Fatalf("Cancel = %d, %v, want %d", canceled, err, updateID)
			}
			ended, found := runner.rec.Last("ingest")
			if !found || ended.ID != updateID || ended.State != observe.UpdateCanceled {
				t.Fatalf("reserved update %d did not end canceled: %+v", updateID, ended)
			}
			if _, open := runner.rec.CurrentSummary("ingest"); open {
				t.Fatal("deployment left a recorder update open")
			}
		})
	}
}

func TestReplaceRefusesRunningUpdateAndBudgetHold(t *testing.T) {
	lake := newLake(t)
	lake.drop(t, 3)
	started, release := make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	handler := onRunStarted{Handler: quiet().Handler(), once: &sync.Once{}, act: func() {
		close(started)
		<-release
	}}
	runner := start(t, lake, func(ctx context.Context, service *schedule.Service) {
		mustAdd(t, ctx, service, lake.budgeted(budget.RowsPerEpochLimit(2, budget.Pause)), schedule.Every(time.Hour))
	}, schedule.EngineOptions(engine.Logger(slog.New(handler))))
	select {
	case <-started:
	case <-time.After(10 * time.Second):
		t.Fatal("startup never began")
	}
	refuseBusy(t, runner.svc, "ingest")
	unblock()
	runner.waitBudget("ingest", func(view *observe.Budget) bool { return view.Held }, "budget hold")
	runner.waitUpdate("ingest", func(update *observe.Update) bool { return update.State.Done() }, "startup")
	refuseBusy(t, runner.svc, "ingest")
}

type delayedPlan struct {
	*stream.Pipeline
	delay            atomic.Bool
	entered, release chan struct{}
}

func (pipeline *delayedPlan) Plan() (*plan.Pipeline, error) {
	if pipeline.delay.Swap(false) {
		close(pipeline.entered)
		<-pipeline.release
	}
	return pipeline.Pipeline.Plan()
}

func TestReplaceRejectsStaleRedescribeAndUpdatesFreshness(t *testing.T) {
	lake := newLake(t)
	lake.drop(t, 2)
	old := &delayedPlan{Pipeline: lake.ingest(), entered: make(chan struct{}), release: make(chan struct{})}
	unblock := sync.OnceFunc(func() { close(old.release) })
	defer unblock()
	runner := start(t, lake, func(ctx context.Context, service *schedule.Service) {
		mustAdd(t, ctx, service, old, schedule.Manual())
	}, schedule.FreshnessCheck(10*time.Millisecond))
	service := runner.svc
	old.delay.Store(true)
	done := make(chan error, 1)
	go func() {
		_, err := service.Redescribe(t.Context(), "ingest")
		done <- err
	}()
	select {
	case <-old.entered:
	case <-time.After(10 * time.Second):
		t.Fatal("Redescribe never began")
	}
	next := stream.NewPipeline("ingest", stream.Storage(lake.storage))
	next.StreamingTable("latest", next.ReadFiles("new_files", lake.landing+"/", stream.JSON),
		stream.Property(freshness.PropMode, "deferred"), stream.Property(freshness.PropEvery, "1h"),
		stream.Property(freshness.PropErrorAfter, "2h"))
	updateID := replaceIdle(t, service, "ingest", func() (engine.Pipeline, string, error) { return next, "fresh", nil })
	unblock()
	if err := <-done; err == nil {
		t.Fatal("stale Redescribe succeeded")
	}
	runner.waitUpdate("ingest", func(update *observe.Update) bool { return update.ID == updateID }, "new update")
	waitFor(t, "freshness on the new table", func() bool {
		view := service.Freshness("ingest")
		return len(view) == 1 && view[0].Table == "latest"
	})
	if trigger, _ := service.Trigger("ingest"); trigger.Kind() != "every" {
		t.Fatal("new mode did not take over")
	}
	if info, _ := service.Info("ingest"); info.Table("latest") == nil || info.Table("views") != nil || runner.rec.Info("ingest") != info {
		t.Fatal("old plan overwrote the new description")
	}
	replaceIdle(t, service, "ingest", func() (engine.Pipeline, string, error) { return lake.ingest(), "original", nil })
	if trigger, _ := service.Trigger("ingest"); trigger.Kind() != "manual" || len(service.Freshness("ingest")) != 0 {
		t.Fatal("old freshness declaration survived replacement")
	}
}

// Only the scheduler knows about the explicit dependency. The engine
// would accept the replacement, so detect the cycle before calling it.
func TestReplaceRejectsExplicitDependencyCycle(t *testing.T) {
	lake := newLake(t)
	lake.drop(t, 2)
	old := lake.ingest()
	runner := start(t, lake, func(ctx context.Context, service *schedule.Service) {
		mustAdd(t, ctx, service, old, schedule.Manual())
		mustAdd(t, ctx, service, ingestNamed(t, lake, "child"), schedule.Manual(), schedule.DependsOn("ingest"))
	})
	updateID, err := runner.svc.Replace(t.Context(), "ingest", func() (engine.Pipeline, string, error) {
		next := stream.NewPipeline("ingest", stream.Storage(lake.storage))
		next.MaterializedView("views", next.ReadTableFeed("feed", filepath.Join(lake.storage, "child_t")))
		return next, "cycle", nil
	})
	if updateID != 0 || err == nil || !strings.Contains(err.Error(), "cycle") {
		t.Fatalf("dependency cycle = %d, %v", updateID, err)
	}
	snapshot, _ := runner.svc.Snapshot("ingest")
	if len(snapshot.Upstreams) != 0 || !slices.Equal(snapshot.Downstreams, []string{"child"}) {
		t.Fatalf("failed replacement changed dependencies %+v", snapshot)
	}
	if err := runner.svc.RunNow("ingest"); err != nil {
		t.Fatal(err)
	}
	runner.waitUpdate("child", func(update *observe.Update) bool {
		return update.Cause == observe.CauseUpstream && update.State == observe.UpdateCompleted
	}, "explicit dependency after refusal")
}

func TestReplaceFreshnessRequiresOptInAndUsesContinuousIdle(t *testing.T) {
	for _, enforce := range []bool{false, true} {
		t.Run(fmt.Sprintf("enforce=%t", enforce), func(t *testing.T) {
			lake := newLake(t)
			old := lake.ingest()
			options := []schedule.Option{schedule.ContinuousIdle(3 * time.Second)}
			if enforce {
				options = append(options, schedule.ValidateFreshnessOnReplace())
			}
			runner := start(t, lake, func(ctx context.Context, service *schedule.Service) {
				mustAdd(t, ctx, service, old, schedule.Continuous())
			}, options...)
			next := stream.NewPipeline("ingest", stream.Storage(lake.storage))
			next.StreamingTable("views", next.ReadFiles("view_files", lake.landing+"/", stream.JSON),
				stream.Property(freshness.PropErrorAfter, "2s"))
			prepare := func() (engine.Pipeline, string, error) { return next, "bound", nil }
			if !enforce {
				replaceIdle(t, runner.svc, "ingest", prepare)
				return
			}
			waitFor(t, "freshness refusal", func() bool {
				updateID, err := runner.svc.Replace(t.Context(), "ingest", prepare)
				if errors.Is(err, schedule.ErrBusy) {
					return false
				}
				if updateID != 0 || err == nil || !strings.Contains(err.Error(), "unread for 3s") {
					t.Fatalf("expected 3s idle to exceed the new 2s bound, got %d, %v", updateID, err)
				}
				return true
			})
		})
	}
}

func TestReplaceChecksUnchangedDownstreamFreshness(t *testing.T) {
	lake := newLake(t)
	old := lake.ingest()
	runner := start(t, lake, func(ctx context.Context, service *schedule.Service) {
		mustAdd(t, ctx, service, old, schedule.Every(time.Minute))
		mustAdd(t, ctx, service, lake.analytics(), schedule.Manual(), schedule.Freshness(freshness.Declaration{
			Mode: freshness.ModeDeferred, Every: time.Minute, ErrorAfter: 3 * time.Minute,
		}))
	}, schedule.ValidateFreshnessOnReplace())
	next := stream.NewPipeline("ingest", stream.Storage(lake.storage))
	next.StreamingTable("views", next.ReadFiles("view_files", lake.landing+"/", stream.JSON),
		stream.Property(freshness.PropErrorAfter, "3m"))
	waitFor(t, "downstream refusal", func() bool {
		updateID, err := runner.svc.Replace(t.Context(), "ingest", func() (engine.Pipeline, string, error) {
			return next, "slower", nil
		})
		if errors.Is(err, schedule.ErrBusy) {
			return false
		}
		if updateID != 0 || err == nil || !strings.Contains(err.Error(), "table per_page") ||
			!strings.Contains(err.Error(), "ingest.views") || !strings.Contains(err.Error(), "at least 4m0s") {
			t.Fatalf("expected analytics to reject ingest's slower promise, got %d, %v", updateID, err)
		}
		return true
	})
	if current, _ := runner.svc.Pipeline("ingest"); current != old {
		t.Fatal("failed swap replaced ingest")
	}
}
