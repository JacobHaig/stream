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
	"testing"
	"time"

	stream "github.com/uhstray-io/stream"
	"github.com/uhstray-io/stream/budget"
	"github.com/uhstray-io/stream/engine"
	"github.com/uhstray-io/stream/observe"
	"github.com/uhstray-io/stream/schedule"
)

// ownIngest is the ingest pipeline under another name, writing its own
// table and reading its own folder.
func ownIngest(t *testing.T, lake *lake, name string) *stream.Pipeline {
	t.Helper()
	landing := filepath.Join(lake.landing, name)
	if err := os.MkdirAll(landing, 0o755); err != nil {
		t.Fatal(err)
	}
	pipeline := stream.NewPipeline(name, stream.Storage(filepath.Join(lake.storage, name)))
	pipeline.StreamingTable("views", pipeline.ReadFiles("view_files", landing+"/", stream.JSON))
	return pipeline
}

func revision(pipeline engine.Pipeline, name string) func() (engine.Pipeline, string, error) {
	return func() (engine.Pipeline, string, error) { return pipeline, name, nil }
}

func refusedBefore(t *testing.T) func() (engine.Pipeline, string, error) {
	return func() (engine.Pipeline, string, error) {
		t.Error("prepare ran for a refused Create")
		return nil, "", errors.New("refused")
	}
}

// createIdle creates a pipeline once no other change holds the service.
func createIdle(t *testing.T, service *schedule.Service, name string, trigger schedule.Trigger, prepare func() (engine.Pipeline, string, error), opts ...schedule.PipelineOption) int64 {
	t.Helper()
	var updateID int64
	waitFor(t, "room to create "+name, func() bool {
		var err error
		updateID, err = service.Create(t.Context(), name, trigger, prepare, opts...)
		if errors.Is(err, schedule.ErrBusy) {
			return false
		}
		if err != nil || updateID == 0 {
			t.Fatalf("Create %s returned %d, %v", name, updateID, err)
		}
		return true
	})
	return updateID
}

// TestCreateIntoAnEmptyService: a service with no pipeline serves until it
// is stopped, and a created pipeline runs the update Create returned.
func TestCreateIntoAnEmptyService(t *testing.T) {
	lake := newLake(t)
	lake.drop(t, 4)
	runner := start(t, lake, func(context.Context, *schedule.Service) {})
	select {
	case err := <-runner.done:
		t.Fatalf("an empty service returned %v before it was stopped", err)
	case <-time.After(100 * time.Millisecond):
	}
	updateID, err := runner.svc.Create(t.Context(), "ingest", schedule.Every(time.Hour), revision(lake.ingest(), "r1"), schedule.Origin("sql", "ingest"))
	if err != nil || updateID == 0 {
		t.Fatalf("Create returned %d, %v", updateID, err)
	}
	deployed := runner.waitUpdate("ingest", func(update *observe.Update) bool { return update.ID == updateID && update.State.Done() }, "deployment")
	if deployed.Cause != observe.CauseManual || deployed.Reason != "deploy revision r1" || deployed.State != observe.UpdateCompleted || deployed.Rows != 4 {
		t.Fatalf("wrong update %+v", deployed.Summary())
	}
	if names := runner.svc.Names(); !slices.Equal(names, []string{"ingest"}) {
		t.Errorf("Names = %v", names)
	}
	info, _ := runner.svc.Info("ingest")
	if info == nil || info.Origin != "sql" || info.Path != "ingest" || info != runner.rec.Info("ingest") {
		t.Errorf("description %+v", info)
	}
	lake.drop(t, 2)
	if err := runner.svc.RunNow("ingest"); err != nil {
		t.Fatal(err)
	}
	runner.waitUpdate("ingest", func(update *observe.Update) bool { return update.ID > updateID && update.Rows == 2 }, "run now")
	if snapshot, _ := runner.svc.Snapshot("ingest"); snapshot.Trigger.Kind != "every" {
		t.Errorf("trigger %q", snapshot.Trigger)
	}
}

// TestCreateRefuses: a refused Create installs nothing and leaves the name
// free.
func TestCreateRefuses(t *testing.T) {
	lake := newLake(t)
	lake.drop(t, 1)
	runner := start(t, lake, func(ctx context.Context, service *schedule.Service) {
		mustAdd(t, ctx, service, ownIngest(t, lake, "first"), schedule.Manual())
	})
	service := runner.svc
	if _, err := service.Create(t.Context(), "first", schedule.Manual(), refusedBefore(t)); !errors.Is(err, schedule.ErrExists) {
		t.Errorf("Create of an existing name returned %v, want ErrExists", err)
	}
	if _, err := service.Create(t.Context(), "second", schedule.Once(), refusedBefore(t)); err == nil {
		t.Error("Create took a once trigger")
	}
	if _, err := service.Create(t.Context(), "second", schedule.Manual(), nil); err == nil {
		t.Error("Create took no callback")
	}
	second := ownIngest(t, lake, "second")
	clash := stream.NewPipeline("second", stream.Storage(filepath.Join(lake.storage, "first")))
	clash.StreamingTable("views", clash.ReadFiles("view_files", lake.landing+"/", stream.JSON))
	failures := map[string]func() (engine.Pipeline, string, error){
		"prepare":  func() (engine.Pipeline, string, error) { return nil, "", errors.New("disk full") },
		"nil":      func() (engine.Pipeline, string, error) { return nil, "r1", nil },
		"name":     revision(ownIngest(t, lake, "third"), "r1"),
		"revision": revision(second, ""),
		"clash":    revision(clash, "r1"),
	}
	for name, prepare := range failures {
		if updateID, err := service.Create(t.Context(), "second", schedule.Manual(), prepare); err == nil || updateID != 0 {
			t.Errorf("%s: Create returned %d, %v", name, updateID, err)
		}
	}
	if names := service.Names(); !slices.Equal(names, []string{"first"}) {
		t.Fatalf("Names = %v after refusals", names)
	}
	if _, ok := service.Snapshot("second"); ok {
		t.Error("a refused pipeline is visible")
	}
	createIdle(t, service, "second", schedule.Manual(), revision(second, "r2"))
}

// TestCreateRejectsConcurrentDuplicates: while a Create prepares, another
// Create of the name gets ErrExists and every other change waits its turn.
func TestCreateRejectsConcurrentDuplicates(t *testing.T) {
	lake := newLake(t)
	lake.drop(t, 2)
	runner := start(t, lake, func(ctx context.Context, service *schedule.Service) {
		mustAdd(t, ctx, service, ownIngest(t, lake, "first"), schedule.Manual())
	})
	service := runner.svc
	inside, release := make(chan struct{}), make(chan struct{})
	created := make(chan error, 1)
	var updateID int64
	go func() {
		var err error
		updateID, err = service.Create(t.Context(), "second", schedule.Manual(), func() (engine.Pipeline, string, error) {
			close(inside)
			<-release
			return ownIngest(t, lake, "second"), "r1", nil
		})
		created <- err
	}()
	<-inside
	if _, err := service.Create(t.Context(), "second", schedule.Manual(), refusedBefore(t)); !errors.Is(err, schedule.ErrExists) {
		t.Errorf("a second Create of the name returned %v, want ErrExists", err)
	}
	if _, err := service.Create(t.Context(), "third", schedule.Manual(), refusedBefore(t)); !errors.Is(err, schedule.ErrBusy) {
		t.Errorf("a Create of another name returned %v, want ErrBusy", err)
	}
	refuseBusy(t, service, "first")
	if err := service.FullRefresh("first"); !errors.Is(err, schedule.ErrBusy) {
		t.Errorf("FullRefresh returned %v, want ErrBusy", err)
	}
	if _, ok := service.Snapshot("second"); ok {
		t.Error("a pipeline being prepared is visible")
	}
	if err := service.RunNow("second"); !errors.Is(err, schedule.ErrUnknownPipeline) {
		t.Errorf("RunNow of a pipeline being prepared returned %v", err)
	}
	close(release)
	if err := <-created; err != nil {
		t.Fatal(err)
	}
	runner.waitUpdate("second", func(update *observe.Update) bool {
		return update.ID == updateID && update.State == observe.UpdateCompleted
	}, "deployment")
}

// TestCreateWiresDependencies: a pipeline that waited for a table nobody
// wrote depends on its writer once that is created, and the writer's
// commit wakes it.
func TestCreateWiresDependencies(t *testing.T) {
	lake := newLake(t)
	lake.drop(t, 6)
	runner := start(t, lake, func(ctx context.Context, service *schedule.Service) {
		mustAdd(t, ctx, service, lake.analytics(), schedule.Every(time.Hour))
	})
	runner.waitUpdate("analytics", func(update *observe.Update) bool { return update.State.Done() }, "startup")
	updateID := createIdle(t, runner.svc, "ingest", schedule.Every(time.Hour), revision(lake.ingest(), "r1"))
	runner.waitUpdate("ingest", func(update *observe.Update) bool {
		return update.ID == updateID && update.State == observe.UpdateCompleted
	}, "deployment")
	woken := runner.waitUpdate("analytics", func(update *observe.Update) bool {
		return update.Cause == observe.CauseUpstream && update.State == observe.UpdateCompleted && update.Rows > 0
	}, "upstream wake")
	if !strings.Contains(woken.Reason, "ingest") {
		t.Errorf("woken by %q", woken.Reason)
	}
	if snapshot, _ := runner.svc.Snapshot("analytics"); !slices.Equal(snapshot.Upstreams, []string{"ingest"}) {
		t.Errorf("analytics upstreams %v", snapshot.Upstreams)
	}
	if snapshot, _ := runner.svc.Snapshot("ingest"); !slices.Equal(snapshot.Downstreams, []string{"analytics"}) {
		t.Errorf("ingest downstreams %v", snapshot.Downstreams)
	}
}

// TestCreateQueuedUpdateCancels: Cancel stops the update Create queued,
// before it had a slot, and the pipeline stays.
func TestCreateQueuedUpdateCancels(t *testing.T) {
	lake := newLake(t)
	lake.drop(t, 2)
	started, release := make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	handler := onRunStarted{Handler: quiet().Handler(), once: &sync.Once{}, act: func() {
		close(started)
		<-release
	}}
	runner := start(t, lake, func(ctx context.Context, service *schedule.Service) {
		mustAdd(t, ctx, service, ownIngest(t, lake, "first"), schedule.Every(time.Hour))
	}, schedule.MaxConcurrentUpdates(1), schedule.EngineOptions(engine.Logger(slog.New(handler))))
	<-started
	updateID := createIdle(t, runner.svc, "second", schedule.Every(time.Hour), revision(ownIngest(t, lake, "second"), "r1"))
	waitFor(t, "the deployment to wait for a slot", func() bool {
		snapshot, _ := runner.svc.Snapshot("second")
		return snapshot.State == observe.PipelineQueued && snapshot.Queued != nil && snapshot.Queued.Reason == "waiting for a slot of the service (1 of 1 in use)"
	})
	canceled, err := runner.svc.Cancel("second")
	if err != nil || canceled != updateID {
		t.Fatalf("Cancel returned %d, %v, want %d", canceled, err, updateID)
	}
	unblock()
	ended := runner.waitUpdate("second", func(update *observe.Update) bool { return update.ID == updateID }, "canceled deployment")
	if ended.State != observe.UpdateCanceled {
		t.Errorf("deployment ended %s, want canceled", ended.State)
	}
	if names := runner.svc.Names(); !slices.Equal(names, []string{"first", "second"}) {
		t.Errorf("Names = %v", names)
	}
}

// TestCreateContinuesTheHistory: a pipeline created under a name that ran
// before continues its checkpoints and update numbers, as after a restart.
func TestCreateContinuesTheHistory(t *testing.T) {
	lake := newLake(t)
	lake.drop(t, 3)
	first := start(t, lake, func(ctx context.Context, service *schedule.Service) {
		mustAdd(t, ctx, service, lake.ingest(), schedule.Every(time.Hour))
	})
	before := first.waitUpdate("ingest", func(update *observe.Update) bool { return update.State == observe.UpdateCompleted }, "startup")
	first.shutdown()

	lake.drop(t, 2)
	second := start(t, lake, func(context.Context, *schedule.Service) {})
	updateID := createIdle(t, second.svc, "ingest", schedule.Every(time.Hour), revision(lake.ingest(), "r2"))
	if updateID != before.ID+1 {
		t.Errorf("the deployment is update %d, want %d after the stored history", updateID, before.ID+1)
	}
	deployed := second.waitUpdate("ingest", func(update *observe.Update) bool { return update.ID == updateID && update.State.Done() }, "deployment")
	if deployed.State != observe.UpdateCompleted || deployed.Rows != 2 {
		t.Errorf("deployment %+v, want the two new rows", deployed.Summary())
	}
	if history := second.updates("ingest"); len(history) != 2 || history[0].ID != before.ID {
		t.Errorf("history %d updates", len(history))
	}
}

// TestCreateKeepsABudgetHold: a name that its budget held when it last
// ran is held again when it is created.
func TestCreateKeepsABudgetHold(t *testing.T) {
	lake := newLake(t)
	lake.drop(t, 3)
	limit := budget.RowsPerEpochLimit(2, budget.Pause)
	first := start(t, lake, func(ctx context.Context, service *schedule.Service) {
		mustAdd(t, ctx, service, lake.budgeted(limit), schedule.Every(time.Hour))
	})
	first.waitBudget("ingest", func(view *observe.Budget) bool { return view.Held }, "budget hold")
	first.waitUpdate("ingest", func(update *observe.Update) bool { return update.State.Done() }, "startup")
	first.shutdown()

	second := start(t, lake, func(context.Context, *schedule.Service) {})
	createIdle(t, second.svc, "ingest", schedule.Every(time.Hour), revision(lake.budgeted(limit), "r2"))
	second.waitBudget("ingest", func(view *observe.Budget) bool { return view.Held }, "budget hold after Create")
	if err := second.svc.Resume("ingest"); err != nil {
		t.Fatal(err)
	}
}

// TestCreateNeedsARestartWithAMemoryLimit: the engine cannot add a
// pipeline to a memory limit it divided at start, and nothing is installed.
func TestCreateNeedsARestartWithAMemoryLimit(t *testing.T) {
	lake := newLake(t)
	runner := start(t, lake, func(context.Context, *schedule.Service) {}, schedule.EngineOptions(engine.MemoryLimit(256<<20)))
	_, err := runner.svc.Create(t.Context(), "ingest", schedule.Every(time.Hour), revision(lake.ingest(), "r1"))
	if !errors.Is(err, engine.ErrRestartNeeded) {
		t.Fatalf("Create returned %v, want engine.ErrRestartNeeded", err)
	}
	if names := runner.svc.Names(); len(names) != 0 {
		t.Errorf("Names = %v", names)
	}
}

// TestCreateAfterStop: a stopped service creates nothing.
func TestCreateAfterStop(t *testing.T) {
	lake := newLake(t)
	runner := start(t, lake, func(context.Context, *schedule.Service) {})
	runner.shutdown()
	if _, err := runner.svc.Create(t.Context(), "ingest", schedule.Every(time.Hour), refusedBefore(t)); !errors.Is(err, schedule.ErrStopped) {
		t.Errorf("Create after stop returned %v, want ErrStopped", err)
	}
}

// TestCreateManyAtOnce: Creates race with each other, with control calls
// and with running updates. Each gets its own update and runs it.
func TestCreateManyAtOnce(t *testing.T) {
	lake := newLake(t)
	lake.drop(t, 2)
	runner := start(t, lake, func(ctx context.Context, service *schedule.Service) {
		mustAdd(t, ctx, service, lake.ingest(), schedule.Every(10*time.Millisecond))
	})
	const count = 4
	ids := make([]int64, count)
	stop := make(chan struct{})
	var noise sync.WaitGroup
	noise.Go(func() {
		for {
			select {
			case <-stop:
				return
			default:
			}
			runner.svc.RunNow("ingest")
			runner.svc.Pipelines()
			time.Sleep(time.Millisecond)
		}
	})
	var creators sync.WaitGroup
	for i := range count {
		creators.Go(func() {
			name := fmt.Sprintf("own%d", i)
			ids[i] = createIdle(t, runner.svc, name, schedule.Every(time.Hour), revision(ownIngest(t, lake, name), "r1"))
		})
	}
	creators.Wait()
	close(stop)
	noise.Wait()
	for i := range count {
		name := fmt.Sprintf("own%d", i)
		runner.waitUpdate(name, func(update *observe.Update) bool {
			return update.ID == ids[i] && update.State == observe.UpdateCompleted
		}, "deployment")
	}
	if names := runner.svc.Names(); len(names) != count+1 {
		t.Errorf("Names = %v", names)
	}
}

func TestCreateClosesInterruptedUpdate(t *testing.T) {
	lake := newLake(t)
	lake.drop(t, 2)
	first := start(t, lake, func(ctx context.Context, service *schedule.Service) {
		mustAdd(t, ctx, service, lake.ingest(), schedule.Every(time.Hour))
	})
	first.waitUpdate("ingest", func(update *observe.Update) bool { return update.State == observe.UpdateCompleted }, "startup")
	first.shutdown()
	lastEvent := crashedRun(t, lake.checkpoints, "ingest")

	second := start(t, lake, func(context.Context, *schedule.Service) {})
	updateID := createIdle(t, second.svc, "ingest", schedule.Manual(), revision(lake.ingest(), "r2"))
	second.waitUpdate("ingest", func(update *observe.Update) bool { return update.ID == updateID && update.State.Done() }, "deployment")
	history := second.updates("ingest")
	if len(history) != 3 || updateID != 3 || history[2].State != observe.UpdateCompleted {
		t.Fatalf("unexpected history %v", summaries(history))
	}
	interrupted := history[1]
	if interrupted.State != observe.UpdateCanceled || interrupted.Rows != 1 || interrupted.Ended == nil || !interrupted.Ended.Equal(lastEvent) {
		t.Fatalf("interrupted update %+v, want cancellation at %v", interrupted.Summary(), lastEvent)
	}
}
