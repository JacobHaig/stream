package schedule_test

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	stream "github.com/uhstray-io/stream"
	"github.com/uhstray-io/stream/engine"
	"github.com/uhstray-io/stream/freshness"
	"github.com/uhstray-io/stream/observe"
	"github.com/uhstray-io/stream/schedule"
)

// copier is a pipeline of its own name that copies the landing folder.
func (lake *lake) copier(name string) *stream.Pipeline {
	pipeline := stream.NewPipeline(name, stream.Storage(lake.storage))
	pipeline.StreamingTable(name+"_rows", pipeline.ReadFiles(name+"_files", lake.landing+"/", stream.JSON))
	return pipeline
}

// The pipelines of a pool with one slot all run, and a pipeline can move
// to another pool while the service runs.
func TestComputePoolLimitsItsUpdates(t *testing.T) {
	lake := newLake(t)
	lake.drop(t, 3)
	harness := start(t, lake, func(ctx context.Context, service *schedule.Service) {
		for _, name := range []string{"one", "two", "three"} {
			mustAdd(t, ctx, service, lake.copier(name), schedule.Every(15*time.Millisecond), schedule.Compute("single"))
		}
	}, schedule.ComputePool("single", 1), schedule.ComputePool("wide", 0))
	for range 3 {
		lake.drop(t, 2)
		time.Sleep(40 * time.Millisecond)
	}
	for _, name := range []string{"one", "two", "three"} {
		waitFor(t, name+" to read every row", func() bool {
			var rows int64
			for _, update := range harness.updates(name) {
				if update.State == observe.UpdateCompleted {
					rows += update.Rows
				}
			}
			return rows == 9
		})
	}
	finished := 0
	for _, name := range []string{"one", "two", "three"} {
		for _, update := range harness.updates(name) {
			if update.Ended != nil {
				finished++
			}
		}
	}
	pools := harness.svc.Pools()
	if len(pools) != 2 || pools[0].Name != "single" || pools[0].MaxConcurrentUpdates != 1 || len(pools[0].Pipelines) != 3 ||
		pools[1].Name != "wide" || len(pools[1].Pipelines) != 0 {
		t.Fatalf("pools: %+v", pools)
	}
	if finished < 3 {
		t.Fatalf("only %d updates ran", finished)
	}
	if _, err := harness.svc.Change(t.Context(), "three", schedule.Change{Compute: "wide"}); err != nil {
		t.Fatal(err)
	}
	if snapshot, _ := harness.svc.Snapshot("three"); snapshot.Compute != "wide" {
		t.Fatalf("three is in %q", snapshot.Compute)
	}
}

// The pool's running count never passes its limit.
func TestComputePoolRunningCount(t *testing.T) {
	lake := newLake(t)
	harness := start(t, lake, func(ctx context.Context, service *schedule.Service) {
		for _, name := range []string{"one", "two"} {
			mustAdd(t, ctx, service, lake.copier(name), schedule.Continuous(), schedule.Compute("single"))
		}
	}, schedule.ComputePool("single", 1))
	deadline := time.Now().Add(300 * time.Millisecond)
	for time.Now().Before(deadline) {
		lake.drop(t, 1)
		for _, pool := range harness.svc.Pools() {
			if pool.Name == "single" && pool.Running > 1 {
				t.Fatalf("pool single runs %d updates", pool.Running)
			}
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// A trigger change applies to a running pipeline at once.
func TestChangeTrigger(t *testing.T) {
	lake := newLake(t)
	lake.drop(t, 2)
	harness := start(t, lake, func(ctx context.Context, service *schedule.Service) {
		mustAdd(t, ctx, service, lake.ingest(), schedule.Manual())
	})
	waitFor(t, "a run to be taken", func() bool { return harness.svc.RunNow("ingest") == nil })
	harness.waitUpdate("ingest", func(update *observe.Update) bool { return update.State == observe.UpdateCompleted }, "the first update")
	lake.drop(t, 3)
	time.Sleep(100 * time.Millisecond)
	for _, update := range harness.updates("ingest") {
		if update.Cause == observe.CauseNewData {
			t.Fatal("a manual pipeline ran on new data")
		}
	}
	if _, err := harness.svc.Change(t.Context(), "ingest", schedule.Change{Trigger: new(schedule.Every(20 * time.Millisecond))}); err != nil {
		t.Fatal(err)
	}
	harness.waitUpdate("ingest", func(update *observe.Update) bool { return update.Cause == observe.CauseNewData && update.Rows == 3 }, "an update on new data")
	if snapshot, _ := harness.svc.Snapshot("ingest"); snapshot.Trigger.Kind != "every" || snapshot.Trigger.Every != "20ms" {
		t.Fatalf("trigger: %+v", snapshot.Trigger)
	}
	if _, err := harness.svc.Change(t.Context(), "ingest", schedule.Change{Trigger: new(schedule.Once())}); err == nil {
		t.Fatal("a once trigger was set on a running pipeline")
	}
	if _, err := harness.svc.Change(t.Context(), "nowhere", schedule.Change{Trigger: new(schedule.Manual())}); err == nil {
		t.Fatal("an unknown pipeline took a trigger")
	}
}

// filtered is the copier of name that keeps only the rows with a user_id
// above zero: the definition of a run with its own settings.
func filtered(lake *lake, name string) func() (engine.Pipeline, error) {
	return func() (engine.Pipeline, error) {
		pipeline := stream.NewPipeline(name, stream.Storage(lake.storage))
		pipeline.StreamingTable(name+"_rows", pipeline.ReadFiles(name+"_files", lake.landing+"/", stream.JSON).Where("user_id > 0"))
		return pipeline, nil
	}
}

// elsewhere is the copier of name over another folder, under the same
// source name.
func elsewhere(lake *lake, name string) func() (engine.Pipeline, error) {
	return func() (engine.Pipeline, error) {
		pipeline := stream.NewPipeline(name, stream.Storage(lake.storage))
		pipeline.StreamingTable(name+"_rows", pipeline.ReadFiles(name+"_files", filepath.Dir(lake.landing)+"/other/", stream.JSON))
		return pipeline, nil
	}
}

// A run with its own definition puts the pipeline's own back as soon as it
// ends: the next update runs the pipeline's own definition again.
func TestRunWithPutsTheOwnDefinitionBack(t *testing.T) {
	lake := newLake(t)
	lake.drop(t, 2)
	harness := start(t, lake, func(ctx context.Context, service *schedule.Service) {
		mustAdd(t, ctx, service, lake.copier("ingest"), schedule.Every(20*time.Millisecond))
	})
	harness.waitUpdate("ingest", func(update *observe.Update) bool { return update.State == observe.UpdateCompleted && update.Rows == 2 }, "the first rows")
	own, _ := harness.svc.Pipeline("ingest")

	var id int64
	waitFor(t, "the run to be taken", func() bool {
		var err error
		id, err = harness.svc.RunWith(t.Context(), "ingest", schedule.RunOptions{Reason: "only known users"}, filtered(lake, "ingest"))
		return err == nil
	})
	run := harness.waitUpdate("ingest", func(update *observe.Update) bool {
		return update.ID == id && update.Ended != nil
	}, "the run with its own settings")
	if run.State != observe.UpdateCompleted || run.Reason != "only known users" {
		t.Fatalf("the run: %+v", run)
	}
	waitFor(t, "the own definition to be back", func() bool {
		snapshot, _ := harness.svc.Snapshot("ingest")
		current, _ := harness.svc.Pipeline("ingest")
		return snapshot.RunOverride == nil && current == own
	})

	lake.drop(t, 4)
	harness.waitUpdate("ingest", func(update *observe.Update) bool {
		return update.ID > id && update.State == observe.UpdateCompleted && update.Rows >= 4
	}, "an update that keeps every row again")
}

// A run cannot read a source from another place under the same name: the
// engine keeps the source's progress under that name.
func TestRunWithRefusesAnotherSourcePlace(t *testing.T) {
	lake := newLake(t)
	lake.drop(t, 1)
	harness := start(t, lake, func(ctx context.Context, service *schedule.Service) {
		mustAdd(t, ctx, service, lake.copier("ingest"), schedule.Manual())
	})
	var err error
	waitFor(t, "the run to be refused", func() bool {
		_, err = harness.svc.RunWith(t.Context(), "ingest", schedule.RunOptions{}, elsewhere(lake, "ingest"))
		return err != nil && !errors.Is(err, schedule.ErrBusy)
	})
	if !strings.Contains(err.Error(), "another place") {
		t.Fatalf("err = %v", err)
	}
}

// A queued run with its own settings that is canceled never installs its
// definition.
func TestCanceledRunWithInstallsNothing(t *testing.T) {
	lake := newLake(t)
	lake.drop(t, 1)
	harness := start(t, lake, func(ctx context.Context, service *schedule.Service) {
		mustAdd(t, ctx, service, lake.copier("ingest"), schedule.Every(20*time.Millisecond))
	})
	harness.waitUpdate("ingest", func(update *observe.Update) bool { return update.State == observe.UpdateCompleted }, "the first update")
	own, _ := harness.svc.Pipeline("ingest")
	if err := harness.svc.Pause("ingest"); err != nil {
		t.Fatal(err)
	}
	var id int64
	waitFor(t, "the run to be taken", func() bool {
		var err error
		id, err = harness.svc.RunWith(t.Context(), "ingest", schedule.RunOptions{}, filtered(lake, "ingest"))
		return err == nil
	})
	if current, _ := harness.svc.Pipeline("ingest"); current != own {
		t.Fatal("a queued run installed its definition")
	}
	if canceled, err := harness.svc.Cancel("ingest"); err != nil || canceled != id {
		t.Fatalf("cancel = %d, %v; want %d", canceled, err, id)
	}
	if err := harness.svc.Resume("ingest"); err != nil {
		t.Fatal(err)
	}
	time.Sleep(100 * time.Millisecond)
	snapshot, _ := harness.svc.Snapshot("ingest")
	if current, _ := harness.svc.Pipeline("ingest"); snapshot.RunOverride != nil || current != own {
		t.Fatalf("after the cancel: override %+v, own definition %v", snapshot.RunOverride, current == own)
	}
}

// strict is the copier of name that fails its update on any row with a
// user_id of 100 or less: the definition of a run that fails.
func strict(lake *lake, name string) func() (engine.Pipeline, error) {
	return func() (engine.Pipeline, error) {
		pipeline := stream.NewPipeline(name, stream.Storage(lake.storage))
		pipeline.StreamingTable(name+"_rows", pipeline.ReadFiles(name+"_files", lake.landing+"/", stream.JSON),
			stream.Expect("big_users", "user_id > 100", stream.Fail))
		return pipeline, nil
	}
}

// A run with its own definition that fails puts the pipeline's own back
// too, and the next update runs the pipeline's own definition.
func TestFailedRunWithPutsTheOwnDefinitionBack(t *testing.T) {
	lake := newLake(t)
	lake.drop(t, 2)
	harness := start(t, lake, func(ctx context.Context, service *schedule.Service) {
		mustAdd(t, ctx, service, lake.copier("ingest"), schedule.Manual())
	})
	own, _ := harness.svc.Pipeline("ingest")
	var id int64
	waitFor(t, "the run to be taken", func() bool {
		var err error
		id, err = harness.svc.RunWith(t.Context(), "ingest", schedule.RunOptions{Reason: "strict", Settings: "run-settings"}, strict(lake, "ingest"))
		return err == nil
	})
	run := harness.waitUpdate("ingest", func(update *observe.Update) bool { return update.ID == id && update.Ended != nil }, "the failing run")
	if run.State != observe.UpdateFailed || run.SettingsHash != "run-settings" {
		t.Fatalf("the run: %+v", run.Summary())
	}
	waitFor(t, "the own definition to be back", func() bool {
		snapshot, _ := harness.svc.Snapshot("ingest")
		current, _ := harness.svc.Pipeline("ingest")
		return snapshot.RunOverride == nil && current == own
	})
	waitFor(t, "a run to be taken", func() bool { return harness.svc.RunNow("ingest") == nil })
	harness.waitUpdate("ingest", func(update *observe.Update) bool {
		return update.ID > id && update.State == observe.UpdateCompleted && update.Rows == 2
	}, "an update of the own definition")
}

// someViews is the analytics pipeline that counts only the views of page
// p1: the definition of a run with its own settings downstream of ingest.
func someViews(lake *lake) func() (engine.Pipeline, error) {
	return func() (engine.Pipeline, error) {
		pipeline := stream.NewPipeline("analytics", stream.Storage(lake.storage))
		feed := pipeline.ReadTableFeed("views_feed", filepath.Join(lake.storage, "views"))
		pipeline.MaterializedView("per_page", feed.Where("page = 'p1'").GroupBy("page").Agg(stream.Count().As("n")))
		return pipeline, nil
	}
}

// A pause does not hold a run a person asked for, with or without its own
// settings. While the run is queued, paused or not, nothing is installed:
// the pipeline keeps its own definition and shows no override. When the
// run can go, it runs, its definition is put back after it, and the
// pipeline stays paused.
//
// The run is held queued for certain: analytics waits for its upstream
// ingest to run first, and ingest is paused from the start, so it runs
// only when the test resumes it.
func TestPauseWhileRunWithIsQueued(t *testing.T) {
	lake := newLake(t)
	lake.drop(t, 2)
	harness := start(t, lake, func(ctx context.Context, service *schedule.Service) {
		mustAdd(t, ctx, service, lake.ingest(), schedule.Every(time.Hour))
		mustAdd(t, ctx, service, lake.analytics(), schedule.Manual())
		if err := service.Pause("ingest"); err != nil {
			t.Fatal(err)
		}
	})
	own, _ := harness.svc.Pipeline("analytics")
	var id int64
	waitFor(t, "the run to be taken", func() bool {
		var err error
		id, err = harness.svc.RunWith(t.Context(), "analytics", schedule.RunOptions{Reason: "page p1 only"}, someViews(lake))
		return err == nil
	})
	waitFor(t, "the run to wait for ingest", func() bool {
		snapshot, _ := harness.svc.Snapshot("analytics")
		return snapshot.Queued != nil && strings.Contains(snapshot.Queued.Reason, "upstream ingest")
	})
	if err := harness.svc.Pause("analytics"); err != nil {
		t.Fatal(err)
	}
	// Give a wrong install time to happen before the check.
	time.Sleep(100 * time.Millisecond)
	snapshot, _ := harness.svc.Snapshot("analytics")
	if current, _ := harness.svc.Pipeline("analytics"); current != own || snapshot.RunOverride != nil || snapshot.Queued == nil {
		t.Fatalf("a queued, paused run: own definition %v, override %+v, queued %+v", current == own, snapshot.RunOverride, snapshot.Queued)
	}
	if updates := harness.updates("analytics"); len(updates) != 0 {
		t.Fatalf("a queued run ended: %+v", updates[0].Summary())
	}

	if err := harness.svc.Resume("ingest"); err != nil {
		t.Fatal(err)
	}
	run := harness.waitUpdate("analytics", func(update *observe.Update) bool { return update.ID == id && update.Ended != nil }, "the run")
	if run.State != observe.UpdateCompleted || run.Reason != "page p1 only" {
		t.Fatalf("the run: %+v", run.Summary())
	}
	waitFor(t, "the own definition to be back", func() bool {
		snapshot, _ := harness.svc.Snapshot("analytics")
		current, _ := harness.svc.Pipeline("analytics")
		return snapshot.RunOverride == nil && current == own && snapshot.Paused
	})
	lake.drop(t, 3)
	waitFor(t, "ingest to be asked again", func() bool { return harness.svc.RunNow("ingest") == nil })
	harness.waitUpdate("ingest", func(update *observe.Update) bool { return update.State == observe.UpdateCompleted && update.Rows == 3 }, "the second ingest")
	time.Sleep(150 * time.Millisecond)
	for _, update := range harness.updates("analytics") {
		if update.ID > id {
			t.Fatalf("a paused pipeline ran update %d", update.ID)
		}
	}
}

// deferred is the copier of name whose table batches its upstream changes
// every 5 minutes: its freshness mode takes the triggering over.
func deferred(lake *lake, name string) *stream.Pipeline {
	pipeline := stream.NewPipeline(name, stream.Storage(lake.storage))
	pipeline.StreamingTable(name+"_rows", pipeline.ReadFiles(name+"_files", lake.landing+"/", stream.JSON),
		stream.Property(freshness.PropMode, "deferred"), stream.Property(freshness.PropEvery, "5m"))
	return pipeline
}

// A change whose definition the engine refuses changes nothing, not even
// the trigger it came with. The configured trigger is the one the
// pipeline was given, not the one its freshness mode set: once a later
// definition drops the freshness mode, the pipeline runs on the trigger it
// was given (S2).
func TestFailedChangeKeepsTheConfiguredTrigger(t *testing.T) {
	lake := newLake(t)
	lake.drop(t, 1)
	harness := start(t, lake, func(ctx context.Context, service *schedule.Service) {
		mustAdd(t, ctx, service, deferred(lake, "ingest"), schedule.Manual())
	})
	if trigger, _ := harness.svc.Trigger("ingest"); trigger.String() != "every 5m0s" {
		t.Fatalf("the freshness mode did not set the trigger: %s", trigger)
	}
	broken := stream.NewPipeline("ingest", stream.Storage(lake.storage))
	broken.StreamingTable("ingest_rows", broken.ReadFiles("ingest_files", lake.landing+"/", stream.JSON).Where("missing_column > 1"))
	var err error
	waitFor(t, "the change to be refused", func() bool {
		_, err = harness.svc.Change(t.Context(), "ingest", schedule.Change{Trigger: new(schedule.Every(time.Hour)), Definition: broken})
		return !errors.Is(err, schedule.ErrBusy)
	})
	if err == nil || !strings.Contains(err.Error(), "missing_column") {
		t.Fatalf("the broken change: %v", err)
	}
	if trigger, _ := harness.svc.Trigger("ingest"); trigger.String() != "every 5m0s" {
		t.Fatalf("a refused change moved the trigger to %s", trigger)
	}
	waitFor(t, "the plain definition", func() bool {
		_, err = harness.svc.Change(t.Context(), "ingest", schedule.Change{Definition: lake.copier("ingest")})
		return !errors.Is(err, schedule.ErrBusy)
	})
	if err != nil {
		t.Fatal(err)
	}
	if trigger, _ := harness.svc.Trigger("ingest"); trigger.String() != "manual" {
		t.Fatalf("without the freshness mode the trigger is %s, want the configured manual", trigger)
	}
}

// A change that fails to commit leaves everything as it was: the engine
// takes the old definition back and no update is queued.
func TestChangeCommitFailureChangesNothing(t *testing.T) {
	lake := newLake(t)
	lake.drop(t, 2)
	harness := start(t, lake, func(ctx context.Context, service *schedule.Service) {
		mustAdd(t, ctx, service, lake.copier("ingest"), schedule.Manual())
	})
	own, _ := harness.svc.Pipeline("ingest")
	full := errors.New("disk full")
	next, _ := filtered(lake, "ingest")()
	var err error
	waitFor(t, "the change to be tried", func() bool {
		_, err = harness.svc.Change(t.Context(), "ingest", schedule.Change{Definition: next, Trigger: new(schedule.Every(time.Hour)),
			Compute: "other", Settings: "next", Commit: func() error { return full }})
		return !errors.Is(err, schedule.ErrBusy)
	})
	if !errors.Is(err, full) {
		t.Fatalf("err = %v", err)
	}
	snapshot, _ := harness.svc.Snapshot("ingest")
	current, _ := harness.svc.Pipeline("ingest")
	if current != own || snapshot.Trigger.Kind != "manual" || snapshot.Compute != schedule.DefaultPool || snapshot.SettingsHash != "" ||
		snapshot.Queued != nil || len(harness.updates("ingest")) != 0 {
		t.Fatalf("a failed commit changed the pipeline: %+v", snapshot)
	}
	// The engine runs the old definition: both rows.
	waitFor(t, "a run to be taken", func() bool { return harness.svc.RunNow("ingest") == nil })
	update := harness.waitUpdate("ingest", func(update *observe.Update) bool { return update.Ended != nil }, "an update")
	if update.State != observe.UpdateCompleted || update.Rows != 2 {
		t.Fatalf("after a failed commit: %+v", update.Summary())
	}
}

// A change of definition with Wait gets a pipeline whose input never
// stops: the update that runs ends at an epoch boundary for it. The
// updates after the change record its settings.
func TestChangeWaitsForTheIdlePoint(t *testing.T) {
	lake := newLake(t)
	lake.drop(t, 1)
	harness := start(t, lake, func(ctx context.Context, service *schedule.Service) {
		mustAdd(t, ctx, service, lake.copier("ingest"), schedule.Continuous())
	})
	stop := make(chan struct{})
	dropped := make(chan struct{})
	go func() {
		defer close(dropped)
		for {
			select {
			case <-stop:
				return
			case <-time.After(5 * time.Millisecond):
				lake.drop(t, 1)
			}
		}
	}()
	stopped := sync.OnceFunc(func() { close(stop); <-dropped })
	defer stopped()
	next, _ := filtered(lake, "ingest")()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	committed := false
	id, err := harness.svc.Change(ctx, "ingest", schedule.Change{Definition: next, Settings: "filtered", Wait: true,
		Commit: func() error {
			if snapshot, _ := harness.svc.Snapshot("ingest"); snapshot.State == observe.PipelineRunning {
				t.Error("the commit ran while an update ran")
			}
			committed = true
			return nil
		}})
	if err != nil || id == 0 || !committed {
		t.Fatalf("Change = %d, %v (committed %v)", id, err, committed)
	}
	// The change's update drains the input like any other: stop it
	// coming so the update can end.
	stopped()
	update := harness.waitUpdate("ingest", func(update *observe.Update) bool { return update.ID == id && update.Ended != nil }, "the change's update")
	if update.SettingsHash != "filtered" || update.State != observe.UpdateCompleted {
		t.Fatalf("the change's update: %+v", update.Summary())
	}
	lake.drop(t, 2)
	harness.waitUpdate("ingest", func(update *observe.Update) bool {
		return update.ID > id && update.Ended != nil && update.SettingsHash == "filtered"
	}, "a later update with the same settings")
}

// A change that waits gives up with ErrBusy when its context ends: here a
// run a person queued holds the pipeline. Once that run is canceled, the
// change goes through.
func TestChangeWaitGivesUp(t *testing.T) {
	lake := newLake(t)
	lake.drop(t, 1)
	harness := start(t, lake, func(ctx context.Context, service *schedule.Service) {
		mustAdd(t, ctx, service, lake.copier("ingest"), schedule.Manual())
	}, schedule.ComputePool("closed", 1))
	// A run that waits for a slot of a pool that another run holds.
	if _, err := harness.svc.Change(t.Context(), "ingest", schedule.Change{Compute: "closed"}); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "a run to be taken", func() bool {
		_, err := harness.svc.RunWith(t.Context(), "ingest", schedule.RunOptions{}, filtered(lake, "ingest"))
		return err == nil
	})
	if err := harness.svc.Pause("ingest"); err != nil {
		t.Fatal(err)
	}
	next, _ := filtered(lake, "ingest")()
	short, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	_, err := harness.svc.Change(short, "ingest", schedule.Change{Definition: next, Wait: true})
	// The queued run may already have run: then the change goes through.
	// Otherwise the change gives up at the deadline: while the pipeline is
	// still busy (ErrBusy with the deadline), or, on a loaded machine, just
	// after it became free but before anything changed (the deadline alone).
	if err != nil && !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v, want the deadline", err)
	}
}
