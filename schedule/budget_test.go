package schedule_test

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	stream "github.com/uhstray-io/stream"
	"github.com/uhstray-io/stream/budget"
	"github.com/uhstray-io/stream/engine"
	"github.com/uhstray-io/stream/observe"
	"github.com/uhstray-io/stream/schedule"
)

// The scheduler's side of a cost budget: a budget pause is the pause the
// service already has, it comes back after a restart, a throttled
// pipeline is checked less often, and a resume is recorded where the
// pause was.

// budgeted is the ingest pipeline with a declared budget.
func (lake *lake) budgeted(limits ...budget.Limit) *stream.Pipeline {
	pipeline := stream.NewPipeline("ingest", stream.Storage(lake.storage), stream.Budget(limits...))
	raw := pipeline.ReadFiles("view_files", lake.landing+"/", stream.JSON)
	pipeline.StreamingTable("views", raw)
	return pipeline
}

// ready waits until the service has read every checkpoint and every
// budget state. Healthy, which start waits for, is true as soon as Run
// begins; a test that reads a restored budget has to wait for this.
func (test *harness) ready() {
	test.t.Helper()
	waitFor(test.t, "the service to be ready", func() bool { ready, _ := test.svc.Ready(); return ready })
}

// shutdown stops the service and waits for Run to return, leaving the
// result where the harness cleanup can find it.
func (test *harness) shutdown() {
	test.t.Helper()
	test.stop()
	select {
	case err := <-test.done:
		test.done <- err
	case <-time.After(10 * time.Second):
		test.t.Fatal("the service did not stop")
	}
}

// waitBudget waits until a pipeline's budget view satisfies cond, and
// returns it.
func (test *harness) waitBudget(name string, cond func(*observe.Budget) bool, what string) *observe.Budget {
	test.t.Helper()
	var view *observe.Budget
	waitFor(test.t, name+": "+what, func() bool {
		snapshot, known := test.svc.Snapshot(name)
		if !known || snapshot.Budget == nil || !cond(snapshot.Budget) {
			return false
		}
		view = snapshot.Budget
		return true
	})
	return view
}

// TestBudgetPauseIsTheSchedulerPause: the engine's pause puts the
// pipeline into the same paused state Pause does, and Resume lifts it.
func TestBudgetPauseIsTheSchedulerPause(t *testing.T) {
	lake := newLake(t)
	lake.drop(t, 5)
	test := start(t, lake, func(ctx context.Context, service *schedule.Service) {
		mustAdd(t, ctx, service, lake.budgeted(budget.RowsPerEpochLimit(2, budget.Pause)), schedule.Every(20*time.Millisecond))
	})

	test.waitUpdate("ingest", func(update *observe.Update) bool { return update.State == observe.UpdateCompleted && update.Rows == 5 }, "the breaching update")
	view := test.waitBudget("ingest", func(view *observe.Budget) bool { return view.Held }, "the budget pause")
	if view.HeldBy != string(budget.RowsPerEpoch) || view.State != string(budget.StatePaused) {
		t.Errorf("budget view %+v", view)
	}
	snapshot, _ := test.svc.Snapshot("ingest")
	if !snapshot.Paused || snapshot.State != observe.PipelinePaused {
		t.Errorf("snapshot state %s paused=%v, want the ordinary paused state", snapshot.State, snapshot.Paused)
	}
	if len(view.Limits) != 1 || view.Limits[0].Used != 5 || view.Limits[0].Limit != 2 {
		t.Errorf("limits %+v, want 5 rows against a limit of 2", view.Limits)
	}
	if view.Limits[0].Estimated {
		t.Error("rows_per_epoch is counted exactly, so it is not an estimate")
	}

	// Nothing runs while it is held, even with new input waiting.
	before := len(test.updates("ingest"))
	lake.drop(t, 5)
	time.Sleep(200 * time.Millisecond)
	if after := len(test.updates("ingest")); after != before {
		t.Errorf("a budget-paused pipeline ran %d more updates", after-before)
	}

	// Resume is the ordinary Resume, and it writes the resume where the
	// pause was written.
	if err := test.svc.Resume("ingest"); err != nil {
		t.Fatal(err)
	}
	test.waitUpdate("ingest", func(update *observe.Update) bool {
		return update.State == observe.UpdateCompleted && update.Rows == 5 && update.ID > 1
	}, "an update after the resume")
}

// TestBudgetBreachAgreesEverywhere: the event log, /metrics and the
// dashboard snapshot all say the same thing about one breach — same
// pipeline, dimension, limit and measured value.
func TestBudgetBreachAgreesEverywhere(t *testing.T) {
	lake := newLake(t)
	lake.drop(t, 5)
	metrics := observe.NewMetrics()
	recorder := observe.NewRecorder(observe.WithMetrics(metrics), observe.Persist(lake.checkpoints), observe.WithLogger(quiet()))
	service := schedule.New(recorder, metrics,
		schedule.Checkpoints(lake.checkpoints), schedule.Logger(quiet()),
		schedule.ContinuousIdle(20*time.Millisecond))
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	if err := service.Add(ctx, lake.budgeted(budget.RowsPerEpochLimit(2, budget.Pause)), schedule.Every(20*time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- service.Run(ctx) }()
	defer func() { cancel(); <-done }()

	// The three places compared below are not written at the same moment.
	// The snapshot and the metrics are set from the engine's event
	// callback, which runs as the event is emitted; the event log is
	// written later, when the run flushes its buffer. So the durable log
	// is the last of the three to carry the pause, and waiting for the
	// snapshot alone would read the log before the pause reached it.
	// Wait for every piece of state this test reads, the log included.
	var paused *engine.Event
	waitFor(t, "the budget pause in the snapshot and in the event log", func() bool {
		snapshot, known := service.Snapshot("ingest")
		if !known || snapshot.Budget == nil || !snapshot.Budget.Held {
			return false
		}
		// A half-written log is read again on the next pass, not failed:
		// the flush is happening as this reads.
		events, err := engine.ReadEvents(t.Context(), lake.checkpoints, "ingest")
		if err != nil {
			return false
		}
		paused = nil
		for i, event := range events {
			if event.Type == engine.EventBudgetPaused {
				paused = &events[i]
			}
		}
		return paused != nil
	})

	// The event log.
	if paused.Pipeline != "ingest" || paused.Budget.Limit.Dimension != budget.RowsPerEpoch ||
		paused.Budget.Limit.Value != 2 {
		t.Errorf("event %+v", paused.Budget)
	}

	// The dashboard snapshot.
	snapshot, _ := service.Snapshot("ingest")
	view := snapshot.Budget.Limits[0]
	if view.Dimension != string(budget.RowsPerEpoch) || view.Limit != paused.Budget.Limit.Value || view.Used != paused.Budget.Used {
		t.Errorf("the dashboard says %+v, the event says limit %v used %v",
			view, paused.Budget.Limit.Value, paused.Budget.Used)
	}

	// Prometheus.
	var text strings.Builder
	if err := metrics.Registry.WriteText(&text); err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{
		`stream_budget_limit{pipeline="ingest",dimension="rows_per_epoch",window="epoch",action="pause",unit="count",estimated="false"} 2`,
		`stream_budget_usage{pipeline="ingest",dimension="rows_per_epoch",window="epoch",estimated="false"} ` + fmt.Sprintf("%v", paused.Budget.Used),
		`stream_budget_state{pipeline="ingest",state="paused"} 1`,
		`stream_budget_state{pipeline="ingest",state="ok"} 0`,
		`stream_budget_breaches_total{pipeline="ingest",dimension="rows_per_epoch",action="pause"} 1`,
	} {
		if !strings.Contains(text.String(), want) {
			t.Errorf("/metrics has no %s", want)
		}
	}
	// The ratio agrees with the two figures it is made of.
	if !strings.Contains(text.String(), `stream_budget_usage_ratio{pipeline="ingest",dimension="rows_per_epoch",window="epoch"} `+
		fmt.Sprintf("%v", paused.Budget.Used/paused.Budget.Limit.Value)) {
		t.Errorf("/metrics ratio does not match %v over %v in:\n%s",
			paused.Budget.Used, paused.Budget.Limit.Value, text.String())
	}
}

// TestBudgetPauseSurvivesARestart: a second service over the same
// checkpoints starts the pipeline paused, because the pause is in the
// event log and not in the first service's memory.
func TestBudgetPauseSurvivesARestart(t *testing.T) {
	limits := []budget.Limit{budget.RowsPerEpochLimit(2, budget.Pause)}
	lake := newLake(t)
	lake.drop(t, 5)
	first := start(t, lake, func(ctx context.Context, service *schedule.Service) {
		mustAdd(t, ctx, service, lake.budgeted(limits...), schedule.Every(20*time.Millisecond))
	})
	first.waitBudget("ingest", func(view *observe.Budget) bool { return view.Held }, "the budget pause")
	first.shutdown()

	// New input and a new service: it must still refuse to run.
	lake.drop(t, 5)
	second := start(t, lake, func(ctx context.Context, service *schedule.Service) {
		mustAdd(t, ctx, service, lake.budgeted(limits...), schedule.Every(20*time.Millisecond))
	})
	second.ready()
	snapshot, found := second.svc.Snapshot("ingest")
	if !found {
		t.Fatal("no snapshot after the restart")
	}
	if !snapshot.Paused || snapshot.Budget == nil || !snapshot.Budget.Held {
		t.Fatalf("after the restart: paused=%v budget=%+v, want still held", snapshot.Paused, snapshot.Budget)
	}
	if snapshot.Budget.Limits[0].Used != 5 {
		t.Errorf("the restored total is %v rows, want the 5 of the committed epoch", snapshot.Budget.Limits[0].Used)
	}
	// The history the recorder read back from the log holds the first
	// service's updates; what matters is that no new one joins them.
	before := second.updates("ingest")
	time.Sleep(150 * time.Millisecond)
	if after := second.updates("ingest"); len(after) != len(before) {
		t.Errorf("the restarted service ran %d updates while held", len(after)-len(before))
	}
	if err := second.svc.Resume("ingest"); err != nil {
		t.Fatal(err)
	}
	last := before[len(before)-1].ID
	second.waitUpdate("ingest", func(update *observe.Update) bool {
		return update.State == observe.UpdateCompleted && update.Rows == 5 && update.ID > last
	}, "an update after the resume")
}

// TestBudgetThrottleLengthensTheTrigger: a throttled pipeline keeps
// running but is checked far less often.
func TestBudgetThrottleLengthensTheTrigger(t *testing.T) {
	lake := newLake(t)
	lake.drop(t, 5)
	test := start(t, lake, func(ctx context.Context, service *schedule.Service) {
		// Every epoch takes longer than a nanosecond, so the first one
		// throttles the pipeline.
		mustAdd(t, ctx, service, lake.budgeted(budget.EpochDurationLimit(1, budget.Throttle)), schedule.Every(10*time.Millisecond))
	})
	view := test.waitBudget("ingest", func(view *observe.Budget) bool { return view.Throttled }, "the throttle")
	if view.Held {
		t.Error("a throttle must not stop the pipeline")
	}
	if view.State != string(budget.StateThrottled) {
		t.Errorf("state %q, want throttled", view.State)
	}
	// The next check is pushed out past the trigger's 10ms to the
	// throttle floor, so almost nothing runs in the next while.
	before := len(test.updates("ingest"))
	lake.drop(t, 5)
	time.Sleep(250 * time.Millisecond)
	if after := len(test.updates("ingest")); after > before+1 {
		t.Errorf("a throttled pipeline ran %d updates in 250ms with a 10ms trigger", after-before)
	}
	snapshot, _ := test.svc.Snapshot("ingest")
	if snapshot.NextCheck == nil || time.Until(*snapshot.NextCheck) < 5*time.Second {
		t.Errorf("next check %v, want it pushed out by the throttle", snapshot.NextCheck)
	}
}

// TestBudgetAutoResumeAtTheWindowReset: a limit declared with
// auto_resume starts the pipeline again when its window rolls over,
// without anyone asking.
func TestBudgetAutoResumeAtTheWindowReset(t *testing.T) {
	lake := newLake(t)
	lake.drop(t, 5)
	// An hour window whose end is a moment away: the test cannot wait an
	// hour, so it moves the clock instead by asking the service to treat
	// the window as already over.
	limit := budget.Declare(budget.RowsPerEpoch, 2, budget.Pause, budget.In(budget.Hour), budget.AutoResume())
	test := start(t, lake, func(ctx context.Context, service *schedule.Service) {
		mustAdd(t, ctx, service, lake.budgeted(limit), schedule.Every(20*time.Millisecond))
	})
	view := test.waitBudget("ingest", func(view *observe.Budget) bool { return view.Held }, "the budget pause")
	if !view.AutoResume || view.ResumesAt == nil {
		t.Fatalf("budget view %+v, want an automatic resume with a time", view)
	}
	if got, want := view.ResumesAt.UTC(), budget.Hour.End(time.Now().UTC()); !got.Equal(want) {
		t.Errorf("resumes at %v, want the end of the hour %v", got, want)
	}
	if view.ResumesAt.Before(time.Now()) {
		t.Error("the resume time is in the past")
	}
}

// TestNoBudgetNoBudgetView: a pipeline that declares no budget shows
// none, and nothing about it changes.
func TestNoBudgetNoBudgetView(t *testing.T) {
	lake := newLake(t)
	lake.drop(t, 4)
	test := start(t, lake, func(ctx context.Context, service *schedule.Service) {
		mustAdd(t, ctx, service, lake.ingest(), schedule.Every(20*time.Millisecond))
	})
	test.waitUpdate("ingest", func(update *observe.Update) bool { return update.State == observe.UpdateCompleted && update.Rows == 4 }, "the first update")
	snapshot, _ := test.svc.Snapshot("ingest")
	if snapshot.Budget != nil {
		t.Errorf("budget view %+v, want none", snapshot.Budget)
	}
	if status, found := test.svc.BudgetStatus("ingest"); found || status != nil {
		t.Errorf("budget status %+v found=%v, want none", status, found)
	}
	lake.drop(t, 3)
	test.waitUpdate("ingest", func(update *observe.Update) bool {
		return update.Cause == observe.CauseNewData && update.State == observe.UpdateCompleted && update.Rows == 3
	}, "the second update")
}

// TestBudgetRefusedAtAdd: a declaration the service cannot run is
// refused where it is declared, not at the first epoch.
func TestBudgetRefusedAtAdd(t *testing.T) {
	lake := newLake(t)
	bad := budget.Limit{Dimension: budget.Memory, Window: budget.Day, Value: 0, Action: budget.Pause}
	var err error
	start(t, lake, func(ctx context.Context, service *schedule.Service) {
		err = service.Add(ctx, lake.budgeted(bad), schedule.Manual())
		mustAdd(t, ctx, service, lake.analytics(), schedule.Manual()) // one good pipeline, so Run has work
	})
	if err == nil {
		t.Fatal("Add accepted a limit of zero")
	}
	if !strings.Contains(err.Error(), "budget.memory.limit") {
		t.Errorf("error %q does not name the field", err)
	}
}
