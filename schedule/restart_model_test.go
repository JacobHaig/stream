package schedule_test

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/uhstray-io/stream/engine"
	"github.com/uhstray-io/stream/observe"
	"github.com/uhstray-io/stream/schedule"
)

// pipelineView is what the dashboard shows of one pipeline's run model:
// the pipeline list's last update, current update and sparkline, the
// update list, and every update in detail. The rest of a pipeline's
// snapshot (its state, error, next check) is the scheduler's own state
// and not built from the event log.
type pipelineView struct {
	Name          string
	LastUpdate    *observe.Update
	CurrentUpdate *observe.Update
	Sparkline     []observe.UpdatePoint
	Updates       []observe.Update
	Detail        []*observe.Update
}

func viewModel(service *schedule.Service) []pipelineView {
	recorder := service.Recorder()
	var views []pipelineView
	for _, pipeline := range service.Pipelines() {
		views = append(views, pipelineView{Name: pipeline.Name, LastUpdate: pipeline.LastUpdate,
			CurrentUpdate: pipeline.CurrentUpdate, Sparkline: pipeline.History,
			Updates: recorder.Updates(pipeline.Name, 0, 1000), Detail: recorder.History(pipeline.Name)})
	}
	return views
}

// sameJSON fails the test unless want and got encode to the same JSON,
// which is what the dashboard reads, and shows where they first differ.
func sameJSON(t *testing.T, what string, want, got any) {
	t.Helper()
	wantJSON, err := json.MarshalIndent(want, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	gotJSON, err := json.MarshalIndent(got, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	if string(wantJSON) == string(gotJSON) {
		return
	}
	wantLines, gotLines := strings.Split(string(wantJSON), "\n"), strings.Split(string(gotJSON), "\n")
	for index := range max(len(wantLines), len(gotLines)) {
		wantLine, gotLine := "<end>", "<end>"
		if index < len(wantLines) {
			wantLine = wantLines[index]
		}
		if index < len(gotLines) {
			gotLine = gotLines[index]
		}
		if wantLine != gotLine {
			from := max(index-6, 0)
			t.Fatalf("%s differs at line %d, after:\n%s\nwant: %s\ngot:  %s", what, index+1,
				strings.Join(wantLines[from:index], "\n"), wantLine, gotLine)
		}
	}
}

// stopService stops a harness's service and waits for Run to return.
func stopService(t *testing.T, harness *harness) {
	t.Helper()
	harness.stop()
	select {
	case err := <-harness.done:
		harness.done <- err // the harness cleanup waits for it too
	case <-time.After(20 * time.Second):
		t.Fatal("the service did not stop")
	}
}

// waitReady waits until a service has loaded its history and read the
// event log.
func waitReady(t *testing.T, harness *harness) {
	t.Helper()
	waitFor(t, "the service to be ready", func() bool {
		ready, _ := harness.svc.Ready()
		return ready
	})
}

// waitIdle waits until no pipeline runs or waits to run an update.
func waitIdle(t *testing.T, harness *harness) {
	t.Helper()
	waitFor(t, "every update to end", func() bool {
		for _, pipeline := range harness.svc.Pipelines() {
			if pipeline.CurrentUpdate != nil || pipeline.Queued != nil {
				return false
			}
		}
		return true
	})
}

// TestRestartShowsTheSameHistory: the dashboard's run model is built from
// the durable event log, so a service started on the lake another one ran
// shows the history that one showed: the same updates under the same ids,
// with the same causes, reasons, states, rows, bytes and errors, and none
// twice.
func TestRestartShowsTheSameHistory(t *testing.T) {
	lake := newLake(t)
	// tiers reads a landing folder of its own, with rows that have no
	// columns: it cannot bind the columns it selects, so it waits.
	tiersLake := *lake
	tiersLake.landing = filepath.Join(filepath.Dir(lake.landing), "tiers-landing")
	if err := os.MkdirAll(tiersLake.landing, 0o755); err != nil {
		t.Fatal(err)
	}
	writeColumnless(t, &tiersLake, "part-000.json")
	add := func(ctx context.Context, service *schedule.Service) {
		mustAdd(t, ctx, service, lake.ingest(), schedule.Manual())
		mustAdd(t, ctx, service, lake.analytics(), schedule.Manual())
		mustAdd(t, ctx, service, waitingPipeline(&tiersLake), schedule.Manual())
	}
	first := start(t, lake, add)

	// ingest writes and wakes analytics; tiers waits; a full refresh
	// cascades; and a file ingest cannot parse fails it.
	lake.drop(t, 3)
	if err := first.svc.RunNow("ingest"); err != nil {
		t.Fatal(err)
	}
	first.waitUpdate("ingest", func(update *observe.Update) bool { return update.State == observe.UpdateCompleted }, "the first update")
	first.waitUpdate("analytics", func(update *observe.Update) bool { return update.Cause == observe.CauseUpstream }, "the woken update")
	if err := first.svc.RunNow("tiers"); err != nil {
		t.Fatal(err)
	}
	first.waitUpdate("tiers", func(update *observe.Update) bool { return update.State == observe.UpdateWaiting }, "the waiting update")
	if err := first.svc.FullRefresh("ingest"); err != nil {
		t.Fatal(err)
	}
	first.waitUpdate("analytics", func(update *observe.Update) bool {
		return update.FullRefresh && update.State == observe.UpdateCompleted
	}, "the cascaded full refresh")
	if err := os.WriteFile(filepath.Join(lake.landing, "part-bad.json"), []byte("{\"user_id\": 1}\nnot json\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := first.svc.RunNow("ingest"); err != nil {
		t.Fatal(err)
	}
	first.waitUpdate("ingest", func(update *observe.Update) bool { return update.State == observe.UpdateFailed }, "the failed update")
	waitIdle(t, first)
	stopService(t, first)
	before := viewModel(first.svc)

	// Not vacuous: the model holds every kind of update the test made.
	checks := map[string]func(observe.Update) bool{
		"ingest": func(update observe.Update) bool {
			return update.Cause == observe.CauseManual && update.Reason == "run now" &&
				update.State == observe.UpdateCompleted && update.Rows == 3 && update.BytesWritten > 0
		},
		"analytics": func(update observe.Update) bool {
			return strings.HasPrefix(update.Reason, "woken by ingest") && update.Rows > 0
		},
		"tiers": func(update observe.Update) bool {
			return update.State == observe.UpdateWaiting && update.Message != ""
		},
	}
	failed := func(update observe.Update) bool {
		return update.State == observe.UpdateFailed && strings.Contains(update.Error, "part-bad.json")
	}
	refreshed := func(update observe.Update) bool {
		return update.Cause == observe.CauseFullRefresh && update.FullRefresh && update.State == observe.UpdateCompleted
	}
	for _, view := range before {
		if !slices.ContainsFunc(view.Updates, checks[view.Name]) {
			t.Errorf("%s: no update of the expected kind in %+v", view.Name, view.Updates)
		}
	}
	ingest := before[slices.IndexFunc(before, func(view pipelineView) bool { return view.Name == "ingest" })]
	if !slices.ContainsFunc(ingest.Updates, failed) {
		t.Errorf("ingest: no failed update naming the bad file in %+v", ingest.Updates)
	}
	if !slices.ContainsFunc(ingest.Updates, refreshed) {
		t.Errorf("ingest: no full refresh in %+v", ingest.Updates)
	}

	// A second service on the same lake shows what the first one showed.
	second := start(t, lake, add)
	waitReady(t, second)
	sameJSON(t, "the run model after a restart", before, viewModel(second.svc))
}

// crashedRun writes the event files of an update that a process left as
// it died: run_started, flushed at once, and one committed epoch, but
// nothing that ends the update. The files belong to an engine run that
// started after every one before it. It returns the time of the last
// event.
func crashedRun(t *testing.T, checkpoints, pipeline string) time.Time {
	t.Helper()
	started := time.Now().UTC()
	runID := started.Format("20060102T150405.000000000Z")
	committed := started.Add(30 * time.Millisecond)
	flushes := [][]engine.Event{{
		{Time: started, Pipeline: pipeline, Type: engine.EventRunStarted, Cause: observe.CauseManual, Reason: "run now", Message: "update"},
	}, {
		{Time: started.Add(10 * time.Millisecond), Pipeline: pipeline, Type: engine.EventEpochPlanned, Epoch: 2},
		{Time: started.Add(20 * time.Millisecond), Pipeline: pipeline, Type: engine.EventEpochStarted, Epoch: 2, Attempt: 1},
		{Time: committed, Pipeline: pipeline, Type: engine.EventEpochCommitted, Epoch: 2, DurationMS: 10,
			Tables: []engine.TableEvent{{Name: "views", Rows: 1, Added: 1, Version: 2, Committed: true, BytesWritten: 300}}},
	}}
	folder := filepath.Join(checkpoints, pipeline, "events")
	for index, events := range flushes {
		var lines []byte
		for _, event := range events {
			line, err := json.Marshal(event)
			if err != nil {
				t.Fatal(err)
			}
			lines = append(append(lines, line...), '\n')
		}
		name := fmt.Sprintf("%s-%08d.jsonl", runID, index+1)
		if err := os.WriteFile(filepath.Join(folder, name), lines, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	return committed
}

// TestUpdateLeftOpenByACrashIsClosedOnce: a process that dies in the
// middle of an update writes no run_completed, and the log leaves the
// update open. The next service must end it as canceled, so the dashboard
// does not show it running for ever, and it must stay one update of the
// history across later restarts.
func TestUpdateLeftOpenByACrashIsClosedOnce(t *testing.T) {
	lake := newLake(t)
	add := func(ctx context.Context, service *schedule.Service) {
		mustAdd(t, ctx, service, lake.ingest(), schedule.Manual())
	}
	lake.drop(t, 2)
	first := start(t, lake, add)
	if err := first.svc.RunNow("ingest"); err != nil {
		t.Fatal(err)
	}
	first.waitUpdate("ingest", func(update *observe.Update) bool { return update.State == observe.UpdateCompleted }, "the first update")
	waitIdle(t, first)
	stopService(t, first)
	lastEvent := crashedRun(t, lake.checkpoints, "ingest")

	second := start(t, lake, add)
	waitReady(t, second)
	if current, isOpen := second.rec.Current("ingest"); isOpen {
		t.Fatalf("update %d is still open after the restart, state %s", current.ID, current.State)
	}
	history := second.updates("ingest")
	if got := summaries(history); !slices.Equal(got, []string{"1 manual completed", "2 manual canceled"}) {
		t.Fatalf("history after the crash = %v", got)
	}
	crashed := history[1]
	if crashed.Reason != "run now" || crashed.Rows != 1 || crashed.BytesWritten != 300 ||
		crashed.Message != "the service stopped before this update finished" {
		t.Errorf("the crashed update = %+v", crashed.Summary())
	}
	// It ended with the last thing the dead process wrote, not when the
	// next process read it.
	if crashed.Ended == nil || !crashed.Ended.Equal(lastEvent) {
		t.Errorf("the crashed update ended at %v, want %v, the time of its last event", crashed.Ended, lastEvent)
	}
	stopService(t, second)

	// Later restarts load it once and give the next update the next id.
	third := start(t, lake, add)
	waitReady(t, third)
	if got := summaries(third.updates("ingest")); !slices.Equal(got, []string{"1 manual completed", "2 manual canceled"}) {
		t.Fatalf("history after a second restart = %v", got)
	}
	lake.drop(t, 1)
	if err := third.svc.RunNow("ingest"); err != nil {
		t.Fatal(err)
	}
	third.waitUpdate("ingest", func(update *observe.Update) bool { return update.ID == 3 }, "the next update")
	waitIdle(t, third)
	if got := summaries(third.updates("ingest")); !slices.Equal(got, []string{"1 manual completed", "2 manual canceled", "3 manual completed"}) {
		t.Errorf("history after the next update = %v", got)
	}
}

func summaries(updates []*observe.Update) []string {
	var out []string
	for _, update := range updates {
		out = append(out, fmt.Sprintf("%d %s %s", update.ID, update.Cause, update.State))
	}
	return out
}
