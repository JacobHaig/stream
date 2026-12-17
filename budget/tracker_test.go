package budget_test

import (
	"sync"
	"testing"
	"time"

	"github.com/uhstray-io/stream/budget"
)

// moment builds a UTC time inside 13 December 2026.
func moment(hour, minute int) time.Time {
	return time.Date(2026, 12, 13, hour, minute, 0, 0, time.UTC)
}

func use(dimension budget.Dimension, value float64) budget.Usage {
	return budget.Usage{dimension: value}
}

func TestZeroBudgetNeverActs(t *testing.T) {
	tracker := budget.NewTracker(budget.Budget{})
	if tracker.Active() {
		t.Fatal("a zero budget is not active")
	}
	if breaches := tracker.Record(budget.Record{Moment: moment(0, 0), Usage: use(budget.CPU, 1e9)}); len(breaches) != 0 {
		t.Fatalf("breaches = %v, want none", breaches)
	}
	if _, held := tracker.Check(moment(0, 1)); held {
		t.Fatal("a zero budget never holds an epoch")
	}
	if tracker.Dimensions() != nil {
		t.Fatalf("a zero budget measures nothing, got %v", tracker.Dimensions())
	}
	if status := tracker.Status(moment(0, 1)); status != nil {
		t.Fatalf("status = %v, want none", status)
	}
}

func TestTrackerBudgetIsIndependent(t *testing.T) {
	declared := budget.Budget{}
	declared.Set(budget.Declare(budget.RowsPerEpoch, 10, budget.Warn))
	tracker := budget.NewTracker(declared)
	copyOfBudget := tracker.Budget()
	copyOfBudget.Set(budget.Declare(budget.RowsPerEpoch, 42, budget.Warn))
	if status := tracker.Status(moment(1, 0)); len(status) != 1 || status[0].Limit != 10 {
		t.Fatalf("editing the returned budget changed the live limit: %+v", status)
	}
}

func TestWarnThresholdThenLimit(t *testing.T) {
	declared := budget.Budget{}
	declared.Set(budget.Declare(budget.CPU, 10, budget.Warn, budget.In(budget.Hour)))
	tracker := budget.NewTracker(declared)

	if breaches := tracker.Record(budget.Record{Epoch: 1, Moment: moment(1, 0), Usage: use(budget.CPU, 7)}); len(breaches) != 0 {
		t.Fatalf("7 of 10 is below 80%%: %v", breaches)
	}
	breaches := tracker.Record(budget.Record{Epoch: 2, Moment: moment(1, 10), Usage: use(budget.CPU, 1.5)})
	if len(breaches) != 1 || breaches[0].OverLimit || breaches[0].Action != budget.Warn {
		t.Fatalf("8.5 of 10 should warn once: %+v", breaches)
	}
	if breaches[0].Used != 8.5 {
		t.Fatalf("used = %v, want the window total 8.5", breaches[0].Used)
	}
	if more := tracker.Record(budget.Record{Epoch: 3, Moment: moment(1, 20), Usage: use(budget.CPU, 0.5)}); len(more) != 0 {
		t.Fatalf("the warning is recorded once per window: %+v", more)
	}
	breaches = tracker.Record(budget.Record{Epoch: 4, Moment: moment(1, 30), Usage: use(budget.CPU, 2)})
	if len(breaches) != 1 || !breaches[0].OverLimit || breaches[0].Used != 11 {
		t.Fatalf("11 of 10 should breach: %+v", breaches)
	}
	if more := tracker.Record(budget.Record{Epoch: 5, Moment: moment(1, 40), Usage: use(budget.CPU, 5)}); len(more) != 0 {
		t.Fatalf("the breach is recorded once per window: %+v", more)
	}
	if got := tracker.Total(budget.CPU); got != 16 {
		t.Fatalf("total = %v, want 16: silence does not stop the counting", got)
	}
}

func TestWindowResetsTheTotal(t *testing.T) {
	declared := budget.Budget{}
	declared.Set(budget.Declare(budget.CPU, 10, budget.Warn, budget.In(budget.Hour)))
	tracker := budget.NewTracker(declared)
	tracker.Record(budget.Record{Epoch: 1, Moment: moment(1, 0), Usage: use(budget.CPU, 9)})
	if got := tracker.Total(budget.CPU); got != 9 {
		t.Fatalf("total = %v, want 9", got)
	}
	tracker.Record(budget.Record{Epoch: 2, Moment: moment(2, 0), Usage: use(budget.CPU, 3)})
	if got := tracker.Total(budget.CPU); got != 3 {
		t.Fatalf("total = %v, want 3: the hour reset it", got)
	}
}

func TestPeakAndLevelAndTotal(t *testing.T) {
	declared := budget.Budget{}
	declared.Set(budget.Declare(budget.Memory, 1000, budget.Warn, budget.In(budget.Hour)))
	declared.Set(budget.Declare(budget.Storage, 1e9, budget.Warn, budget.In(budget.Hour)))
	declared.Set(budget.Declare(budget.S3Requests, 1e6, budget.Warn, budget.In(budget.Hour)))
	tracker := budget.NewTracker(declared)
	for _, usage := range []budget.Usage{
		{budget.Memory: 300, budget.Storage: 10, budget.S3Requests: 2},
		{budget.Memory: 800, budget.Storage: 20, budget.S3Requests: 3},
		{budget.Memory: 500, budget.Storage: 15, budget.S3Requests: 4},
	} {
		tracker.Record(budget.Record{Moment: moment(1, 0), Usage: usage})
	}
	if got := tracker.Total(budget.Memory); got != 800 {
		t.Errorf("memory = %v, want the peak 800", got)
	}
	if got := tracker.Total(budget.Storage); got != 15 {
		t.Errorf("storage = %v, want the latest level 15", got)
	}
	if got := tracker.Total(budget.S3Requests); got != 9 {
		t.Errorf("s3_requests = %v, want the total 9", got)
	}
}

func TestEpochWindowIsOneEpoch(t *testing.T) {
	declared := budget.Budget{}
	declared.Set(budget.Declare(budget.RowsPerEpoch, 100, budget.Fail))
	tracker := budget.NewTracker(declared)
	if limit, _ := declared.Of(budget.RowsPerEpoch); limit.Window != budget.Epoch {
		t.Fatalf("rows_per_epoch defaults to the epoch window, got %s", limit.Window)
	}
	for epoch := range uint64(3) {
		if breaches := tracker.Record(budget.Record{Epoch: epoch, Moment: moment(1, int(epoch)), Usage: use(budget.RowsPerEpoch, 60)}); len(breaches) != 0 {
			t.Fatalf("60 rows an epoch never adds up past 100: %+v", breaches)
		}
	}
	breaches := tracker.Record(budget.Record{Epoch: 4, Moment: moment(1, 4), Usage: use(budget.RowsPerEpoch, 150)})
	if len(breaches) != 1 || !breaches[0].OverLimit || breaches[0].Action != budget.Fail {
		t.Fatalf("one big epoch breaches: %+v", breaches)
	}
}

func TestPauseHoldsTheNextEpochUntilResume(t *testing.T) {
	declared := budget.Budget{}
	declared.Set(budget.Declare(budget.CPU, 10, budget.Pause, budget.In(budget.Hour)))
	tracker := budget.NewTracker(declared)
	breaches := tracker.Record(budget.Record{Epoch: 1, Moment: moment(1, 0), Usage: use(budget.CPU, 12)})
	if len(breaches) != 1 || breaches[0].Action != budget.Pause {
		t.Fatalf("breaches = %+v", breaches)
	}
	tracker.MarkPaused(breaches[0].Limit, moment(1, 0))
	if _, held := tracker.Check(moment(1, 1)); !held {
		t.Fatal("a paused tracker holds the next epoch")
	}
	// The hour rolls over; without auto_resume the pause stays.
	if _, held := tracker.Check(moment(2, 0)); !held {
		t.Fatal("without auto_resume a window reset does not resume")
	}
	tracker.MarkResumed(moment(2, 1))
	if _, held := tracker.Check(moment(2, 2)); held {
		t.Fatal("a resumed tracker runs again")
	}
}

func TestResumeIsQuietForTheRestOfTheWindow(t *testing.T) {
	declared := budget.Budget{}
	declared.Set(budget.Declare(budget.CPU, 10, budget.Pause, budget.In(budget.Hour)))
	tracker := budget.NewTracker(declared)
	breaches := tracker.Record(budget.Record{Epoch: 1, Moment: moment(1, 0), Usage: use(budget.CPU, 12)})
	tracker.MarkPaused(breaches[0].Limit, moment(1, 0))
	tracker.MarkResumed(moment(1, 5))
	// A resume that did not silence the limit would pause again moment once,
	// because the hour's total is still over it.
	if more := tracker.Record(budget.Record{Epoch: 2, Moment: moment(1, 10), Usage: use(budget.CPU, 5)}); len(more) != 0 {
		t.Fatalf("a resumed limit is quiet for the rest of its window: %+v", more)
	}
	if _, held := tracker.Check(moment(1, 11)); held {
		t.Fatal("the pipeline runs on after a resume")
	}
	// The next hour starts clean and the limit acts again.
	more := tracker.Record(budget.Record{Epoch: 3, Moment: moment(2, 0), Usage: use(budget.CPU, 11)})
	if len(more) != 1 || more[0].Action != budget.Pause {
		t.Fatalf("the new window acts again: %+v", more)
	}
}

func TestAutoResumeAtTheWindowReset(t *testing.T) {
	declared := budget.Budget{}
	declared.Set(budget.Declare(budget.CPU, 10, budget.Pause, budget.In(budget.Hour), budget.AutoResume()))
	tracker := budget.NewTracker(declared)
	breaches := tracker.Record(budget.Record{Epoch: 1, Moment: moment(1, 0), Usage: use(budget.CPU, 12)})
	tracker.MarkPaused(breaches[0].Limit, moment(1, 0))
	if _, held := tracker.Check(moment(1, 59)); !held {
		t.Fatal("still inside the hour: still paused")
	}
	if _, held := tracker.Check(moment(2, 0)); held {
		t.Fatal("the hour reset: auto_resume lets it run")
	}
	if got := tracker.Total(budget.CPU); got != 0 {
		t.Fatalf("total = %v, want 0 after the reset", got)
	}
}

func TestFailHoldsUntilResumeEvenWhenTheWindowResets(t *testing.T) {
	declared := budget.Budget{}
	declared.Set(budget.Declare(budget.CPU, 10, budget.Fail, budget.In(budget.Hour)))
	tracker := budget.NewTracker(declared)
	breaches := tracker.Record(budget.Record{Epoch: 1, Moment: moment(1, 0), Usage: use(budget.CPU, 12)})
	if len(breaches) != 1 || breaches[0].Action != budget.Fail {
		t.Fatalf("breaches = %+v", breaches)
	}
	tracker.MarkFailed(breaches[0].Limit, moment(1, 0))
	if _, held := tracker.Check(moment(5, 0)); !held {
		t.Fatal("a failed pipeline stays failed until a person resumes it")
	}
	tracker.MarkResumed(moment(5, 1))
	if _, held := tracker.Check(moment(5, 2)); held {
		t.Fatal("a resumed pipeline runs again")
	}
}

// TestReplayRebuildsTheSameState is the restart case: folding the records
// of the event log back in, then the pause the log recorded, gives the
// tracker a live run would have.
func TestReplayRebuildsTheSameState(t *testing.T) {
	declared := budget.Budget{}
	declared.Set(budget.Declare(budget.CPU, 10, budget.Pause, budget.In(budget.Hour)))
	declared.Set(budget.Declare(budget.Memory, 900, budget.Warn, budget.In(budget.Hour)))

	live := budget.NewTracker(declared)
	records := []budget.Record{
		{Epoch: 1, Moment: moment(1, 0), Usage: budget.Usage{budget.CPU: 4, budget.Memory: 300}},
		{Epoch: 2, Moment: moment(1, 10), Usage: budget.Usage{budget.CPU: 4, budget.Memory: 800}},
		{Epoch: 3, Moment: moment(1, 20), Usage: budget.Usage{budget.CPU: 4, budget.Memory: 500}},
	}
	var paused budget.Limit
	for _, record := range records {
		for _, breach := range live.Record(record) {
			if breach.Action == budget.Pause {
				paused = breach.Limit
				live.MarkPaused(breach.Limit, record.Moment)
			}
		}
	}
	if _, held := live.Paused(); !held {
		t.Fatal("the live tracker paused")
	}

	restarted := budget.NewTracker(declared)
	for _, record := range records {
		restarted.Replay(record)
	}
	restarted.MarkPaused(paused, moment(1, 20))

	for _, dimension := range []budget.Dimension{budget.CPU, budget.Memory} {
		if live.Total(dimension) != restarted.Total(dimension) {
			t.Errorf("%s: live %v, restarted %v", dimension, live.Total(dimension), restarted.Total(dimension))
		}
	}
	if _, held := restarted.Check(moment(1, 30)); !held {
		t.Fatal("the restarted tracker is still paused")
	}
	// Replaying reports nothing: the breaches were recorded when they
	// happened and must not be written to the log a second time.
	quiet := budget.NewTracker(declared)
	for _, record := range records {
		quiet.Replay(record)
	}
	if _, held := quiet.Paused(); held {
		t.Fatal("Replay does not act")
	}
}

func TestStatusAndState(t *testing.T) {
	declared := budget.Budget{}
	declared.Set(budget.Declare(budget.CPU, 10, budget.Throttle, budget.In(budget.Hour)))
	declared.Set(budget.Declare(budget.Memory, 1000, budget.Warn, budget.In(budget.Hour)))
	tracker := budget.NewTracker(declared)
	tracker.Record(budget.Record{Epoch: 1, Moment: moment(1, 0), Usage: budget.Usage{budget.CPU: 11, budget.Memory: 850}})
	status := tracker.Status(moment(1, 1))
	if len(status) != 2 {
		t.Fatalf("status = %+v", status)
	}
	if status[0].Dimension != budget.CPU || status[0].State != budget.StateThrottled || status[0].Ratio != 1.1 {
		t.Errorf("cpu status = %+v", status[0])
	}
	if !status[0].Estimated {
		t.Error("cpu is labelled an estimate")
	}
	if status[1].Dimension != budget.Memory || status[1].State != budget.StateWarned {
		t.Errorf("memory status = %+v", status[1])
	}
	if status[1].WindowEnd != moment(2, 0) {
		t.Errorf("window end = %s, want %s", status[1].WindowEnd, moment(2, 0))
	}
	if got := tracker.State(moment(1, 1)); got != budget.StateThrottled {
		t.Errorf("state = %s, want the most severe", got)
	}
	if !tracker.Throttled() {
		t.Error("the pipeline is throttled")
	}
}

func TestOnlyDeclaredDimensionsAreMeasured(t *testing.T) {
	declared := budget.Budget{}
	declared.Set(budget.Declare(budget.Storage, 1e9, budget.Warn))
	declared.Set(budget.Declare(budget.CPU, 10, budget.Warn))
	tracker := budget.NewTracker(declared)
	want := []budget.Dimension{budget.CPU, budget.Storage}
	got := tracker.Dimensions()
	if len(got) != len(want) || got[0] != want[0] || got[1] != want[1] {
		t.Fatalf("dimensions = %v, want %v in a fixed order", got, want)
	}
}

// TestReadWhileRecording: a dashboard reads a tracker while its pipeline
// folds epochs in, is paused and is resumed. The race detector checks the
// access; the test checks that no reading shows half an epoch.
func TestReadWhileRecording(t *testing.T) {
	tracker := budget.NewTracker(budget.Budget{Limits: []budget.Limit{
		budget.Declare(budget.CPU, 10, budget.Pause),
		budget.Declare(budget.S3Requests, 10, budget.Fail),
	}})
	noon := moment(12, 0)
	done := make(chan struct{})
	var readers sync.WaitGroup
	for range 2 {
		readers.Go(func() {
			for {
				status := tracker.Status(noon)
				if status[0].Used != status[1].Used {
					t.Errorf("a reading of half an epoch: %v and %v", status[0].Used, status[1].Used)
					return
				}
				tracker.State(noon)
				tracker.Paused()
				tracker.Failed()
				tracker.Throttled()
				tracker.Total(budget.CPU)
				select {
				case <-done:
					return
				default:
				}
			}
		})
	}
	for epoch := range uint64(500) {
		for _, breach := range tracker.Record(budget.Record{Epoch: epoch, Moment: noon,
			Usage: budget.Usage{budget.CPU: 1, budget.S3Requests: 1}}) {
			if breach.Action == budget.Pause {
				tracker.MarkPaused(breach.Limit, noon)
			} else if breach.Action == budget.Fail {
				tracker.MarkFailed(breach.Limit, noon)
			}
		}
		tracker.Reconcile()
		if _, held := tracker.Check(noon); held {
			tracker.MarkResumed(noon)
		}
	}
	close(done)
	readers.Wait()
	if total := tracker.Total(budget.CPU); total != 500 {
		t.Errorf("total %v, want 500", total)
	}
}
