package engine

import (
	"context"
	"errors"
	"fmt"
	"runtime/metrics"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	dyn "github.com/uhstray-io/stream"
	"github.com/uhstray-io/stream/budget"
	"github.com/uhstray-io/stream/plan"
	"github.com/uhstray-io/stream/storage"
	"github.com/uhstray-io/stream/table"
	"github.com/uhstray-io/stream/typed/typedtest"
)

// The tests of a declared cost budget. Every one of them uses
// rows_per_epoch, epoch_duration or storage, because those are measured
// exactly and so breach at the same point on every machine. CPU and
// memory are estimates read from the whole process; a test that waited
// for one of them to cross a line would be a test of the machine.

// bronze is a pipeline that stores the JSON lines dropped in the landing
// folder. One dropped file is one epoch's worth of input.
func bronze(lake *lake, budgeted ...budget.Limit) *dyn.Pipeline {
	pipeline := dyn.NewPipeline("ingest", dyn.Storage(lake.storage), dyn.Budget(budgeted...))
	pipeline.StreamingTable("bronze", pipeline.ReadFiles("raw", lake.landing, dyn.JSON))
	return pipeline
}

// rowsFile is a JSON Lines file with n rows, numbered from first.
func rowsFile(first, count int) []string {
	out := make([]string, 0, count)
	for i := range count {
		out = append(out, fmt.Sprintf(`{"id":%d,"amount":%d}`, first+i, (first+i)*10))
	}
	return out
}

// budgetEvents returns a pipeline's budget events, in order.
func budgetEvents(t *testing.T, ckpt, pipeline string) []Event {
	t.Helper()
	all, err := ReadEvents(t.Context(), ckpt, pipeline)
	if err != nil {
		t.Fatal(err)
	}
	var out []Event
	for _, event := range all {
		if slices.Contains(BudgetEvents, event.Type) {
			out = append(out, event)
		}
	}
	return out
}

// firstBudgetEvent returns the first event of a type, failing if there is
// none.
func firstBudgetEvent(t *testing.T, ckpt, pipeline string, want EventType) Event {
	t.Helper()
	for _, event := range budgetEvents(t, ckpt, pipeline) {
		if event.Type == want {
			return event
		}
	}
	t.Fatalf("pipeline %s wrote no %s event", pipeline, want)
	return Event{}
}

// bronzeRows reads the stored table as rendered rows with their weights.
func bronzeRows(t *testing.T, storage string) map[string]int64 {
	t.Helper()
	rows, _ := readRows(t, loc(storage, "bronze"))
	return rows
}

// TestBudgetPausesAtTheEpochBoundaryAndResumesIdentically is the first
// assertion of the issue: a pipeline over its budget with the pause action
// stops after the epoch that passed the limit commits, keeps its
// checkpoint, and on resume writes exactly what a pipeline with no budget
// would have written.
func TestBudgetPausesAtTheEpochBoundaryAndResumesIdentically(t *testing.T) {
	limits := []budget.Limit{budget.RowsPerEpochLimit(2, budget.Pause)}
	budgeted := newLake(t)
	plain := newLake(t)
	for _, lake := range []*lake{budgeted, plain} {
		lake.drop(rowsFile(1, 3)...)
		lake.drop(rowsFile(4, 3)...)
	}

	// The reference: the same input with no budget at all.
	reference := serving(t, plain.ckpt, []Pipeline{bronze(plain)})
	if res := mustUpdate(t, reference, "ingest", RunOptions{Cause: "manual"}); res.Epochs == 0 {
		t.Fatalf("the unbudgeted run committed nothing: %+v", res)
	}

	engine := serving(t, budgeted.ckpt, []Pipeline{bronze(budgeted, limits...)})
	first := mustUpdate(t, engine, "ingest", RunOptions{Cause: "manual"})
	if first.Epochs != 1 {
		t.Fatalf("the breaching update committed %d epochs, want exactly the one that breached", first.Epochs)
	}
	held := mustUpdate(t, engine, "ingest", RunOptions{Cause: "schedule"})
	if held.Epochs != 0 {
		t.Fatalf("a paused pipeline committed %d epochs, want none", held.Epochs)
	}
	paused := firstBudgetEvent(t, budgeted.ckpt, "ingest", EventBudgetPaused)
	if paused.Budget.Limit.Dimension != budget.RowsPerEpoch || !paused.Budget.OverLimit {
		t.Errorf("pause event %+v", paused.Budget)
	}
	if paused.Epoch != 1 {
		t.Errorf("the pause names epoch %d, want the epoch that breached", paused.Epoch)
	}

	// Resume and let it finish. Each epoch breaches again, which is what
	// a per-epoch limit means, so each resume buys one epoch.
	for range 4 {
		if err := engine.ResumeBudget(t.Context(), "ingest"); err != nil {
			t.Fatal(err)
		}
		if mustUpdate(t, engine, "ingest", RunOptions{Cause: "manual"}).Epochs == 0 {
			break
		}
	}
	got, want := bronzeRows(t, budgeted.storage), bronzeRows(t, plain.storage)
	if len(want) != 6 {
		t.Fatalf("the reference stored %d rows, want 6", len(want))
	}
	for row, weight := range want {
		if got[row] != weight {
			t.Errorf("row %s: budgeted %d, unbudgeted %d", row, got[row], weight)
		}
	}
	if len(got) != len(want) {
		t.Errorf("budgeted stored %d rows, unbudgeted %d", len(got), len(want))
	}
}

// TestBudgetFailLeavesEveryLogAtTheSameEpoch is the second and third
// assertions: a fail never advances the commit log mid-epoch, and the
// epoch that breached is committed whole.
func TestBudgetFailLeavesEveryLogAtTheSameEpoch(t *testing.T) {
	lake := newLake(t)
	lake.drop(rowsFile(1, 3)...)
	engine := serving(t, lake.ckpt, []Pipeline{bronze(lake, budget.RowsPerEpochLimit(2, budget.Fail))})

	res, err := engine.RunPipeline(t.Context(), "ingest", RunOptions{Cause: "manual"})
	var budgetErr *BudgetError
	if !errors.As(err, &budgetErr) {
		t.Fatalf("update error %v, want a *BudgetError", err)
	}
	if res.State != StateFailed {
		t.Errorf("state %s, want failed", res.State)
	}
	if budgetErr.Breach.Limit.Dimension != budget.RowsPerEpoch {
		t.Errorf("the failure names %s", budgetErr.Breach.Limit.Dimension)
	}
	failed := firstBudgetEvent(t, lake.ckpt, "ingest", EventBudgetFailed)
	if failed.ErrorKind != ErrorKindBudget {
		t.Errorf("error kind %q, want %q", failed.ErrorKind, ErrorKindBudget)
	}

	// The epoch that breached committed whole: the checkpoint, the offset
	// log and the table all end at it, and nothing is left pending.
	checkpoint, err := ReadCheckpoint(t.Context(), lake.ckpt, "ingest")
	if err != nil {
		t.Fatal(err)
	}
	if checkpoint.Epoch != 1 || checkpoint.Pending {
		t.Fatalf("checkpoint %+v, want epoch 1 with nothing pending", checkpoint)
	}
	commits, err := table.Log(t.Context(), loc(lake.storage, "bronze"))
	if err != nil {
		t.Fatal(err)
	}
	last := commits[len(commits)-1]
	if last.Epoch != checkpoint.Epoch {
		t.Errorf("the table ends at epoch %d, the checkpoints at %d", last.Epoch, checkpoint.Epoch)
	}
	if rows := bronzeRows(t, lake.storage); len(rows) != 3 {
		t.Errorf("the breaching epoch stored %d of its 3 rows: it must commit whole or not at all", len(rows))
	}

	// A failure is held: the next update fails the same way and commits
	// nothing, so the overshoot stays at the one epoch.
	lake.drop(rowsFile(4, 3)...)
	again, err := engine.RunPipeline(t.Context(), "ingest", RunOptions{Cause: "schedule"})
	if !errors.As(err, &budgetErr) {
		t.Fatalf("the second update returned %v, want the same budget failure", err)
	}
	if again.Epochs != 0 {
		t.Errorf("a failed pipeline committed %d epochs", again.Epochs)
	}
	if rows := bronzeRows(t, lake.storage); len(rows) != 3 {
		t.Errorf("the failed pipeline stored %d rows, want the 3 of the committed epoch", len(rows))
	}
}

// TestBudgetOvershootIsOneEpoch: a limit is passed by at most one epoch's
// usage, whatever the batch it was passed by.
func TestBudgetOvershootIsOneEpoch(t *testing.T) {
	lake := newLake(t)
	lake.drop(rowsFile(1, 50)...) // one epoch far over the limit
	lake.drop(rowsFile(51, 50)...)
	engine := serving(t, lake.ckpt, []Pipeline{bronze(lake, budget.RowsPerEpochLimit(2, budget.Pause))})

	res := mustUpdate(t, engine, "ingest", RunOptions{Cause: "manual"})
	if res.Epochs != 1 {
		t.Fatalf("committed %d epochs, want the one that breached and no more", res.Epochs)
	}
	usage := firstBudgetEvent(t, lake.ckpt, "ingest", EventBudgetUsage)
	rows := usage.Budget.Usage[budget.RowsPerEpoch]
	if stored := int64(len(bronzeRows(t, lake.storage))); float64(stored) != rows {
		t.Errorf("the usage record says %v rows, the table holds %d", rows, stored)
	}
	// Everything over the limit came from one epoch, which is the bound
	// the issue asks for.
	if rows <= 2 {
		t.Fatalf("the epoch used %v rows, which is not over the limit of 2", rows)
	}
}

// TestBudgetThrottleDoesNotChangeTheOutput: a throttled pipeline reads
// smaller batches and runs more epochs, and commits exactly what an
// unthrottled run of the same input commits.
func TestBudgetThrottleDoesNotChangeTheOutput(t *testing.T) {
	// Any epoch is longer than a nanosecond, so the first epoch of the
	// reading pipeline always passes this limit and every epoch after it
	// is throttled.
	throttle := budget.EpochDurationLimit(1, budget.Throttle)

	run := func(t *testing.T, limits ...budget.Limit) (map[string]int64, int64) {
		t.Helper()
		lake := newLake(t)
		downStorage := memURL("down")
		writer := dyn.NewPipeline("up", dyn.Storage(lake.storage))
		writer.StreamingTable("bronze", writer.ReadFiles("raw", lake.landing, dyn.JSON))
		down := dyn.NewPipeline("down", dyn.Storage(downStorage), dyn.Budget(limits...))
		down.MaterializedView("silver", down.ReadTable(plan.TableLocation(lake.storage, "bronze")))
		engine := serving(t, lake.ckpt, []Pipeline{writer, down})

		// Three versions of bronze, then the first update of down, which
		// reads them all and (when budgeted) throttles itself.
		for version := range 3 {
			lake.drop(rowsFile(version*3+1, 3)...)
			mustUpdate(t, engine, "up", RunOptions{Cause: "manual"})
		}
		mustUpdate(t, engine, "down", RunOptions{Cause: "manual"})
		// Three more versions, read under the throttle.
		for version := range 3 {
			lake.drop(rowsFile(100+version*3, 3)...)
			mustUpdate(t, engine, "up", RunOptions{Cause: "manual"})
		}
		res := mustUpdate(t, engine, "down", RunOptions{Cause: "schedule"})
		rows, _ := readRows(t, loc(downStorage, "silver"))
		return rows, res.Epochs
	}

	throttled, throttledEpochs := run(t, throttle)
	plain, plainEpochs := run(t)
	if len(plain) != 18 {
		t.Fatalf("the unthrottled run stored %d rows, want 18", len(plain))
	}
	if len(throttled) != len(plain) {
		t.Fatalf("throttled stored %d rows, unthrottled %d", len(throttled), len(plain))
	}
	for row, weight := range plain {
		if throttled[row] != weight {
			t.Errorf("row %s: throttled %d, unthrottled %d", row, throttled[row], weight)
		}
	}
	// The proof that the throttle did something: the same changes, read a
	// version at a time, take more epochs.
	if throttledEpochs <= plainEpochs {
		t.Errorf("throttled took %d epochs and unthrottled %d: the batch did not shrink",
			throttledEpochs, plainEpochs)
	}
}

// TestBudgetSurvivesARestart: a new engine over the same checkpoints
// rebuilds the same window totals from the event log and finds the
// pipeline still paused.
func TestBudgetSurvivesARestart(t *testing.T) {
	limits := []budget.Limit{budget.RowsPerEpochLimit(2, budget.Pause)}
	lake := newLake(t)
	lake.drop(rowsFile(1, 3)...)
	first := serving(t, lake.ckpt, []Pipeline{bronze(lake, limits...)})
	mustUpdate(t, first, "ingest", RunOptions{Cause: "manual"})
	if err := first.Stop(context.Background()); err != nil {
		t.Fatal(err)
	}

	declared := budget.Of(limits...)
	state, err := ReadBudgetState(t.Context(), lake.ckpt, "ingest", declared)
	if err != nil {
		t.Fatal(err)
	}
	if !state.Paused || state.Limit.Dimension != budget.RowsPerEpoch {
		t.Fatalf("budget state %+v, want paused on rows_per_epoch", state)
	}
	if len(state.Status) != 1 || state.Status[0].Used != 3 {
		t.Fatalf("status %+v, want the 3 rows of the committed epoch", state.Status)
	}
	if state.State != budget.StatePaused {
		t.Errorf("state %s, want paused", state.State)
	}

	// A fresh engine over the same lake runs no epoch, even with input
	// waiting for it.
	lake.drop(rowsFile(4, 3)...)
	second := serving(t, lake.ckpt, []Pipeline{bronze(lake, limits...)})
	res := mustUpdate(t, second, "ingest", RunOptions{Cause: "schedule"})
	if res.Epochs != 0 {
		t.Fatalf("the restarted engine committed %d epochs, want none: the pause is in the log", res.Epochs)
	}
	if rows := bronzeRows(t, lake.storage); len(rows) != 3 {
		t.Errorf("the restarted engine stored %d rows, want the 3 from before the pause", len(rows))
	}
	// Resuming it lets it run again, and the resume is in the log.
	if err := second.ResumeBudget(t.Context(), "ingest"); err != nil {
		t.Fatal(err)
	}
	if res := mustUpdate(t, second, "ingest", RunOptions{Cause: "manual"}); res.Epochs != 1 {
		t.Fatalf("after a resume the pipeline committed %d epochs, want 1", res.Epochs)
	}
	resumed := firstBudgetEvent(t, lake.ckpt, "ingest", EventBudgetResumed)
	if resumed.Budget.Limit.Dimension != budget.RowsPerEpoch {
		t.Errorf("resume event %+v", resumed.Budget)
	}
}

// TestRaisingTheBudgetLetsAHeldPipelineRun: the plain way out of a pause
// is to declare a bigger limit. The pause the log records was measured
// against the old one, so a reading against the new one lifts it.
func TestRaisingTheBudgetLetsAHeldPipelineRun(t *testing.T) {
	lake := newLake(t)
	lake.drop(rowsFile(1, 3)...)
	small := serving(t, lake.ckpt, []Pipeline{bronze(lake, budget.RowsPerEpochLimit(2, budget.Pause))})
	mustUpdate(t, small, "ingest", RunOptions{Cause: "manual"})
	if err := small.Stop(context.Background()); err != nil {
		t.Fatal(err)
	}

	lake.drop(rowsFile(4, 3)...)
	raised := serving(t, lake.ckpt, []Pipeline{bronze(lake, budget.RowsPerEpochLimit(100, budget.Pause))})
	res := mustUpdate(t, raised, "ingest", RunOptions{Cause: "manual"})
	if res.Epochs != 1 {
		t.Fatalf("committed %d epochs under the raised budget, want 1", res.Epochs)
	}
	if rows := bronzeRows(t, lake.storage); len(rows) != 6 {
		t.Errorf("stored %d rows, want all 6", len(rows))
	}
}

// TestStorageBudgetKeepsRetainedVersions: a storage breach warns, and it
// never deletes a version inside the retention window. Time travel keeps
// working.
func TestStorageBudgetKeepsRetainedVersions(t *testing.T) {
	lake := newLake(t)
	// One byte: every epoch is over it, so the breach is certain.
	engine := serving(t, lake.ckpt, []Pipeline{bronze(lake, budget.StorageLimit(1, budget.Warn))})
	for batch := range 3 {
		lake.drop(rowsFile(batch*3+1, 3)...)
		mustUpdate(t, engine, "ingest", RunOptions{Cause: "manual"})
	}
	warned := firstBudgetEvent(t, lake.ckpt, "ingest", EventBudgetWarned)
	if warned.Budget.Limit.Dimension != budget.Storage {
		t.Fatalf("warn event %+v, want storage", warned.Budget)
	}
	if warned.Budget.Used <= 0 {
		t.Errorf("storage was measured as %v bytes", warned.Budget.Used)
	}
	if warned.Budget.Estimated {
		t.Error("storage is measured exactly, so it is not an estimate")
	}
	// A storage breach says how much of the figure is versions kept for
	// time travel, so nobody reads it as live data that can be deleted.
	if warned.Budget.Detail != "" && !strings.Contains(warned.Budget.Detail, "time travel") {
		t.Errorf("detail %q does not explain the retained versions", warned.Budget.Detail)
	}

	// The figure is the whole of what the pipeline holds: every byte of
	// its tables and of its checkpoints, which is where the state
	// manifests, the offset log, the commit log and the event log live.
	// It is measured just after the epoch commits, so it is at least the
	// tables and at most everything there is now — the usage record and
	// the breach event themselves are written after the reading.
	var measured float64
	for _, event := range budgetEvents(t, lake.ckpt, "ingest") {
		if event.Type == EventBudgetUsage {
			measured = event.Budget.Usage[budget.Storage]
		}
	}
	tableBytes := bytesUnder(t, loc(lake.storage, "bronze"))
	everything := tableBytes + bytesUnder(t, lake.ckpt+"/ingest")
	if measured < float64(tableBytes) {
		t.Errorf("storage measured %v bytes, less than the %d the tables alone hold", measured, tableBytes)
	}
	if measured > float64(everything) {
		t.Errorf("storage measured %v bytes, more than the %d the pipeline holds in all", measured, everything)
	}
	if measured < float64(everything)*0.5 {
		t.Errorf("storage measured %v bytes of the %d the pipeline holds: the checkpoints are missing from it",
			measured, everything)
	}

	// Every version is still there, and reading an old one still works.
	commits, err := table.Log(t.Context(), loc(lake.storage, "bronze"))
	if err != nil {
		t.Fatal(err)
	}
	if len(commits) < 3 {
		t.Fatalf("the table has %d versions, want one per epoch", len(commits))
	}
	bucket, err := storage.Open(t.Context(), loc(lake.storage, "bronze"))
	if err != nil {
		t.Fatal(err)
	}
	for _, commit := range commits {
		for _, added := range commit.Adds {
			if _, err := bucket.Stat(t.Context(), added.Path); err != nil {
				t.Errorf("version %d lost its data file %s: a storage budget deletes nothing: %v",
					commit.Version, added.Path, err)
			}
		}
	}
	if rows := bronzeRows(t, lake.storage); len(rows) != 9 {
		t.Errorf("the latest version holds %d rows, want 9: a budget deletes nothing", len(rows))
	}
}

// bytesUnder is every byte stored under a location.
func bytesUnder(t *testing.T, location string) int64 {
	t.Helper()
	bucket, err := storage.Open(t.Context(), location)
	if err != nil {
		t.Fatal(err)
	}
	var total int64
	for info, err := range bucket.List(t.Context(), "") {
		if err != nil {
			t.Fatal(err)
		}
		total += info.Size
	}
	return total
}

// TestNoBudgetNoChange: a pipeline that declares nothing writes not one
// budget event and is not measured.
func TestNoBudgetNoChange(t *testing.T) {
	lake := newLake(t)
	lake.drop(rowsFile(1, 5)...)
	engine := serving(t, lake.ckpt, []Pipeline{bronze(lake)})
	if res := mustUpdate(t, engine, "ingest", RunOptions{Cause: "manual"}); res.Epochs != 1 {
		t.Fatalf("update %+v", res)
	}
	lake.drop(rowsFile(6, 5)...)
	mustUpdate(t, engine, "ingest", RunOptions{Cause: "schedule"})
	if events := budgetEvents(t, lake.ckpt, "ingest"); len(events) != 0 {
		t.Fatalf("a pipeline with no budget wrote %d budget events: %+v", len(events), events[0].Type)
	}
	if status := engine.BudgetStatus("ingest"); status != nil {
		t.Errorf("budget status %+v, want none", status)
	}
	if rows := bronzeRows(t, lake.storage); len(rows) != 10 {
		t.Errorf("stored %d rows, want 10", len(rows))
	}
}

// TestBudgetResultIsTheSameWhateverTheBatchSize: the same changes split
// into different numbers of files give the same tables and the same
// breach, up to the one-epoch overshoot.
func TestBudgetResultIsTheSameWhateverTheBatchSize(t *testing.T) {
	run := func(t *testing.T, perFile int) (map[string]int64, []EventType) {
		t.Helper()
		lake := newLake(t)
		engine := serving(t, lake.ckpt, []Pipeline{bronze(lake, budget.RowsPerEpochLimit(2, budget.Pause))})
		for first := 1; first <= 12; first += perFile {
			lake.drop(rowsFile(first, perFile)...)
			mustUpdate(t, engine, "ingest", RunOptions{Cause: "manual"})
			if err := engine.ResumeBudget(t.Context(), "ingest"); err != nil {
				t.Fatal(err)
			}
		}
		mustUpdate(t, engine, "ingest", RunOptions{Cause: "manual"})
		var kinds []EventType
		for _, event := range budgetEvents(t, lake.ckpt, "ingest") {
			if event.Type != EventBudgetUsage {
				kinds = append(kinds, event.Type)
			}
		}
		return bronzeRows(t, lake.storage), kinds
	}
	byThrees, threeKinds := run(t, 3)
	bySixes, sixKinds := run(t, 6)
	if len(byThrees) != 12 || len(bySixes) != 12 {
		t.Fatalf("stored %d and %d rows, want 12 each", len(byThrees), len(bySixes))
	}
	for row, weight := range byThrees {
		if bySixes[row] != weight {
			t.Errorf("row %s: %d with 3 rows a file, %d with 6", row, weight, bySixes[row])
		}
	}
	// Both breach and both pause; the number of pauses follows the number
	// of epochs, which is what the batch size decides.
	for _, kinds := range [][]EventType{threeKinds, sixKinds} {
		if !slices.Contains(kinds, EventBudgetPaused) {
			t.Errorf("no pause in %v", kinds)
		}
	}
}

// TestBudgetWarnKeepsRunning: the gentlest action records the breach and
// changes nothing else.
func TestBudgetWarnKeepsRunning(t *testing.T) {
	lake := newLake(t)
	lake.drop(rowsFile(1, 5)...)
	lake.drop(rowsFile(6, 5)...)
	engine := serving(t, lake.ckpt, []Pipeline{bronze(lake, budget.RowsPerEpochLimit(2, budget.Warn))})
	if res := mustUpdate(t, engine, "ingest", RunOptions{Cause: "manual"}); res.Epochs != 1 {
		t.Fatalf("update %+v, want one epoch over both files", res)
	}
	warned := firstBudgetEvent(t, lake.ckpt, "ingest", EventBudgetWarned)
	if !warned.Budget.OverLimit || warned.Budget.Action != budget.Warn {
		t.Errorf("warn event %+v", warned.Budget)
	}
	if !strings.Contains(warned.Message, "rows_per_epoch") {
		t.Errorf("message %q does not name the dimension", warned.Message)
	}
	lake.drop(rowsFile(11, 5)...)
	if res := mustUpdate(t, engine, "ingest", RunOptions{Cause: "schedule"}); res.Epochs != 1 {
		t.Fatalf("a warned pipeline stopped: %+v", res)
	}
	if rows := bronzeRows(t, lake.storage); len(rows) != 15 {
		t.Errorf("stored %d rows, want 15", len(rows))
	}
}

// TestBudgetStatusDuringUpdates reads the budget all the time, as a
// dashboard does and from a callback of the update itself, while updates
// commit, are canceled, and have their budget replaced. The race detector
// checks the access. Every replacement raises the limit, so a reading of a
// smaller limit than one already in place is a reading of a tracker that is
// gone.
func TestBudgetStatusDuringUpdates(t *testing.T) {
	lake := newLake(t)
	limited := func(rows int64) *dyn.Pipeline {
		return bronze(lake, budget.Declare(budget.RowsPerEpoch, float64(rows), budget.Warn))
	}
	var engine *Engine
	var inPlace atomic.Int64
	inPlace.Store(100)
	look := func() []budget.Status {
		least := float64(inPlace.Load())
		status := engine.BudgetStatus("ingest")
		if len(status) > 1 || len(status) == 1 && status[0].Limit < least {
			t.Errorf("budget %+v, want nothing or one limit of at least %v", status, least)
		}
		return status
	}
	var called atomic.Int32
	var cancelNext atomic.Pointer[context.CancelFunc]
	engine = serving(t, lake.ckpt, []Pipeline{limited(100)},
		OnEvent(func(event Event) {
			look()
			if event.Type == EventBudgetUsage {
				called.Add(1)
			}
		}),
		withHook(func(_ string, point hookPoint, _ uint64) error {
			if point == hookAfterOffsets {
				if cancel := cancelNext.Swap(nil); cancel != nil {
					(*cancel)()
				}
			}
			return nil
		}))

	done := make(chan struct{})
	var readers sync.WaitGroup
	for range 2 {
		readers.Go(func() {
			for {
				select {
				case <-done:
					return
				default:
					look()
				}
			}
		})
	}
	defer readers.Wait()
	defer close(done)
	const rounds = 10
	for round := range int64(rounds) {
		lake.drop(rowsFile(int(10*round), 2)...)
		mustUpdate(t, engine, "ingest", RunOptions{})
		lake.drop(rowsFile(int(10*round)+5, 3)...)
		ctx, cancel := context.WithCancel(t.Context())
		cancelNext.Store(&cancel)
		if result, err := engine.RunPipeline(ctx, "ingest", RunOptions{}); !errors.Is(err, context.Canceled) {
			t.Fatalf("the canceled update: %+v, %v", result, err)
		}
		if status := look(); len(status) != 1 || status[0].Used != 2 {
			t.Errorf("after the cancel %+v, want the 2 rows of the last epoch", status)
		}
		mustReplace(t, engine, limited(101+round))
		inPlace.Store(101 + round)
		look()
		mustUpdate(t, engine, "ingest", RunOptions{})
		if status := look(); len(status) != 1 || status[0].Used != 3 {
			t.Errorf("after the swap %+v, want the 3 rows of the replayed epoch", status)
		}
	}
	if called.Load() != 2*rounds {
		t.Errorf("%d readings during a commit, want %d", called.Load(), 2*rounds)
	}
}

// TestBudgetValidationAtAdd: the engine refuses a budget it cannot run.
func TestBudgetValidationAtAdd(t *testing.T) {
	lake := newLake(t)
	bad := budget.Limit{Dimension: budget.CPU, Window: "fortnight", Value: -1, Action: "halt", WarnRatio: 2}
	engine := New(testOpts(lake.ckpt)...)
	err := engine.Add(bronze(lake, bad), Triggered())
	if err == nil {
		t.Fatal("Add accepted a budget with a bad window, limit, action and warn threshold")
	}
	for _, want := range []string{"window", "limit", "action", "warn_at"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q does not name %s", err, want)
		}
	}
}

// TestBudgetAttributionOfCPUAndMemory: the two estimated dimensions are
// recorded, are marked as estimates, and — for a pipeline running on its
// own — add up to no more than the CPU the process used over the same
// stretch. The issue asks for a stated error; this is the statement. The
// engine reads the process, so one pipeline's share can only be at most
// all of it, and it is that bound alone the engine can honestly claim.
// With pipelines running at once their windows overlap and each one's
// figure includes the others' work, which is why these two are labelled
// estimates everywhere they appear.
func TestBudgetAttributionOfCPUAndMemory(t *testing.T) {
	lake := newLake(t)
	limits := []budget.Limit{
		// Far above anything the test reaches: this measures, it does not
		// breach.
		budget.CPULimit(time.Hour, budget.Warn),
		budget.MemoryLimit(1<<40, budget.Warn),
	}
	engine := serving(t, lake.ckpt, []Pipeline{bronze(lake, limits...)})

	before := processCPUSeconds()
	for batch := range 4 {
		lake.drop(rowsFile(batch*4000+1, 4000)...)
		mustUpdate(t, engine, "ingest", RunOptions{Cause: "manual"})
	}
	processUsed := processCPUSeconds() - before

	var attributed, peakMemory float64
	records := 0
	for _, event := range budgetEvents(t, lake.ckpt, "ingest") {
		if event.Type != EventBudgetUsage {
			continue
		}
		records++
		attributed += event.Budget.Usage[budget.CPU]
		peakMemory = max(peakMemory, event.Budget.Usage[budget.Memory])
	}
	if records != 4 {
		t.Fatalf("%d usage records, want one per committed epoch", records)
	}
	if peakMemory <= 0 {
		t.Fatalf("the memory peak was recorded as %v bytes", peakMemory)
	}
	// CPU is the busy share of the process (total minus idle) over the
	// epoch. A short epoch on a mostly idle machine can honestly measure
	// zero, which is part of why this dimension is an estimate, so the
	// test does not demand that it be positive — only that it is never
	// more than the process itself used.
	if attributed < 0 {
		t.Fatalf("attributed %v cpu seconds, which is not a quantity of work", attributed)
	}
	// The stated bound, for one pipeline running alone: what is charged to
	// it is at most what the process used. A little slack covers the two
	// readings being taken at slightly different moments.
	if attributed > processUsed*1.05+0.05 {
		t.Errorf("charged %.3f cpu seconds to the pipeline, but the process used %.3f over the same stretch",
			attributed, processUsed)
	}

	// Both are marked as estimates wherever they are reported.
	state, err := ReadBudgetState(t.Context(), lake.ckpt, "ingest", budget.Of(limits...))
	if err != nil {
		t.Fatal(err)
	}
	if len(state.Status) != 2 {
		t.Fatalf("%d statuses, want one per limit", len(state.Status))
	}
	for _, status := range state.Status {
		if !status.Estimated {
			t.Errorf("%s is reported as measured, but it is read from the whole process", status.Dimension)
		}
	}
	// And the measure of each is the right shape: cpu adds up over the
	// day, memory is the peak of the epochs, not their sum.
	if budget.CPU.Measure() != budget.Total || budget.Memory.Measure() != budget.Peak {
		t.Errorf("cpu is a %s and memory a %s", budget.CPU.Measure(), budget.Memory.Measure())
	}
}

// processCPUSeconds is the busy CPU this process has used, by the same
// reading the engine attributes from: the total class less the idle one.
func processCPUSeconds() float64 {
	sample := []metrics.Sample{
		{Name: "/cpu/classes/total:cpu-seconds"},
		{Name: "/cpu/classes/idle:cpu-seconds"},
	}
	metrics.Read(sample)
	var total, idle float64
	if sample[0].Value.Kind() == metrics.KindFloat64 {
		total = sample[0].Value.Float64()
	}
	if sample[1].Value.Kind() == metrics.KindFloat64 {
		idle = sample[1].Value.Float64()
	}
	return max(total-idle, 0)
}

// rowsWritten sums the changes the first committed epoch of a pipeline
// wrote to its tables, for comparison with rows_per_epoch.
func rowsWritten(t *testing.T, ckpt, pipeline string) int64 {
	t.Helper()
	all, err := ReadEvents(t.Context(), ckpt, pipeline)
	if err != nil {
		t.Fatal(err)
	}
	for _, event := range all {
		if event.Type != EventEpochCommitted {
			continue
		}
		var written int64
		for _, committed := range event.Tables {
			written += int64(committed.Rows)
		}
		return written
	}
	t.Fatalf("pipeline %s committed no epoch", pipeline)
	return 0
}

// TestRowsPerEpochCountsWhatTheSourcesRead: rows_per_epoch is the changes
// an epoch read, so a row counts once however many tables it reaches. Here
// five rows reach a streaming table and a view over it: ten changes are
// written, five are read.
func TestRowsPerEpochCountsWhatTheSourcesRead(t *testing.T) {
	lake := newLake(t)
	lake.drop(rowsFile(1, 5)...)
	pipeline := dyn.NewPipeline("ingest", dyn.Storage(lake.storage),
		dyn.Budget(budget.RowsPerEpochLimit(1000, budget.Warn)))
	pipeline.StreamingTable("bronze", pipeline.ReadFiles("raw", lake.landing, dyn.JSON))
	pipeline.MaterializedView("per_amount", pipeline.ReadTable("bronze").GroupBy("amount").Agg(dyn.Count().As("n")))
	engine := serving(t, lake.ckpt, []Pipeline{pipeline})

	mustUpdate(t, engine, "ingest", RunOptions{Cause: "manual"})
	usage := firstBudgetEvent(t, lake.ckpt, "ingest", EventBudgetUsage)
	if got := usage.Budget.Usage[budget.RowsPerEpoch]; got != 5 {
		t.Errorf("rows_per_epoch = %v, want the 5 rows the source read", got)
	}
	if written := rowsWritten(t, lake.ckpt, "ingest"); written != 10 {
		t.Errorf("the epoch wrote %d changes, want 10: 5 to bronze and 5 to the view", written)
	}
}

// TestRowsPerEpochCountsWhatTypedSourcesRead is the same for a typed
// pipeline, whose budget comes from Budget: six items reach the items
// table and two stock rows.
func TestRowsPerEpochCountsWhatTypedSourcesRead(t *testing.T) {
	storage, ckpt := memURL("lake"), memURL("ckpt")
	items := typedtest.NewSource[Item]("items")
	items.Insert(Item{"a", 1}, Item{"a", 2}, Item{"a", 3}, Item{"b", 1}, Item{"b", 2}, Item{"b", 3})
	engine := New(testOpts(ckpt)...)
	if err := engine.Add(inventoryPipeline(storage, items), Triggered(),
		Budget(budget.Of(budget.RowsPerEpochLimit(1000, budget.Warn)))); err != nil {
		t.Fatal(err)
	}
	if err := engine.Run(t.Context()); err != nil {
		t.Fatal(err)
	}
	usage := firstBudgetEvent(t, ckpt, "inventory", EventBudgetUsage)
	if got := usage.Budget.Usage[budget.RowsPerEpoch]; got != 6 {
		t.Errorf("rows_per_epoch = %v, want the 6 items the source read", got)
	}
	if written := rowsWritten(t, ckpt, "inventory"); written != 8 {
		t.Errorf("the epoch wrote %d changes, want 8: 6 items and 2 stock rows", written)
	}
}
