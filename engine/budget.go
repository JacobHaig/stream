package engine

import (
	"context"
	"fmt"
	"time"

	"github.com/uhstray-io/stream/budget"
	"github.com/uhstray-io/stream/storage"
	"github.com/uhstray-io/stream/storage/s3"
	"github.com/uhstray-io/stream/table"
)

// Cost budgets
//
// A pipeline may declare what it is allowed to spend. The engine measures
// what each committed epoch used, writes the reading to the event log, and
// compares the window total with the declaration. What it then does —
// warn, throttle, pause or fail — happens between epochs and never inside
// one, so the commit log, the offset log and the table versions always end
// at the same committed epoch and exactly-once still holds.
//
// Nothing of this is kept anywhere but the event log. The window totals
// are the log's usage records folded together, and the pause is the log's
// pause event with no resume after it, so a restart finds the same numbers
// and the same pause. Reading them needs no state of this process, which
// is also what lets a dashboard elsewhere show them.
//
// A pipeline that declares no budget measures nothing: the dimensions are
// chosen from the declaration, so an undeclared one costs not even a
// clock reading.

// ErrorKindBudget is the ErrorKind of a pipeline a budget failed.
const ErrorKindBudget = "budget_exceeded"

// BudgetError reports that a pipeline passed a limit whose action is fail.
// The failure is never retried: trying the same epoch again would spend
// the same resources.
type BudgetError struct {
	Pipeline string
	Breach   budget.Breach
}

func (budgetError *BudgetError) Error() string {
	return fmt.Sprintf("pipeline %s is over its budget: %s", budgetError.Pipeline, budgetError.Breach.Message())
}

// budgetedPipeline is implemented by a pipeline definition that declares a
// budget of its own (stream.Budget).
type budgetedPipeline interface {
	Budget() budget.Budget
}

// Budget gives the pipeline a budget, over one its definition
// declares. Use it when the budget comes from somewhere the definition
// does not know about, such as a configuration file.
func Budget(declared budget.Budget) PipelineOption {
	return func(def *pipelineDef) { def.budget, def.budgetSet = declared.Clone(), true }
}

// BudgetOf returns the budget a pipeline definition declares, or the zero
// budget. The service reads it to know what to ask ReadBudgetState for.
func BudgetOf(pipeline Pipeline) budget.Budget {
	if declaring, ok := pipeline.(budgetedPipeline); ok {
		return declaring.Budget().Clone()
	}
	return budget.Budget{}
}

// budgetOf returns the budget a pipeline runs with: the option if one was
// given, else what the definition declares.
func budgetOf(pipeline Pipeline, def *pipelineDef) budget.Budget {
	if def.budgetSet {
		return def.budget
	}
	if declaring, ok := pipeline.(budgetedPipeline); ok {
		return declaring.Budget().Clone()
	}
	return budget.Budget{}
}

// tracker returns the runner's budget tracker, building it from the event
// log the first time. The log is read once per runner: an engine that
// serves updates keeps its runners between them, so a restart of the
// service is what reads the log again.
func (run *runner) tracker(ctx context.Context) (*budget.Tracker, error) {
	if run.budgets != nil {
		return run.budgets, nil
	}
	declared := run.def.budget
	tracker := budget.NewTracker(declared)
	if !tracker.Active() {
		run.setBudgets(tracker)
		return tracker, nil
	}
	reader := &EventReader{bucket: run.ckpt.b, pipeline: run.def.name, log: run.log, budgets: true}
	if err := reader.Read(ctx, func(event Event, _ EventPosition) { replayBudget(tracker, event) }); err != nil {
		return nil, err
	}
	// The declaration may have been raised since the pause was written. A
	// pipeline whose usage now fits its budget is not held by it.
	tracker.Reconcile()
	run.setBudgets(tracker)
	return tracker, nil
}

// setBudgets changes the tracker under the engine's lock, because
// BudgetStatus reads it without the pipeline's turn.
func (run *runner) setBudgets(tracker *budget.Tracker) {
	run.e.mu.Lock()
	defer run.e.mu.Unlock()
	run.budgets = tracker
}

// replayBudget folds one event of the log into a tracker being rebuilt.
func replayBudget(tracker *budget.Tracker, event Event) {
	if event.Budget == nil {
		return
	}
	switch event.Type {
	case EventBudgetUsage:
		tracker.Replay(budget.Record{Epoch: event.Epoch, Moment: event.Time, Usage: event.Budget.Usage})
	case EventBudgetPaused:
		if limit, declared := tracker.Budget().Of(event.Budget.Limit.Dimension); declared {
			tracker.MarkPaused(limit, event.Time)
		}
	case EventBudgetFailed:
		if limit, declared := tracker.Budget().Of(event.Budget.Limit.Dimension); declared {
			tracker.MarkFailed(limit, event.Time)
		}
	case EventBudgetResumed:
		tracker.MarkResumed(event.Time)
	}
}

// sourceRows is what rows_per_epoch counts: the changes the epoch read from
// its sources. Counting the changes written to tables instead would count
// a row once for every table it reaches, so the same input would cost more
// in a pipeline with a view over its streaming table than in one without.
// Every pipeline, typed, dynamic or SQL, reads its sources through
// readStat, and so does a recompute, which counts the history it reads
// again.
func (run *runner) sourceRows() int64 {
	var rows int64
	for _, stat := range run.reads {
		rows += stat.rows
	}
	return rows
}

// measureEpoch reads what the epoch that just committed used, for the
// dimensions the budget names and no others. rows is sourceRows.
func (run *runner) measureEpoch(ctx context.Context, tracker *budget.Tracker, rows int64,
	took time.Duration, process *EpochMetrics) (budget.Usage, int64, error) {
	usage := budget.Usage{}
	var retained int64
	for _, dimension := range tracker.Dimensions() {
		switch dimension {
		case budget.CPU:
			usage[dimension] = process.CPUSeconds
		case budget.Memory:
			usage[dimension] = float64(process.HeapBytes)
		case budget.EpochDuration:
			usage[dimension] = took.Seconds()
		case budget.RowsPerEpoch:
			usage[dimension] = float64(rows)
		case budget.S3Requests:
			usage[dimension] = float64(run.s3Epoch.Requests)
		case budget.EgressBytes:
			usage[dimension] = float64(run.s3Epoch.BytesIn)
		case budget.Storage:
			stored, held, err := run.measureStorage(ctx)
			if err != nil {
				return nil, 0, err
			}
			usage[dimension], retained = float64(stored), held
		}
	}
	return usage, retained, nil
}

// measureStorage reads exactly what the pipeline has stored: every byte
// under each of its tables (live data files, the files retained versions
// still read, and the log) and every byte of its checkpoints, which hold
// the offset log, the commit records and the operator state.
//
// It also returns how much of that no live version reads, so that a breach
// can say how much is retained history rather than data. Reaching a
// storage limit never shortens the retention window: time travel is what
// the window promises, and a budget does not get to break a promise.
func (run *runner) measureStorage(ctx context.Context) (stored, retained int64, err error) {
	for _, writtenTable := range run.g.Tables() {
		location := writtenTable.Location()
		bucket, err := storage.Open(ctx, location)
		if err != nil {
			return 0, 0, fmt.Errorf("budget: measure table %s: %w", writtenTable.Name(), err)
		}
		var under int64
		for info, err := range bucket.List(ctx, "") {
			if err != nil {
				return 0, 0, fmt.Errorf("budget: measure table %s: %w", writtenTable.Name(), err)
			}
			under += info.Size
		}
		stats, err := table.Measure(ctx, location, 0)
		if err != nil {
			return 0, 0, fmt.Errorf("budget: measure table %s: %w", writtenTable.Name(), err)
		}
		stored += under
		retained += max(under-stats.LiveBytes, 0)
	}
	for info, err := range run.ckpt.b.List(ctx, "") {
		if err != nil {
			return 0, 0, fmt.Errorf("budget: measure the checkpoints: %w", err)
		}
		stored += info.Size
	}
	return stored, retained, nil
}

// applyBudget records what a committed epoch used and writes what the
// declaration asks for to the event log. It runs after the commit record
// is durable, so nothing it does can leave an epoch half written; the
// worst a crash here costs is the reading of one epoch, and the epoch it
// belonged to is lost with it.
//
// It stops nothing itself. A pause or a failure goes into the tracker, and
// the loop asks the tracker before it plans the next epoch (budgetHold),
// so the one path decides for the epoch that breached and for every update
// after it, restarts included.
func (run *runner) applyBudget(ctx context.Context, epoch uint64, rows int64,
	took time.Duration, process *EpochMetrics) {
	tracker, err := run.tracker(ctx)
	if err != nil {
		run.log.Warn("engine: read the budget history", "pipeline", run.def.name, "error", err)
		return
	}
	if !tracker.Active() {
		return
	}
	usage, retained, err := run.measureEpoch(ctx, tracker, rows, took, process)
	if err != nil {
		// A budget that cannot be measured must not fail an epoch that has
		// already committed. The next epoch measures again.
		run.log.Warn("engine: measure the budget", "pipeline", run.def.name, "epoch", epoch, "error", err)
		return
	}
	now := time.Now().UTC()
	run.ev.emit(Event{Type: EventBudgetUsage, Epoch: epoch, Time: now,
		Budget: &BudgetEvent{Usage: usage, Status: tracker.Status(now)}})
	for _, breach := range tracker.Record(budget.Record{Epoch: epoch, Moment: now, Usage: usage}) {
		if breach.Limit.Dimension == budget.Storage && retained > 0 {
			breach.Detail = fmt.Sprintf("%s of it is versions kept for time travel, which the retention window protects",
				budget.FormatBytes(float64(retained)))
		}
		event := Event{Type: budgetEventType(breach.Action), Epoch: epoch, Time: now,
			Message: breach.Message(), Budget: breachEvent(breach)}
		switch breach.Action {
		case budget.Pause:
			tracker.MarkPaused(breach.Limit, now)
		case budget.Fail:
			tracker.MarkFailed(breach.Limit, now)
			event.Error = (&BudgetError{Pipeline: run.def.name, Breach: breach}).Error()
			event.ErrorKind = ErrorKindBudget
		}
		event.Budget.Status = tracker.Status(now)
		run.ev.emit(event)
	}
}

// budgetHold reports what a budget asks of the epoch about to be planned:
// a pause or a failure that is still in force holds it back. The error is
// the failure to report, nil for a pause (which is not a failure: the
// checkpoints are whole and a resume carries on from them).
//
// This is what bounds the overshoot to one epoch. The epoch that passed a
// limit ran to its end, because cutting it short would leave a half
// written epoch; the one after it does not start at all.
func (run *runner) budgetHold(ctx context.Context) (breach budget.Breach, held bool, failure error) {
	tracker, err := run.tracker(ctx)
	if err != nil {
		// A budget history that cannot be read must not stop a pipeline.
		// It is read again at the next start.
		run.log.Warn("engine: read the budget history", "pipeline", run.def.name, "error", err)
		return budget.Breach{}, false, nil
	}
	breach, held = tracker.Check(time.Now().UTC())
	if !held {
		return budget.Breach{}, false, nil
	}
	if breach.Action == budget.Fail {
		return breach, true, permanent(withKind(ErrorKindBudget, &BudgetError{Pipeline: run.def.name, Breach: breach}))
	}
	return breach, true, nil
}

// budgetThrottled reports whether a throttling limit is over its limit, so
// that the epoch reads less and the service runs it less often. Throttling
// changes timing and batch size only: the committed output of a throttled
// pipeline is the output it would have had without the budget.
func (run *runner) budgetThrottled() bool {
	return run.budgets != nil && run.budgets.Throttled()
}

// boundedSource is implemented by a source that can stop short of its
// newest offset, so that a throttled pipeline reads less in one epoch.
// parts are whatever the source counts in: a table version, a file.
//
// A source that does not implement it reads what it would have read, and
// the throttle is then only the longer wait between updates. That is safe
// either way, because an offset is opaque to the engine: only the source
// knows where it may stop.
type boundedSource interface {
	LatestWithin(ctx context.Context, from []byte, parts int) ([]byte, error)
}

// throttleParts is how many parts a throttled epoch reads from a bounded
// source. One is the smallest batch a source can give and still make
// progress, and the smaller the batch the sooner a window reset lets the
// pipeline run at full speed again.
//
// It is not a knob. Batch size changes timing, never output (ADR-0012),
// so there is nothing for a user to tune here and nothing a wrong value
// could make incorrect.
const throttleParts = 1

// budgetEventType is the event an action writes.
func budgetEventType(action budget.Action) EventType {
	switch action {
	case budget.Throttle:
		return EventBudgetThrottled
	case budget.Pause:
		return EventBudgetPaused
	case budget.Fail:
		return EventBudgetFailed
	}
	return EventBudgetWarned
}

// breachEvent is the payload of a breach event.
func breachEvent(breach budget.Breach) *BudgetEvent {
	return &BudgetEvent{
		Limit:     breach.Limit,
		Used:      breach.Used,
		Ratio:     breach.Ratio,
		Action:    breach.Action,
		OverLimit: breach.OverLimit,
		Estimated: breach.Limit.Dimension.Estimated(),
		WindowEnd: breach.WindowEnd,
		Detail:    breach.Detail,
	}
}

// sampleS3 reads what the pipeline has cost at the object store so far, so
// that an epoch's cost is the difference between two readings.
func (run *runner) sampleS3() s3.Usage { return s3.UsageOf(run.def.name) }

// BudgetState is where a pipeline's budget stands, read from its event
// log. The service reads it at start, so that a pipeline a budget paused
// is still paused after a restart.
type BudgetState struct {
	// Declared is the budget the state was read against.
	Declared budget.Budget
	// Paused and Failed say whether a limit holds the pipeline, and Limit
	// is the limit that does.
	Paused bool
	Failed bool
	Limit  budget.Limit
	// Status is where each limit stands, and State the most severe of them.
	Status []budget.Status
	State  budget.State
}

// ReadBudgetState reads a pipeline's budget state from the event log under
// the checkpoint location given to Checkpoints, measured against declared.
// It opens the location with the opener of ctx.
//
// A pipeline with no declared budget has no state: the reading is empty
// and the log is not read at all.
func ReadBudgetState(ctx context.Context, checkpointsURL, pipeline string, declared budget.Budget) (BudgetState, error) {
	state := BudgetState{Declared: declared, State: budget.StateOK}
	tracker := budget.NewTracker(declared)
	if !tracker.Active() {
		return state, nil
	}
	reader, err := OpenEventReader(ctx, checkpointsURL, pipeline, nil)
	if err != nil {
		return state, err
	}
	reader.budgets = true
	if err := reader.Read(ctx, func(event Event, _ EventPosition) { replayBudget(tracker, event) }); err != nil {
		return state, err
	}
	tracker.Reconcile()
	now := time.Now().UTC()
	state.Status, state.State = tracker.Status(now), tracker.State(now)
	if limit, held := tracker.Failed(); held {
		state.Failed, state.Limit = true, limit
	} else if limit, held := tracker.Paused(); held {
		state.Paused, state.Limit = true, limit
	}
	return state, nil
}

// BudgetStatus returns where a pipeline's budget stands in this engine,
// from the tracker the pipeline's runner holds. It returns nil for a
// pipeline with no budget, and for one that has not run yet, under this
// budget if Replace changed it.
//
// It waits for no update, so a callback of OnEvent may call it.
func (engine *Engine) BudgetStatus(name string) []budget.Status {
	// Read under the lock Replace drops the tracker with, so that no
	// reading of the old one comes back after Replace returned.
	engine.mu.Lock()
	defer engine.mu.Unlock()
	if engine.live == nil || engine.live.topo.runners[name] == nil {
		return nil
	}
	return engine.live.topo.runners[name].r.budgets.Status(time.Now().UTC())
}

// ResumeBudget lets a pipeline a budget paused or failed run again, and
// records the resume in its event log so that a restart does not pause it
// a second time.
//
// The limit that held the pipeline stays quiet until its window resets.
// Without that the next epoch would pass the same window total again and
// a resume would buy exactly one epoch.
func (engine *Engine) ResumeBudget(ctx context.Context, name string) error {
	group, runner, err := engine.enter(ctx, name)
	if err != nil {
		return err
	}
	defer engine.leave()
	_ = group
	if err := takeTurn(ctx, runner); err != nil {
		return err
	}
	defer func() { <-runner.turn }()
	run := runner.r
	tracker, err := run.tracker(engine.pipelineContext(ctx, run.def))
	if err != nil {
		return err
	}
	if !tracker.Active() {
		return nil
	}
	held, paused := tracker.Paused()
	if failed, over := tracker.Failed(); over {
		held, paused = failed, true
	}
	if !paused {
		return nil
	}
	now := time.Now().UTC()
	tracker.MarkResumed(now)
	run.ev.emit(Event{Type: EventBudgetResumed, Time: now,
		Message: fmt.Sprintf("resumed after %s; the limit stays quiet until its %s window resets", held.Dimension, held.Window),
		Budget:  &BudgetEvent{Limit: held, Action: budget.Warn, Status: tracker.Status(now)}})
	flush, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
	defer cancel()
	run.ev.flush(engine.pipelineContext(flush, run.def))
	return nil
}
