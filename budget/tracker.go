package budget

import (
	"fmt"
	"slices"
	"sync"
	"time"
)

// A tracker folds a pipeline's per-epoch usage records into one running
// total per declared limit and says what is due after each epoch.
//
// The totals are not kept anywhere of their own. Every record is written
// to the pipeline's event log as it is measured, and a tracker is rebuilt
// by replaying that log, so a restart finds the same totals it had before
// and a reader of the lake can work them out without this process. That is
// also why the fold is exact and order-independent within a window: a sum,
// a maximum, or the latest reading, never an average or a rate.

// State is where one limit stands.
type State string

// The states, in increasing severity.
const (
	// StateOK: usage is below the warn threshold.
	StateOK State = "ok"
	// StateWarned: usage passed the warn threshold, not the limit.
	StateWarned State = "warned"
	// StateThrottled: the limit was passed and its action is throttle.
	StateThrottled State = "throttled"
	// StatePaused: the limit was passed and its action is pause.
	StatePaused State = "paused"
	// StateFailed: the limit was passed and its action is fail.
	StateFailed State = "failed"
)

// States are every state, in increasing severity.
var States = []State{StateOK, StateWarned, StateThrottled, StatePaused, StateFailed}

// Severity orders the states; a larger number is more severe.
func (state State) Severity() int { return slices.Index(States, state) }

// stateOf is the state an action puts a passed limit in.
func stateOf(action Action) State {
	switch action {
	case Throttle:
		return StateThrottled
	case Pause:
		return StatePaused
	case Fail:
		return StateFailed
	}
	return StateWarned
}

// Breach is one limit asking for something to happen.
type Breach struct {
	// Limit is the limit that was passed, or whose warn threshold was.
	Limit Limit
	// Used is the window total measured, and Ratio is it over the limit.
	Used  float64
	Ratio float64
	// Action is what to do: the limit's own action when the limit itself
	// was passed, and Warn when only the warn threshold was.
	Action Action
	// OverLimit is false for a warn-threshold breach.
	OverLimit bool
	// WindowEnd is when the window resets, zero for the epoch window.
	WindowEnd time.Time
	// Detail says more where there is more to say, such as how much of a
	// storage reading is retained versions.
	Detail string
}

// Message is the breach in one plain sentence.
func (breach Breach) Message() string {
	unit := breach.Limit.Dimension.Unit()
	what := "passed its limit of"
	if !breach.OverLimit {
		what = fmt.Sprintf("passed %s of its limit of", FormatRatio(breach.Limit.WarnRatio))
	}
	out := fmt.Sprintf("%s used %s per %s, which %s %s", breach.Limit.Dimension,
		Format(unit, breach.Used), breach.Limit.Window, what, Format(unit, breach.Limit.Value))
	if breach.Limit.Dimension.Estimated() {
		out += " (an estimate: the figure is process-wide)"
	}
	if breach.Detail != "" {
		out += "; " + breach.Detail
	}
	return out
}

// Status is where one limit stands now, for metrics and the dashboard.
type Status struct {
	Dimension Dimension `json:"dimension"`
	Window    Window    `json:"window"`
	Action    Action    `json:"action"`
	Limit     float64   `json:"limit"`
	Used      float64   `json:"used"`
	Ratio     float64   `json:"ratio"`
	State     State     `json:"state"`
	// Estimated repeats Dimension.Estimated, so that a reader of the JSON
	// alone knows the figure is not exact.
	Estimated bool `json:"estimated"`
	// WindowEnd is when the window resets, zero for the epoch window.
	WindowEnd time.Time `json:"window_end,omitzero"`
	// Unit is how Limit and Used are written: seconds, bytes or count.
	Unit Unit `json:"unit"`
}

// running is the window total of one dimension.
type running struct {
	start time.Time // the start of the window the total belongs to
	value float64
	// warned and acted say whether this window already reported passing
	// the warn threshold and the limit, so that a breach is recorded once
	// per window instead of once per epoch.
	warned bool
	acted  bool
	// quiet silences the limit for the rest of this window, after a person
	// resumed a pipeline the limit paused.
	quiet bool
}

// Tracker holds a pipeline's budget and its window totals.
//
// It is safe for concurrent use: the pipeline's runner folds its epochs in
// while a dashboard reads the status. Each call sees a whole record or none
// of it. The tracker calls nothing while it holds its lock.
type Tracker struct {
	budget Budget // never changes

	guard   sync.Mutex // held to use what follows
	totals  map[Dimension]*running
	paused  *Limit
	failed  *Limit
	pausedA time.Time
	last    time.Time // the time of the newest record folded in
}

// NewTracker returns a tracker for a budget. A zero budget gives a tracker that
// measures nothing and never acts.
func NewTracker(declared Budget) *Tracker {
	tracker := &Tracker{budget: declared.Clone(), totals: map[Dimension]*running{}}
	for _, limit := range tracker.budget.Limits {
		tracker.totals[limit.Dimension] = &running{}
	}
	return tracker
}

// Budget returns an independent copy of the declared budget.
func (tracker *Tracker) Budget() Budget { return tracker.budget.Clone() }

// Active reports whether the pipeline declared any limit.
func (tracker *Tracker) Active() bool { return tracker != nil && !tracker.budget.IsZero() }

// Dimensions returns the dimensions the engine has to measure, in a fixed
// order. An engine measures only these, so a pipeline with no budget pays
// for nothing.
func (tracker *Tracker) Dimensions() []Dimension {
	if !tracker.Active() {
		return nil
	}
	out := make([]Dimension, 0, len(tracker.budget.Limits))
	for _, dimension := range Dimensions {
		if _, declared := tracker.budget.Of(dimension); declared {
			out = append(out, dimension)
		}
	}
	return out
}

// Record folds one epoch's usage in and returns what is due, in dimension
// order so that two runs of the same epochs report the same breaches in
// the same order.
//
// It reports a limit once per window: the first epoch that passes the warn
// threshold warns, the first that passes the limit acts, and the epochs
// after them in the same window are folded in silently. The window's reset
// clears both.
func (tracker *Tracker) Record(record Record) []Breach {
	return tracker.fold(record, true)
}

// Replay folds a record in without reporting anything. It is how a tracker
// is rebuilt from the event log: the breaches of those epochs were
// recorded when they happened, and reporting them again would act on a
// pause the log already shows.
func (tracker *Tracker) Replay(record Record) { tracker.fold(record, false) }

// fold is Record, reporting or silent.
func (tracker *Tracker) fold(record Record, reporting bool) []Breach {
	if !tracker.Active() {
		return nil
	}
	tracker.guard.Lock()
	defer tracker.guard.Unlock()
	moment := record.Moment.UTC()
	if moment.After(tracker.last) {
		tracker.last = moment
	}
	var breaches []Breach
	for _, limit := range tracker.budget.Limits {
		value, measured := record.Usage[limit.Dimension]
		total := tracker.totals[limit.Dimension]
		tracker.roll(limit, moment, true)
		if !measured {
			continue
		}
		switch limit.Dimension.Measure() {
		case Peak:
			total.value = max(total.value, value)
		case Level:
			total.value = value
		default:
			total.value += value
		}
		if total.quiet {
			continue
		}
		breach := Breach{Limit: limit, Used: total.value, WindowEnd: limit.Window.End(moment)}
		if limit.Value > 0 {
			breach.Ratio = total.value / limit.Value
		}
		switch {
		case total.value >= limit.Value:
			if total.acted {
				continue
			}
			total.acted, total.warned = true, true
			breach.Action, breach.OverLimit = limit.Action, true
		case total.value >= limit.WarnValue():
			if total.warned {
				continue
			}
			total.warned = true
			breach.Action = Warn
		default:
			continue
		}
		if !reporting {
			continue
		}
		breaches = append(breaches, breach)
	}
	return breaches
}

// roll starts a new window when moment falls outside the one the running
// total belongs to. The caller holds the lock. newRecord says a committed
// epoch is being folded in, which is the only thing that ends an epoch
// window: every epoch is its own, and a clock reading on its own must not
// throw one away.
//
// A pause whose limit declared auto_resume goes with the window. A failure
// never does: a fail is a stop, and a person decides when a stopped
// pipeline runs again.
func (tracker *Tracker) roll(limit Limit, moment time.Time, newRecord bool) {
	total := tracker.totals[limit.Dimension]
	if total == nil {
		return
	}
	if limit.Window == Epoch {
		if newRecord {
			*total = running{start: moment}
		}
		return
	}
	start := limit.Window.Start(moment)
	if !total.start.IsZero() && total.start.Equal(start) {
		return
	}
	*total = running{start: start}
	if tracker.paused != nil && tracker.paused.Dimension == limit.Dimension && limit.AutoResume {
		tracker.paused, tracker.pausedA = nil, time.Time{}
	}
}

// Check says what a limit asks for before the next epoch is planned.
//
// A pause and a fail act once and then hold: the epoch that passed the
// limit is the last one, and nothing else runs until a person resumes the
// pipeline or the window resets. Without this check a paused pipeline that
// is woken by hand would run one more epoch every time, and the overshoot
// would stop being one epoch.
func (tracker *Tracker) Check(moment time.Time) (Breach, bool) {
	if !tracker.Active() {
		return Breach{}, false
	}
	tracker.guard.Lock()
	defer tracker.guard.Unlock()
	moment = moment.UTC()
	for _, limit := range tracker.budget.Limits {
		// Rolling here is what lets a window reset lift a pause without an
		// epoch having to run inside the new window first.
		tracker.roll(limit, moment, false)
	}
	held := tracker.failed
	action := Fail
	if held == nil {
		held, action = tracker.paused, Pause
	}
	if held == nil {
		return Breach{}, false
	}
	total := tracker.totals[held.Dimension]
	breach := Breach{Limit: *held, Used: total.value, Action: action, OverLimit: true,
		WindowEnd: held.Window.End(moment)}
	if held.Value > 0 {
		breach.Ratio = total.value / held.Value
	}
	return breach, true
}

// MarkPaused records that a limit paused the pipeline. The engine calls it
// when it acts, and the replay of a budget_paused event calls it again, so
// a restart finds the pipeline where it left it.
func (tracker *Tracker) MarkPaused(limit Limit, moment time.Time) {
	tracker.guard.Lock()
	defer tracker.guard.Unlock()
	paused := limit
	tracker.paused, tracker.pausedA = &paused, moment.UTC()
	if total := tracker.totals[limit.Dimension]; total != nil {
		total.acted, total.warned = true, true
	}
}

// MarkFailed records that a limit failed the pipeline.
func (tracker *Tracker) MarkFailed(limit Limit, moment time.Time) {
	tracker.guard.Lock()
	defer tracker.guard.Unlock()
	failed := limit
	tracker.failed = &failed
	if total := tracker.totals[limit.Dimension]; total != nil {
		total.acted, total.warned = true, true
	}
}

// MarkResumed clears a pause or a failure and silences the limit that
// caused it for the rest of its window.
//
// Silencing is the point. The window total does not go away when a person
// resumes a pipeline — the resources were spent — so without it the next
// epoch would pass the same limit again and pause the pipeline a second
// time, and a resume would buy exactly one epoch. A limit that is passed
// and forgiven stays forgiven until its window resets.
func (tracker *Tracker) MarkResumed(moment time.Time) {
	tracker.guard.Lock()
	defer tracker.guard.Unlock()
	for _, held := range []*Limit{tracker.paused, tracker.failed} {
		if held == nil {
			continue
		}
		if total := tracker.totals[held.Dimension]; total != nil && held.Window != Epoch {
			total.quiet = true
		}
	}
	tracker.paused, tracker.failed, tracker.pausedA = nil, nil, time.Time{}
}

// Reconcile drops a pause or a failure that the budget as it stands now
// no longer calls for.
//
// It is for the budget that was raised. A tracker rebuilt from the event
// log replays a pause that an older, smaller limit asked for; measuring
// that same window against the limit in force today is what makes raising
// a limit in stream.yaml the plain way to let a held pipeline run again.
// A limit whose dimension is no longer declared holds nothing either.
func (tracker *Tracker) Reconcile() {
	tracker.guard.Lock()
	defer tracker.guard.Unlock()
	for _, held := range []**Limit{&tracker.paused, &tracker.failed} {
		if *held == nil {
			continue
		}
		current, declared := tracker.budget.Of((*held).Dimension)
		total := tracker.totals[(*held).Dimension]
		if !declared || total == nil || total.value < current.Value {
			*held = nil
			continue
		}
		// Hold on, under the limit in force now.
		**held = current
	}
	if tracker.paused == nil && tracker.failed == nil {
		tracker.pausedA = time.Time{}
	}
}

// Paused returns the limit that paused the pipeline.
func (tracker *Tracker) Paused() (Limit, bool) {
	if tracker == nil {
		return Limit{}, false
	}
	tracker.guard.Lock()
	defer tracker.guard.Unlock()
	if tracker.paused == nil {
		return Limit{}, false
	}
	return *tracker.paused, true
}

// Failed returns the limit that failed the pipeline.
func (tracker *Tracker) Failed() (Limit, bool) {
	if tracker == nil {
		return Limit{}, false
	}
	tracker.guard.Lock()
	defer tracker.guard.Unlock()
	if tracker.failed == nil {
		return Limit{}, false
	}
	return *tracker.failed, true
}

// Throttled reports whether any limit whose action is throttle is over its
// limit now.
func (tracker *Tracker) Throttled() bool {
	if !tracker.Active() {
		return false
	}
	tracker.guard.Lock()
	defer tracker.guard.Unlock()
	for _, limit := range tracker.budget.Limits {
		if limit.Action != Throttle {
			continue
		}
		total := tracker.totals[limit.Dimension]
		if total != nil && !total.quiet && total.value >= limit.Value {
			return true
		}
	}
	return false
}

// Total returns the window total of a dimension now.
func (tracker *Tracker) Total(dimension Dimension) float64 {
	if !tracker.Active() {
		return 0
	}
	tracker.guard.Lock()
	defer tracker.guard.Unlock()
	if total := tracker.totals[dimension]; total != nil {
		return total.value
	}
	return 0
}

// Status returns where each limit stands, in dimension order.
func (tracker *Tracker) Status(moment time.Time) []Status {
	if !tracker.Active() {
		return nil
	}
	tracker.guard.Lock()
	defer tracker.guard.Unlock()
	moment = moment.UTC()
	out := make([]Status, 0, len(tracker.budget.Limits))
	for _, limit := range tracker.budget.Limits {
		total := tracker.totals[limit.Dimension]
		status := Status{Dimension: limit.Dimension, Window: limit.Window, Action: limit.Action,
			Limit: limit.Value, Used: total.value, Estimated: limit.Dimension.Estimated(),
			Unit: limit.Dimension.Unit(), State: StateOK}
		if limit.Value > 0 {
			status.Ratio = total.value / limit.Value
		}
		if limit.Window != Epoch {
			status.WindowEnd = limit.Window.End(moment)
		}
		switch {
		case tracker.failed != nil && tracker.failed.Dimension == limit.Dimension:
			status.State = StateFailed
		case tracker.paused != nil && tracker.paused.Dimension == limit.Dimension:
			status.State = StatePaused
		case total.quiet:
			// Forgiven for this window: the numbers still show, the state
			// does not claim the pipeline is held.
			if total.value >= limit.WarnValue() {
				status.State = StateWarned
			}
		case total.value >= limit.Value:
			status.State = stateOf(limit.Action)
		case total.value >= limit.WarnValue():
			status.State = StateWarned
		}
		out = append(out, status)
	}
	return out
}

// State is the most severe state of any limit.
func (tracker *Tracker) State(moment time.Time) State {
	worst := StateOK
	for _, status := range tracker.Status(moment) {
		if status.State.Severity() > worst.Severity() {
			worst = status.State
		}
	}
	return worst
}
