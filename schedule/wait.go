package schedule

import "time"

// Limits of the cron gap search: enough steps for a dense expression to
// show its longest gap, and enough span for a sparse one (monthly, yearly)
// to show two.
const (
	cronGapSteps = 2000
	cronGapSpan  = 800 * 24 * time.Hour
)

// WorstWait is the longest a trigger can leave input sitting unread before
// the pipeline looks for it, counting nothing but the schedule. forever is
// true for a trigger that may never look again on its own (manual, once),
// and for a cron that matches no time.
//
// It is what a freshness bound is checked against: a bound shorter than
// this wait cannot be met, however fast the pipeline runs. idle is the
// service's ContinuousIdle; 0 takes the default.
//
// The wait does not include how long an update takes, because that is not
// known before the pipeline has run. A bound therefore has to leave room
// for the run itself on top of this wait.
func (trigger Trigger) WorstWait(idle time.Duration) (wait time.Duration, forever bool) {
	if idle <= 0 {
		idle = time.Second
	}
	switch trigger.Kind() {
	case "every":
		return trigger.interval, false
	case "on_arrival":
		// A file that lands just after a check waits a whole check
		// interval, and the settle window then holds the update until the
		// input stops changing, for at most maxSettleWait windows.
		return trigger.interval + maxSettleWait*trigger.settle, false
	case "continuous":
		return idle, false
	case "cron":
		return largestCronGap(trigger.cron, time.Now())
	}
	return 0, true // manual, once
}

// largestCronGap returns the longest time between two runs of a cron
// expression, which is what a bound has to clear: the nominal period is
// not enough, because "0 9 * * 1" runs weekly, not hourly, and "0 0 1 * *"
// leaves 31 days between two runs in a long month.
func largestCronGap(cron *Cron, from time.Time) (gap time.Duration, forever bool) {
	if cron == nil {
		return 0, true
	}
	next := cron.Next(from)
	if next.IsZero() {
		return 0, true
	}
	// The wait starts when input lands, which can be just after a run, so
	// the first gap counts from the first run, not from now.
	start, gaps := next, 0
	for step := 0; step < cronGapSteps; step++ {
		later := cron.Next(next)
		if later.IsZero() {
			break
		}
		if between := later.Sub(next); between > gap {
			gap = between
		}
		next, gaps = later, gaps+1
		if next.Sub(start) >= cronGapSpan && gaps >= 2 {
			break
		}
	}
	if gaps == 0 {
		return 0, true // it matches once and never again
	}
	return gap, false
}
