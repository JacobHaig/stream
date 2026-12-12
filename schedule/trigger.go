package schedule

import (
	"fmt"
	"strings"
	"time"

	"github.com/uhstray-io/stream/observe"
)

// Trigger says when the service runs a pipeline's updates.
type Trigger struct {
	kind     string // every, on_arrival, continuous, cron, manual, once
	interval time.Duration
	settle   time.Duration
	cron     *Cron
}

// Every checks the sources every interval and runs an update when one of
// them has new input (or an upstream pipeline committed a table it reads).
func Every(interval time.Duration) Trigger { return Trigger{kind: "every", interval: interval} }

// Defaults of OnArrival.
const (
	// DefaultArrivalCheck is how often OnArrival looks at the sources.
	DefaultArrivalCheck = 250 * time.Millisecond
	// DefaultArrivalSettle is how long OnArrival waits for the input to
	// stop changing before it starts an epoch.
	DefaultArrivalSettle = time.Second
)

// maxSettleWait is how many settle windows a pipeline waits at most. Input
// that never stops changing would otherwise hold an update off forever, so
// after this many windows the pipeline runs with what is there.
const maxSettleWait = 10

// OnArrival runs an update soon after a file lands in a source folder. It
// looks at the sources every check, and starts an epoch once their input
// has stopped changing for settle. Either at 0 takes DefaultArrivalCheck
// or DefaultArrivalSettle; for no settle window at all, use Every.
//
// The check is cheap: a file source asks its folder for a change token
// rather than listing it (see package source/files), so looking a few
// times a second costs about as much as one stat.
//
// The settle window decides when an update starts. A file's size is part
// of the offset that names it, so a file that is still growing keeps the
// sources' offsets moving and the update waits, which gathers a burst of
// files into few epochs. Input that never stops changing is not held off
// forever: after maxSettleWait windows the pipeline runs with what is
// there.
//
// The window holds for the start of an update, not for every epoch in it.
// An update runs epochs back to back until its input is consumed, and
// those epochs ask the sources for their files directly, with no window
// in between. A writer that renames each finished file into place (the
// way the file source asks for, see source/files) is safe either way,
// because such a file is complete the moment it is visible. A writer that
// cannot rename, and appends to a file under its final name, needs the
// source's own window instead: stream.SettleFor (files.SettleFor) leaves
// a file alone until it has stopped changing, and every epoch honors it.
func OnArrival(check, settle time.Duration) Trigger {
	if check <= 0 {
		check = DefaultArrivalCheck
	}
	if settle <= 0 {
		settle = DefaultArrivalSettle
	}
	return Trigger{kind: "on_arrival", interval: check, settle: settle}
}

// Continuous runs updates back to back: when a check finds nothing new, it
// waits the service's ContinuousIdle (default 1s) and checks again.
func Continuous() Trigger { return Trigger{kind: "continuous"} }

// CronTrigger checks the sources at the times of a cron expression and runs
// an update when one of them has new input.
func CronTrigger(c *Cron) Trigger { return Trigger{kind: "cron", cron: c} }

// Manual runs updates only when asked (RunNow, the API or the dashboard),
// or when an upstream pipeline commits a table it reads.
func Manual() Trigger { return Trigger{kind: "manual"} }

// Once runs one update when the service starts (after the pipeline's
// upstreams ran theirs), then stops. A service whose pipelines are all
// Once returns from Run when they are done: this is `stream run --once`.
func Once() Trigger { return Trigger{kind: "once"} }

// ParseTrigger parses a trigger as text: "every 30s", "on_arrival"
// (optionally "on_arrival 250ms settle 2s"), "continuous",
// "cron */5 * * * *" (optionally "cron 0 6 * * * in Europe/Paris"),
// "manual" or "once". A bare duration ("30s") means every.
func ParseTrigger(s string) (Trigger, error) {
	s = strings.TrimSpace(s)
	kind, rest, _ := strings.Cut(s, " ")
	rest = strings.TrimSpace(rest)
	switch strings.ToLower(kind) {
	case "continuous", "manual", "once":
		if rest != "" {
			return Trigger{}, fmt.Errorf("trigger %q: %s takes no argument", s, kind)
		}
		return Trigger{kind: strings.ToLower(kind)}, nil
	case "on_arrival":
		return parseOnArrival(s, rest)
	case "every":
		d, err := time.ParseDuration(rest)
		if err != nil || d <= 0 {
			return Trigger{}, fmt.Errorf("trigger %q: want a positive duration such as 30s", s)
		}
		return Every(d), nil
	case "cron":
		expr, tz, _ := strings.Cut(rest, " in ")
		if !strings.Contains(rest, " in ") {
			expr, tz = rest, ""
		}
		c, err := ParseCron(strings.TrimSpace(expr))
		if err == nil && tz != "" {
			c, err = ParseCronIn(strings.TrimSpace(expr), strings.TrimSpace(tz))
		}
		if err != nil {
			return Trigger{}, fmt.Errorf("trigger %q: %w", s, err)
		}
		return CronTrigger(c), nil
	}
	if d, err := time.ParseDuration(s); err == nil && d > 0 {
		return Every(d), nil
	}
	return Trigger{}, fmt.Errorf("trigger %q: want every <duration>, on_arrival, continuous, cron <expr>, manual or once", s)
}

// parseOnArrival reads "on_arrival", "on_arrival 250ms" or
// "on_arrival 250ms settle 2s"; rest is everything after the kind.
func parseOnArrival(s, rest string) (Trigger, error) {
	bad := func() (Trigger, error) {
		return Trigger{}, fmt.Errorf("trigger %q: want on_arrival, on_arrival <interval>, or on_arrival <interval> settle <duration>", s)
	}
	if rest == "" {
		return OnArrival(0, 0), nil
	}
	first, more, _ := strings.Cut(rest, " ")
	check, err := time.ParseDuration(first)
	if err != nil || check <= 0 {
		return bad()
	}
	more = strings.TrimSpace(more)
	if more == "" {
		return OnArrival(check, 0), nil
	}
	word, value, ok := strings.Cut(more, " ")
	if !ok || strings.ToLower(word) != "settle" {
		return bad()
	}
	settle, err := time.ParseDuration(strings.TrimSpace(value))
	if err != nil || settle <= 0 {
		return bad()
	}
	return OnArrival(check, settle), nil
}

// Kind returns every, on_arrival, continuous, cron, manual or once.
func (t Trigger) Kind() string {
	if t.kind == "" {
		return "manual"
	}
	return t.kind
}

// String returns the trigger as ParseTrigger reads it.
func (t Trigger) String() string { return t.API().String() }

// API returns the trigger as the API describes it.
func (t Trigger) API() observe.Trigger {
	out := observe.Trigger{Kind: t.Kind()}
	switch t.kind {
	case "every":
		out.Every = t.interval.String()
	case "on_arrival":
		out.Every, out.Settle = t.interval.String(), t.settle.String()
	case "cron":
		out.Cron = t.cron.String()
		if loc := t.cron.Location(); loc != nil && loc != time.Local {
			out.Timezone = loc.String()
		}
	}
	return out
}

// next returns when the trigger checks next after the check at last.
func (t Trigger) next(last time.Time, idle time.Duration) (time.Time, bool) {
	switch t.kind {
	case "every", "on_arrival":
		return last.Add(t.interval), true
	case "continuous":
		return last.Add(idle), true
	case "cron":
		n := t.cron.Next(last)
		return n, !n.IsZero()
	}
	return time.Time{}, false
}
