package schedule

import (
	"fmt"
	"strings"
	"time"

	"github.com/uhstray-io/stream/observe"
)

// Trigger says when the service runs a pipeline's updates.
type Trigger struct {
	kind     string // every, continuous, cron, manual, once
	interval time.Duration
	cron     *Cron
}

// Every checks the sources every interval and runs an update when one of
// them has new input (or an upstream pipeline committed a table it reads).
func Every(interval time.Duration) Trigger { return Trigger{kind: "every", interval: interval} }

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

// ParseTrigger parses a trigger as text: "every 30s", "continuous",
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
	return Trigger{}, fmt.Errorf("trigger %q: want every <duration>, continuous, cron <expr>, manual or once", s)
}

// Kind returns every, continuous, cron, manual or once.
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
	case "every":
		return last.Add(t.interval), true
	case "continuous":
		return last.Add(idle), true
	case "cron":
		n := t.cron.Next(last)
		return n, !n.IsZero()
	}
	return time.Time{}, false
}
