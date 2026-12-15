// Package freshness declares how far behind its sources a table may fall,
// and turns measurements of that lag into warn, breach and recovery events.
//
// A declaration says three things: which lag to measure, when to warn, and
// when to call it a breach. The service schedules updates to meet the bound
// where it controls the timing, and alerts when it cannot, because input
// stopped arriving, a source failed, or the process was down. It never
// reports a table as fresh when it is not.
//
// # Measures
//
// "Freshness" means several different things, so a declaration says which
// one it means:
//
//   - BacklogAge (the default): now minus the landing time of the oldest
//     input that is available but not yet committed, and 0 when nothing is
//     waiting. A quiet source does not age.
//   - Processing: now minus the time of the table's last successful commit.
//     A table that commits only when input arrives looks stale on a quiet
//     night, so this is a liveness signal, not the default.
//   - EventTime: now minus the newest event timestamp in the table. It
//     needs event-time windows and watermarks, which the engine does not
//     have yet, so a declaration that asks for it is rejected.
//
// # Modes
//
// A declaration may also choose how the engine keeps the table current
// with its upstream sources, without the user setting up triggers:
//
//   - ModeEager reprocesses the table on every upstream change. It keeps
//     the table as current as it can be, and costs one update per change.
//   - ModeDeferred collects upstream changes and processes them in one
//     pass on its own interval. The result is the same as eager mode's for
//     the same input, because every update is incremental and exactly
//     once; only the timing differs.
//
// A table that declares no mode keeps the trigger its pipeline was given.
//
// # Where a declaration is written
//
// In stream.yaml, under a pipeline's (or the defaults') freshness key; in
// SQL, as TBLPROPERTIES ('freshness.error_after' = '5m', ...); and in Go,
// as the stream.Freshness table option. The property names are the Prop
// constants below, and Declaration.Properties writes them.
//
// The package has no dependencies outside the standard library, and knows
// nothing about pipelines, storage or HTTP: it holds the declaration, the
// rules that validate it, and the state machine that reports level changes.
package freshness

import (
	"errors"
	"fmt"
	"strings"
	"time"
)

// Measure is the lag a declaration bounds.
type Measure string

// The measures. BacklogAge is the default.
const (
	// BacklogAge is now minus the landing time of the oldest input that is
	// available and not yet committed; 0 when nothing waits.
	BacklogAge Measure = "backlog_age"
	// Processing is now minus the time of the table's last commit.
	Processing Measure = "processing"
	// EventTime is now minus the newest event timestamp in the table. It
	// waits for event-time windows and watermarks, and is rejected today.
	EventTime Measure = "event_time"
)

// Measures lists the measures a declaration may name, in the order help
// text and error messages should show them.
var Measures = []Measure{BacklogAge, Processing, EventTime}

// Mode is how the engine keeps a table current with its upstream sources.
type Mode string

// The modes. ModeNone leaves the pipeline's own trigger alone.
const (
	ModeNone     Mode = ""
	ModeEager    Mode = "eager"
	ModeDeferred Mode = "deferred"
)

// Modes lists the modes a declaration may name.
var Modes = []Mode{ModeEager, ModeDeferred}

// Level is how a table stands against its declared bound.
type Level string

// The levels, from best to worst.
const (
	Fresh  Level = "ok"
	Warn   Level = "warn"
	Breach Level = "breach"
)

// worse reports whether the level is further from Fresh than other.
func (level Level) worse(other Level) bool { return level.rank() > other.rank() }

// rank orders the levels, from best to worst.
func (level Level) rank() int {
	switch level {
	case Breach:
		return 2
	case Warn:
		return 1
	default:
		return 0
	}
}

// Event is the event-log type a level change is recorded under:
// freshness_warn, freshness_breach or freshness_recovered.
func (level Level) Event() string {
	switch level {
	case Warn:
		return "freshness_warn"
	case Breach:
		return "freshness_breach"
	}
	return "freshness_recovered"
}

// Severity is the event level of a level change: warn, error or info.
func (level Level) Severity() string {
	switch level {
	case Warn:
		return "warn"
	case Breach:
		return "error"
	}
	return "info"
}

// Unachievable actions: what validation does with a bound the trigger
// cannot meet, and with a bound smaller than its upstream's.
const (
	// FailUnachievable rejects the declaration. It is the default.
	FailUnachievable = "error"
	// WarnUnachievable keeps the declaration and reports a warning.
	WarnUnachievable = "warn"
)

// Declaration is a table's freshness service level. The zero value
// declares nothing, and a table that declares nothing is never checked.
//
// A data contract refers to this type as its optional service-level layer.
type Declaration struct {
	// Measure is the lag that WarnAfter and ErrorAfter bound. Empty means
	// BacklogAge.
	Measure Measure
	// WarnAfter is the lag at which the table is a warning. 0 means no
	// warning level: the table goes straight from Fresh to a breach.
	WarnAfter time.Duration
	// ErrorAfter is the lag at which the table is in breach. It is
	// required: a declaration with no ErrorAfter declares nothing.
	ErrorAfter time.Duration
	// EventColumn is the event-time column of the EventTime measure.
	EventColumn string
	// Mode is how the engine triggers the table's updates: ModeEager,
	// ModeDeferred, or ModeNone to keep the pipeline's own trigger.
	Mode Mode
	// Every is how often ModeDeferred processes the changes it collected.
	// It is required with ModeDeferred and used by no other mode.
	Every time.Duration
	// Unachievable is what validation does with a bound that the trigger
	// or an upstream bound cannot meet: FailUnachievable (the default) or
	// WarnUnachievable.
	Unachievable string
}

// Declared reports whether the declaration asks for anything. A zero
// Declaration does not, and costs nothing at run time.
func (declaration Declaration) Declared() bool {
	return declaration.ErrorAfter > 0 || declaration.Mode != ModeNone
}

// Bounded reports whether the declaration sets a lag bound to check. A
// declaration that only picks a mode does not.
func (declaration Declaration) Bounded() bool { return declaration.ErrorAfter > 0 }

// Of returns the measure the declaration uses, filling in the default.
func (declaration Declaration) Of() Measure {
	if declaration.Measure == "" {
		return BacklogAge
	}
	return declaration.Measure
}

// Level returns the level of a lag against the declared bounds.
func (declaration Declaration) Level(age time.Duration) Level {
	switch {
	case declaration.ErrorAfter > 0 && age > declaration.ErrorAfter:
		return Breach
	case declaration.WarnAfter > 0 && age > declaration.WarnAfter:
		return Warn
	}
	return Fresh
}

// String describes the declaration the way an error message should.
func (declaration Declaration) String() string {
	var parts []string
	if declaration.Bounded() {
		parts = append(parts, string(declaration.Of()))
		if declaration.WarnAfter > 0 {
			parts = append(parts, "warn after "+declaration.WarnAfter.String())
		}
		parts = append(parts, "error after "+declaration.ErrorAfter.String())
	}
	if declaration.Mode == ModeDeferred {
		parts = append(parts, "deferred every "+declaration.Every.String())
	} else if declaration.Mode == ModeEager {
		parts = append(parts, "eager")
	}
	if len(parts) == 0 {
		return "no freshness"
	}
	return strings.Join(parts, ", ")
}

// Validate checks the declaration on its own: the durations are positive,
// the warning comes before the breach, and the measure and mode are known.
// It does not look at the trigger; Achievable does that.
func (declaration Declaration) Validate() error {
	var errs []error
	switch declaration.Measure {
	case "", BacklogAge, Processing:
	case EventTime:
		errs = append(errs, errors.New("freshness measure event_time needs event-time windows and watermarks, which this engine does not have yet; use backlog_age or processing"))
	default:
		errs = append(errs, fmt.Errorf("unknown freshness measure %q: use %s", declaration.Measure, names(Measures)))
	}
	if declaration.WarnAfter < 0 {
		errs = append(errs, fmt.Errorf("freshness warn_after %s must be more than 0", declaration.WarnAfter))
	}
	if declaration.ErrorAfter < 0 {
		errs = append(errs, fmt.Errorf("freshness error_after %s must be more than 0", declaration.ErrorAfter))
	}
	if declaration.WarnAfter > 0 && declaration.ErrorAfter > 0 && declaration.WarnAfter > declaration.ErrorAfter {
		errs = append(errs, fmt.Errorf("freshness warn_after %s is after error_after %s: warn first, then breach",
			declaration.WarnAfter, declaration.ErrorAfter))
	}
	if declaration.WarnAfter > 0 && declaration.ErrorAfter == 0 {
		errs = append(errs, errors.New("freshness warn_after needs an error_after as well: a bound is the breach level"))
	}
	if declaration.EventColumn != "" && declaration.Measure != EventTime {
		errs = append(errs, fmt.Errorf("freshness event_column %q is only used by the event_time measure", declaration.EventColumn))
	}
	switch declaration.Mode {
	case ModeNone, ModeEager:
		if declaration.Every != 0 {
			errs = append(errs, errors.New("freshness every is only used by the deferred mode"))
		}
	case ModeDeferred:
		if declaration.Every <= 0 {
			errs = append(errs, errors.New("freshness mode deferred needs every: how often the collected upstream changes run, such as 24h"))
		}
	default:
		errs = append(errs, fmt.Errorf("unknown freshness mode %q: use %s", declaration.Mode, names(Modes)))
	}
	switch declaration.Unachievable {
	case "", FailUnachievable, WarnUnachievable:
	default:
		errs = append(errs, fmt.Errorf("unknown freshness unachievable %q: use error or warn", declaration.Unachievable))
	}
	return errors.Join(errs...)
}

// Fails reports whether an unachievable bound is an error rather than a
// warning.
func (declaration Declaration) Fails() bool { return declaration.Unachievable != WarnUnachievable }

// Achievable reports whether the bound can be met when the worst wait
// between the moment input lands and the moment the pipeline looks for it
// is delay. ok is false when the pipeline would be in breach on its
// schedule alone; warning is set when it would sit at the warning level.
//
// delay comes from the trigger: the interval of every, the check and
// settle windows of on_arrival, the largest gap of a cron, and "never" for
// manual and once. Processing time is not counted, because it is not known
// before the pipeline has run; the bound therefore has to leave room for it.
func (declaration Declaration) Achievable(delay time.Duration, forever bool) (achievable, warning bool) {
	if !declaration.Bounded() {
		return true, false
	}
	if forever {
		return false, false
	}
	if delay >= declaration.ErrorAfter {
		return false, false
	}
	return true, declaration.WarnAfter > 0 && delay >= declaration.WarnAfter
}

func names[T ~string](values []T) string {
	out := make([]string, len(values))
	for i, value := range values {
		out[i] = string(value)
	}
	return strings.Join(out, ", ")
}
