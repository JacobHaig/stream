// Package budget declares what one pipeline may spend and says what to do
// when it spends more.
//
// A budget is part of a pipeline's definition, like a schema or an
// expectation. It names a limit per resource (CPU seconds, bytes, rows, S3
// requests), the window the limit is measured over, and the action the
// engine takes when the limit is passed: warn, throttle, pause or fail.
//
// Limits are in resource units, never in money. The engine can measure a
// resource unit; a price depends on a provider, a region and a plan, and
// changes without the engine hearing about it.
//
// # Where the numbers come from
//
// Rows, storage and S3 use are exact: the engine already records them per
// pipeline. CPU and memory are estimates, because one Go process runs
// every pipeline and its heap, garbage collector and scheduler are shared.
// Dimension.Estimated says which is which, and every metric, event and
// dashboard reading repeats it.
//
// # When a limit acts
//
// Only between epochs. A running epoch is never cut short, so usage can
// pass a limit by at most one epoch's worth. The default warn threshold is
// below the limit (DefaultWarnRatio) so that the warning arrives before
// the overshoot does.
package budget

import (
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"
)

// Dimension is a resource a budget can limit.
type Dimension string

// The dimensions.
const (
	// CPU is CPU seconds the process used while the pipeline's epochs ran.
	// An estimate: the windows of pipelines running at once overlap.
	CPU Dimension = "cpu"
	// Memory is the live heap at the end of an epoch, in bytes, taken as a
	// peak over the window. An estimate, for the same reason as CPU.
	Memory Dimension = "memory"
	// Storage is what the pipeline has stored: its tables' data files
	// (live and retained), their logs, and its checkpoints and operator
	// state. Exact, and a level rather than a rate.
	Storage Dimension = "storage"
	// EpochDuration is how long one epoch took, in seconds.
	EpochDuration Dimension = "epoch_duration"
	// RowsPerEpoch is the changes an epoch read from the pipeline's
	// sources. A row counts once, however many tables it reaches.
	RowsPerEpoch Dimension = "rows_per_epoch"
	// S3Requests is the S3 requests the pipeline caused.
	S3Requests Dimension = "s3_requests"
	// EgressBytes is the bytes the pipeline read back out of object
	// storage.
	EgressBytes Dimension = "egress_bytes"
)

// Dimensions are every dimension a budget may name, in a fixed order.
var Dimensions = []Dimension{CPU, Memory, Storage, EpochDuration, RowsPerEpoch, S3Requests, EgressBytes}

// Known reports whether the dimension is one of Dimensions.
func (dimension Dimension) Known() bool { return slices.Contains(Dimensions, dimension) }

// Estimated reports whether the engine can only estimate this dimension
// per pipeline. CPU and memory are shared by the whole process, so they
// are estimates; everything else is counted per pipeline and is exact.
func (dimension Dimension) Estimated() bool { return dimension == CPU || dimension == Memory }

// Measure says how the readings of the epochs in a window become one
// number.
type Measure string

// The measures.
const (
	// Total adds the epochs' readings up.
	Total Measure = "total"
	// Peak takes the largest reading of the window.
	Peak Measure = "peak"
	// Level takes the latest reading: what is there now, not what was used.
	Level Measure = "level"
)

// Measure returns how the dimension's window total is built.
func (dimension Dimension) Measure() Measure {
	switch dimension {
	case Memory, EpochDuration, RowsPerEpoch:
		return Peak
	case Storage:
		return Level
	}
	return Total
}

// Unit is how a limit of this dimension is written and read.
type Unit string

// The units.
const (
	// Seconds is a duration, written like 30s, 10m, 2h or 1d.
	Seconds Unit = "seconds"
	// Bytes is a size, written like 512MiB, 2GiB or a plain byte count.
	Bytes Unit = "bytes"
	// Count is a plain number, written like 1000000 or 1_000_000.
	Count Unit = "count"
)

// Unit returns how the dimension's limit is written.
func (dimension Dimension) Unit() Unit {
	switch dimension {
	case CPU, EpochDuration:
		return Seconds
	case Memory, Storage, EgressBytes:
		return Bytes
	}
	return Count
}

// DefaultWindow is the window a limit of this dimension uses when it names
// none. A dimension measured as a peak or a level is about one epoch, so
// its default window is the epoch; a dimension that adds up is about a
// bill, so its default window is the day.
func (dimension Dimension) DefaultWindow() Window {
	if dimension.Measure() == Total {
		return Day
	}
	return Epoch
}

// Window is the period a limit is measured over.
type Window string

// The windows. Hour, Day and Month are UTC.
const (
	// Epoch is one committed epoch on its own.
	Epoch Window = "epoch"
	Hour  Window = "hour"
	Day   Window = "day"
	Month Window = "month"
)

// Windows are every window a limit may name, shortest first.
var Windows = []Window{Epoch, Hour, Day, Month}

// Known reports whether the window is one of Windows.
func (window Window) Known() bool { return slices.Contains(Windows, window) }

// Start returns the moment the window holding it began, in UTC. The epoch
// window has no start of its own: every epoch is its own window, so Start
// returns moment.
func (window Window) Start(moment time.Time) time.Time {
	moment = moment.UTC()
	switch window {
	case Hour:
		return time.Date(moment.Year(), moment.Month(), moment.Day(), moment.Hour(), 0, 0, 0, time.UTC)
	case Day:
		return time.Date(moment.Year(), moment.Month(), moment.Day(), 0, 0, 0, 0, time.UTC)
	case Month:
		return time.Date(moment.Year(), moment.Month(), 1, 0, 0, 0, 0, time.UTC)
	}
	return moment
}

// End returns the moment the window holding it ends, in UTC: the start of
// the next window. For the epoch window it is that moment itself, because the next
// epoch starts a new one.
func (window Window) End(moment time.Time) time.Time {
	start := window.Start(moment)
	switch window {
	case Hour:
		return start.Add(time.Hour)
	case Day:
		return start.AddDate(0, 0, 1)
	case Month:
		return start.AddDate(0, 1, 0)
	}
	return moment
}

// Action is what the engine does when a limit is passed.
type Action string

// The actions, in increasing severity.
const (
	// Warn records the breach and keeps running.
	Warn Action = "warn"
	// Throttle makes the pipeline run less often and read less per epoch.
	// It changes timing and batch size only, never the committed output.
	Throttle Action = "throttle"
	// Pause stops new epochs after the current one commits. The
	// checkpoints stay, so a resume continues where the pause stopped.
	Pause Action = "pause"
	// Fail stops the pipeline with the budget_exceeded error kind.
	Fail Action = "fail"
)

// Actions are every action a limit may name, in increasing severity.
var Actions = []Action{Warn, Throttle, Pause, Fail}

// Known reports whether the action is one of Actions.
func (action Action) Known() bool { return slices.Contains(Actions, action) }

// Severity orders the actions; a larger number is more severe.
func (action Action) Severity() int { return slices.Index(Actions, action) }

// DefaultAction is the action of a limit that names none. It is the
// gentlest one: a budget that was declared to be watched must not stop a
// pipeline because its author did not say what should happen.
const DefaultAction = Warn

// DefaultWarnRatio is the share of a limit at which a limit with no
// warn_at of its own starts warning. Usage can overshoot by one epoch, so
// the warning has to arrive before the limit does.
const DefaultWarnRatio = 0.8

// Limit is one declared ceiling.
type Limit struct {
	// Dimension is the resource limited.
	Dimension Dimension `json:"dimension"`
	// Window is the period Value is measured over.
	Window Window `json:"window"`
	// Value is the ceiling, in the dimension's unit (seconds, bytes or a
	// plain count).
	Value float64 `json:"value"`
	// Action is what happens when Value is passed.
	Action Action `json:"action"`
	// WarnRatio is the share of Value at which a warning is recorded,
	// between 0 (exclusive) and 1 (inclusive).
	WarnRatio float64 `json:"warn_ratio"`
	// AutoResume lets a pipeline paused by this limit start again by
	// itself when the window resets. Without it a person resumes it.
	AutoResume bool `json:"auto_resume,omitempty"`
}

// Declare returns a limit with the defaults filled in: the dimension's
// own window and DefaultWarnRatio. Options change them.
func Declare(dimension Dimension, value float64, action Action, opts ...Option) Limit {
	limit := Limit{Dimension: dimension, Window: dimension.DefaultWindow(), Value: value,
		Action: action, WarnRatio: DefaultWarnRatio}
	for _, option := range opts {
		option(&limit)
	}
	return limit
}

// CPULimit limits the CPU time the pipeline's epochs use. It is an
// estimate: the figure is process-wide, so epochs of pipelines running at
// once count each other's work.
func CPULimit(spent time.Duration, action Action, opts ...Option) Limit {
	return Declare(CPU, spent.Seconds(), action, opts...)
}

// MemoryLimit limits the live heap at the end of an epoch, as a peak over
// the window. It is an estimate, for the same reason as CPULimit.
func MemoryLimit(bytes int64, action Action, opts ...Option) Limit {
	return Declare(Memory, float64(bytes), action, opts...)
}

// StorageLimit limits what the pipeline has stored: its tables' data
// files (live and retained), their logs, and its checkpoints and operator
// state. It is exact, and it is a level rather than a rate.
func StorageLimit(bytes int64, action Action, opts ...Option) Limit {
	return Declare(Storage, float64(bytes), action, opts...)
}

// EpochDurationLimit limits how long one epoch may take.
func EpochDurationLimit(took time.Duration, action Action, opts ...Option) Limit {
	return Declare(EpochDuration, took.Seconds(), action, opts...)
}

// RowsPerEpochLimit limits the changes one epoch may read from the
// pipeline's sources.
func RowsPerEpochLimit(rows int64, action Action, opts ...Option) Limit {
	return Declare(RowsPerEpoch, float64(rows), action, opts...)
}

// S3RequestsLimit limits the requests the pipeline makes to object
// storage, retries counted.
func S3RequestsLimit(requests int64, action Action, opts ...Option) Limit {
	return Declare(S3Requests, float64(requests), action, opts...)
}

// EgressBytesLimit limits the bytes the pipeline reads back out of object
// storage.
func EgressBytesLimit(bytes int64, action Action, opts ...Option) Limit {
	return Declare(EgressBytes, float64(bytes), action, opts...)
}

// Of builds a budget from limits, the last one on a dimension winning.
func Of(limits ...Limit) Budget {
	var out Budget
	for _, limit := range limits {
		out.Set(limit)
	}
	return out
}

// Option changes one declared limit.
type Option func(*Limit)

// In sets the window the limit is measured over.
func In(window Window) Option { return func(limit *Limit) { limit.Window = window } }

// WarnAt sets the share of the limit at which a warning is recorded.
func WarnAt(ratio float64) Option { return func(limit *Limit) { limit.WarnRatio = ratio } }

// AutoResume lets a pipeline this limit paused start again by itself when
// the window resets.
func AutoResume() Option { return func(limit *Limit) { limit.AutoResume = true } }

// WarnValue is the usage at which the limit starts warning.
func (limit Limit) WarnValue() float64 { return limit.Value * limit.WarnRatio }

// String describes the limit in one line: the dimension, the number in
// its own unit, the window it is measured over, what happens when it is
// passed, and where the warning starts.
func (limit Limit) String() string {
	line := fmt.Sprintf("%s %s per %s, %s when passed",
		limit.Dimension, Format(limit.Dimension.Unit(), limit.Value), limit.Window, limit.Action)
	if limit.WarnRatio > 0 && limit.WarnRatio < 1 {
		line += fmt.Sprintf(", warn at %s", FormatRatio(limit.WarnRatio))
	}
	if limit.AutoResume {
		line += ", resuming at the window reset"
	}
	return line
}

// Validate reports what is wrong with the limit, naming the field.
func (limit Limit) Validate() error {
	var problems []error
	field := "budget." + string(limit.Dimension)
	if !limit.Dimension.Known() {
		return fmt.Errorf("budget: unknown dimension %q: it must be one of %s",
			limit.Dimension, join(Dimensions))
	}
	switch {
	case math.IsNaN(limit.Value), math.IsInf(limit.Value, 0):
		problems = append(problems, fmt.Errorf("%s.limit must be a number", field))
	case limit.Value <= 0:
		problems = append(problems, fmt.Errorf("%s.limit must be more than 0, not %s",
			field, Format(limit.Dimension.Unit(), limit.Value)))
	}
	if !limit.Window.Known() {
		problems = append(problems, fmt.Errorf("%s.window must be one of %s, not %q",
			field, join(Windows), limit.Window))
	}
	if !limit.Action.Known() {
		problems = append(problems, fmt.Errorf("%s.action must be one of %s, not %q",
			field, join(Actions), limit.Action))
	}
	if limit.WarnRatio <= 0 || limit.WarnRatio > 1 {
		problems = append(problems, fmt.Errorf("%s.warn_at must be more than 0%% and at most 100%%, not %s",
			field, FormatRatio(limit.WarnRatio)))
	}
	if limit.AutoResume && limit.Window == Epoch {
		problems = append(problems, fmt.Errorf("%s.auto_resume needs a window that resets (hour, day or month); the epoch window resets every epoch", field))
	}
	if limit.AutoResume && limit.Action != Pause {
		problems = append(problems, fmt.Errorf("%s.auto_resume only applies to the pause action, not to %s", field, limit.Action))
	}
	return errors.Join(problems...)
}

// join writes a list of named constants for an error message.
func join[T ~string](values []T) string {
	out := make([]string, len(values))
	for i, value := range values {
		out[i] = string(value)
	}
	return strings.Join(out, ", ")
}

// Budget is what one pipeline may spend: at most one limit per dimension.
// The zero Budget declares nothing, and a pipeline with it behaves exactly
// as a pipeline that never heard of budgets.
type Budget struct {
	// Limits are the declared limits, sorted by dimension.
	Limits []Limit `json:"limits,omitempty"`
}

// IsZero reports whether the budget declares nothing.
func (budget Budget) IsZero() bool { return len(budget.Limits) == 0 }

// Of returns the limit on a dimension.
func (budget Budget) Of(dimension Dimension) (Limit, bool) {
	for _, limit := range budget.Limits {
		if limit.Dimension == dimension {
			return limit, true
		}
	}
	return Limit{}, false
}

// Clone returns a copy that shares nothing with the original.
func (budget Budget) Clone() Budget {
	return Budget{Limits: slices.Clone(budget.Limits)}
}

// Equal reports whether two budgets declare the same limits.
func (budget Budget) Equal(other Budget) bool { return slices.Equal(budget.Limits, other.Limits) }

// Set adds a limit, or replaces the one on the same dimension, and keeps
// the limits sorted by dimension so that two equal budgets are equal
// whatever order they were built in.
func (budget *Budget) Set(limit Limit) {
	for i, existing := range budget.Limits {
		if existing.Dimension == limit.Dimension {
			budget.Limits[i] = limit
			return
		}
	}
	budget.Limits = append(budget.Limits, limit)
	slices.SortFunc(budget.Limits, func(left, right Limit) int {
		return slices.Index(Dimensions, left.Dimension) - slices.Index(Dimensions, right.Dimension)
	})
}

// Validate reports every problem with the budget, each naming its field.
func (budget Budget) Validate() error {
	var problems []error
	seen := map[Dimension]bool{}
	for _, limit := range budget.Limits {
		if seen[limit.Dimension] {
			problems = append(problems, fmt.Errorf("budget.%s is declared twice", limit.Dimension))
		}
		seen[limit.Dimension] = true
		problems = append(problems, limit.Validate())
	}
	return errors.Join(problems...)
}

// Inherit returns the budget a pipeline runs with: the project defaults,
// with the pipeline's own limits over them, dimension by dimension. A
// pipeline that declares nothing inherits the defaults whole.
func Inherit(defaults, own Budget) Budget {
	out := defaults.Clone()
	for _, limit := range own.Limits {
		out.Set(limit)
	}
	return out
}

// Usage is what one epoch used, by dimension. A dimension the engine did
// not measure, because nothing limits it, is absent rather than zero: zero
// is a reading, and absence is the lack of one.
type Usage map[Dimension]float64

// Clone returns a copy that shares nothing with the original.
func (usage Usage) Clone() Usage {
	if usage == nil {
		return nil
	}
	out := make(Usage, len(usage))
	for dimension, value := range usage {
		out[dimension] = value
	}
	return out
}

// Record is one committed epoch's usage, as the event log stores it. The
// window totals of a budget are the records of the window folded together,
// so they are rebuilt from the log after a restart rather than kept in
// memory.
type Record struct {
	// Epoch is the committed epoch the reading belongs to.
	Epoch uint64 `json:"epoch,omitempty"`
	// Moment is when the epoch committed, in UTC. The window a reading falls
	// in is decided from it.
	Moment time.Time `json:"at"`
	// Usage is what the epoch used.
	Usage Usage `json:"usage,omitempty"`
}

// ParseValue reads a limit written for a dimension: a duration for CPU and
// epoch_duration, a size for memory, storage and egress_bytes, and a plain
// number for the rest. It names the unit it did not understand.
func ParseValue(dimension Dimension, text string) (float64, error) {
	if !dimension.Known() {
		return 0, fmt.Errorf("unknown budget dimension %q: it must be one of %s", dimension, join(Dimensions))
	}
	return Parse(dimension.Unit(), text)
}

// Parse reads a value in a unit.
func Parse(unit Unit, text string) (float64, error) {
	trimmed := strings.TrimSpace(text)
	if trimmed == "" {
		return 0, errors.New("the limit is empty")
	}
	switch unit {
	case Seconds:
		seconds, err := parseDuration(trimmed)
		if err != nil {
			return 0, err
		}
		return seconds, nil
	case Bytes:
		return parseBytes(trimmed)
	}
	return parseCount(trimmed)
}

// ParseRatio reads a warn threshold: a percentage such as 80% or a share
// such as 0.8.
func ParseRatio(text string) (float64, error) {
	trimmed := strings.TrimSpace(text)
	if percent, found := strings.CutSuffix(trimmed, "%"); found {
		value, err := strconv.ParseFloat(strings.TrimSpace(percent), 64)
		if err != nil {
			return 0, fmt.Errorf("invalid percentage %q: write it like 80%%", text)
		}
		return value / 100, nil
	}
	value, err := strconv.ParseFloat(trimmed, 64)
	if err != nil {
		return 0, fmt.Errorf("invalid share %q: write it like 80%% or 0.8", text)
	}
	return value, nil
}

// durationUnits are the suffixes a duration limit may use. They are the
// ones stream.yaml already uses for every other duration.
var durationUnits = []struct {
	name    string
	seconds float64
}{
	{"ns", 1e-9}, {"us", 1e-6}, {"µs", 1e-6}, {"ms", 1e-3},
	{"s", 1}, {"m", 60}, {"h", 3600}, {"d", 86400}, {"w", 7 * 86400},
}

// parseDuration reads a duration such as 30s, 10m, 2h, 1d or 1h30m as
// seconds.
func parseDuration(text string) (float64, error) {
	if strings.ContainsAny(text, " \t") {
		return 0, fmt.Errorf("invalid duration %q: remove the spaces (write durations like 30s, 2h or 1h30m)", text)
	}
	var total float64
	rest := text
	for rest != "" {
		digits := 0
		for digits < len(rest) && (rest[digits] >= '0' && rest[digits] <= '9' || rest[digits] == '.') {
			digits++
		}
		if digits == 0 {
			return 0, fmt.Errorf("invalid duration %q: expected a number at %q", text, rest)
		}
		number, err := strconv.ParseFloat(rest[:digits], 64)
		if err != nil {
			return 0, fmt.Errorf("invalid duration %q: bad number %q", text, rest[:digits])
		}
		rest = rest[digits:]
		letters := 0
		for letters < len(rest) && !(rest[letters] >= '0' && rest[letters] <= '9' || rest[letters] == '.') {
			letters++
		}
		name := rest[:letters]
		rest = rest[letters:]
		index := slices.IndexFunc(durationUnits, func(unit struct {
			name    string
			seconds float64
		}) bool {
			return unit.name == name
		})
		if index < 0 {
			if name == "" {
				return 0, fmt.Errorf("invalid duration %q: the number has no unit (write seconds as %ss)",
					text, strconv.FormatFloat(number, 'f', -1, 64))
			}
			return 0, fmt.Errorf("invalid duration %q: unknown unit %q (use ns, us, ms, s, m, h, d or w)", text, name)
		}
		total += number * durationUnits[index].seconds
	}
	return total, nil
}

// byteUnits are the suffixes a size limit may use, longest first so that
// MiB is matched before B.
var byteUnits = []struct {
	name  string
	scale float64
}{
	{"kib", 1 << 10}, {"mib", 1 << 20}, {"gib", 1 << 30}, {"tib", 1 << 40}, {"pib", 1 << 50},
	{"kb", 1e3}, {"mb", 1e6}, {"gb", 1e9}, {"tb", 1e12}, {"pb", 1e15},
	{"b", 1},
}

// parseBytes reads a size such as 512MiB, 2GiB, 100MB or a plain byte
// count.
func parseBytes(text string) (float64, error) {
	clean := strings.ReplaceAll(text, "_", "")
	digits := 0
	for digits < len(clean) && (clean[digits] >= '0' && clean[digits] <= '9' || clean[digits] == '.') {
		digits++
	}
	if digits == 0 {
		return 0, fmt.Errorf("invalid size %q: expected a number (write sizes like 512MiB or 2GiB)", text)
	}
	number, err := strconv.ParseFloat(clean[:digits], 64)
	if err != nil {
		return 0, fmt.Errorf("invalid size %q: bad number %q", text, clean[:digits])
	}
	name := strings.ToLower(strings.TrimSpace(clean[digits:]))
	if name == "" {
		return number, nil
	}
	for _, unit := range byteUnits {
		if name == unit.name {
			return number * unit.scale, nil
		}
	}
	return 0, fmt.Errorf("invalid size %q: unknown unit %q (use B, KiB, MiB, GiB, TiB, KB, MB, GB or TB)", text, clean[digits:])
}

// parseCount reads a plain number, with _ allowed between digits.
func parseCount(text string) (float64, error) {
	clean := strings.ReplaceAll(text, "_", "")
	number, err := strconv.ParseFloat(clean, 64)
	if err != nil {
		return 0, fmt.Errorf("invalid number %q: write a count like 1000000 or 1_000_000", text)
	}
	return number, nil
}

// Format writes a value in a unit the way the config file would.
func Format(unit Unit, value float64) string {
	switch unit {
	case Seconds:
		return formatSeconds(value)
	case Bytes:
		return FormatBytes(value)
	}
	return formatNumber(value)
}

// FormatRatio writes a share as a percentage.
func FormatRatio(ratio float64) string {
	return strconv.FormatFloat(ratio*100, 'f', -1, 64) + "%"
}

func formatSeconds(value float64) string {
	if value <= 0 {
		return formatNumber(value) + "s"
	}
	return time.Duration(value * float64(time.Second)).Round(time.Millisecond).String()
}

// FormatBytes writes a byte count in binary units.
func FormatBytes(value float64) string {
	negative := value < 0
	size := math.Abs(value)
	units := []string{"B", "KiB", "MiB", "GiB", "TiB", "PiB"}
	index := 0
	for size >= 1024 && index < len(units)-1 {
		size /= 1024
		index++
	}
	out := strconv.FormatFloat(size, 'f', -1, 64)
	if index > 0 {
		out = strconv.FormatFloat(math.Round(size*100)/100, 'f', -1, 64)
	}
	if negative {
		out = "-" + out
	}
	return out + units[index]
}

func formatNumber(value float64) string {
	if value == math.Trunc(value) && math.Abs(value) < 1e15 {
		return strconv.FormatInt(int64(value), 10)
	}
	return strconv.FormatFloat(value, 'f', -1, 64)
}
