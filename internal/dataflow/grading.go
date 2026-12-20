package dataflow

import (
	"fmt"
	"strconv"
	"strings"
)

// Graded thresholds.
//
// A gate measures how many units of the table break its rule: rows out of
// a range, keys held more than once, rows far from the middle. A level
// says how bad that is. There are three levels, warn, error and critical,
// and each is reached at a threshold: a count of failing units, or a
// fraction of all the units the rule measured. Each level has an action,
// what the engine does when the level is reached: log it, refuse the
// update, quarantine the rows that break the rule, or pause the pipeline.
//
// The highest level reached decides. A gate whose rule holds reaches none,
// whatever its thresholds say.

// Severity is a level of a gate: warn, error or critical. The zero value
// is no level at all.
type Severity int

// The severities, from the least to the most.
const (
	SeverityWarn Severity = iota + 1
	SeverityError
	SeverityCritical
)

// String returns "warn", "error" or "critical", and "" for no level.
func (severity Severity) String() string {
	switch severity {
	case SeverityWarn:
		return "warn"
	case SeverityError:
		return "error"
	case SeverityCritical:
		return "critical"
	}
	return ""
}

// ParseSeverity reads "warn", "error" or "critical", in any case.
func ParseSeverity(text string) (Severity, bool) {
	switch strings.ToLower(text) {
	case "warn", "warning":
		return SeverityWarn, true
	case "error":
		return SeverityError, true
	case "critical":
		return SeverityCritical, true
	}
	return 0, false
}

// GateAction is what the engine does when a gate reaches a level.
type GateAction int

// The actions.
const (
	// ActionLog records the level and does nothing else.
	ActionLog GateAction = iota + 1
	// ActionFailUpdate refuses the epoch: nothing of it is committed.
	ActionFailUpdate
	// ActionQuarantine keeps the epoch's rows that break the rule out of
	// the table and writes them to its quarantine table.
	ActionQuarantine
	// ActionPausePipeline commits the epoch and then pauses the pipeline:
	// no further epoch runs until someone resumes it.
	ActionPausePipeline
)

// String returns "log", "fail_update", "quarantine" or "pause_pipeline".
func (action GateAction) String() string {
	switch action {
	case ActionLog:
		return "log"
	case ActionFailUpdate:
		return "fail_update"
	case ActionQuarantine:
		return "quarantine"
	case ActionPausePipeline:
		return "pause_pipeline"
	}
	return ""
}

// sql returns the action as a THEN clause writes it.
func (action GateAction) sql() string {
	switch action {
	case ActionFailUpdate:
		return "FAIL UPDATE"
	case ActionQuarantine:
		return "QUARANTINE"
	case ActionPausePipeline:
		return "PAUSE PIPELINE"
	}
	return "LOG"
}

// Level is one graded threshold of a gate.
type Level struct {
	Severity Severity
	// Count is the threshold as a number of failing units, when Fraction
	// is 0: the level is reached when at least Count units fail.
	Count int64
	// Fraction is the threshold as a share of the units the rule
	// measured, above 0 and below 1: the level is reached when at least
	// that share fails, and at least one unit does.
	Fraction float64
	// Action is what the engine does when this is the highest level
	// reached.
	Action GateAction
}

// Threshold returns the threshold as SQL writes it: "1" or "0.05".
func (level Level) Threshold() string {
	if level.Fraction > 0 {
		return strconv.FormatFloat(level.Fraction, 'f', -1, 64)
	}
	return strconv.FormatInt(level.Count, 10)
}

// reached reports whether failing of units reach the level.
func (level Level) reached(failing, units int64) bool {
	if failing <= 0 {
		return false
	}
	if level.Fraction > 0 {
		return units > 0 && float64(failing) >= level.Fraction*float64(units)
	}
	return failing >= level.Count
}

// String returns the level as SQL writes it, such as
// "ERROR AT 0.01 THEN QUARANTINE".
func (level Level) String() string {
	return fmt.Sprintf("%s AT %s THEN %s", strings.ToUpper(level.Severity.String()), level.Threshold(), level.Action.sql())
}

// Grading is how a gate's result is judged and what is done about it.
type Grading struct {
	// Levels are the gate's levels, at most one per severity, in the order
	// warn, error, critical.
	Levels []Level
	// NonBlocking says that the gate never stops an epoch: it may only log
	// and pause, and a gate that reads other tables is measured after the
	// epoch has committed.
	NonBlocking bool
	// Retries is how many more times a measurement that fails to read is
	// tried before the gate is reported as not measured. Only a gate that
	// reads a stored table can fail that way.
	Retries int
}

// WarnOnly is the grading of a gate with no levels declared: any failure
// is a warning, and is logged.
func WarnOnly() Grading {
	return Grading{Levels: []Level{{Severity: SeverityWarn, Count: 1, Action: ActionLog}}}
}

// FailOnly is the grading of a gate declared ON VIOLATION FAIL UPDATE: any
// failure is an error, and refuses the epoch.
func FailOnly() Grading {
	return Grading{Levels: []Level{{Severity: SeverityError, Count: 1, Action: ActionFailUpdate}}}
}

// Grade returns the highest level that failing of units reach, and false
// when they reach none.
func (grading Grading) Grade(failing, units int64) (Level, bool) {
	var found Level
	reached := false
	for _, level := range grading.Levels {
		if level.reached(failing, units) && (!reached || level.Severity > found.Severity) {
			found, reached = level, true
		}
	}
	return found, reached
}

// Has reports whether any level takes action.
func (grading Grading) Has(action GateAction) bool {
	for _, level := range grading.Levels {
		if level.Action == action {
			return true
		}
	}
	return false
}

// String returns the grading as SQL writes it after the rule: the levels,
// then NON BLOCKING and RETRIES when they are set.
func (grading Grading) String() string {
	parts := make([]string, 0, len(grading.Levels)+2)
	for _, level := range grading.Levels {
		parts = append(parts, level.String())
	}
	if grading.NonBlocking {
		parts = append(parts, "NON BLOCKING")
	}
	if grading.Retries > 0 {
		parts = append(parts, fmt.Sprintf("RETRIES %d", grading.Retries))
	}
	return strings.Join(parts, " ")
}
