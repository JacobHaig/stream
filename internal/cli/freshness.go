package cli

import (
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/uhstray-io/stream/freshness"
	"github.com/uhstray-io/stream/schedule"
	"github.com/uhstray-io/stream/server"
)

// freshnessReport is a table's freshness declaration, as validate prints
// it. A table that declares none has no report.
type freshnessReport struct {
	Measure    string `json:"measure"`
	WarnAfter  string `json:"warn_after,omitempty"`
	ErrorAfter string `json:"error_after,omitempty"`
	Mode       string `json:"mode,omitempty"`
	Every      string `json:"every,omitempty"`
	// Trigger is the trigger the table is checked against, after a
	// declared mode has taken the triggering over.
	Trigger string `json:"trigger"`
	// WorstWait is the longest the trigger can leave input unread.
	WorstWait string `json:"worst_wait"`
}

// declaredTable is one table with a freshness declaration, for the checks
// that span pipelines.
type declaredTable struct {
	pipeline    string
	table       string
	declaration freshness.Declaration
	// wait is the worst the trigger can leave input unread, and forever
	// is set when the trigger may never look again.
	wait    time.Duration
	forever bool
	inputs  []string
}

// checkFreshness validates every freshness declaration of a project
// against its trigger and against its upstream declarations, and fills in
// each table's freshness report. It returns the errors and the warnings,
// each already naming its pipeline and table.
//
// The two rules are the ones a bound stands or falls on:
//
//   - a bound shorter than the worst wait its trigger can leave input
//     unread cannot be met, however fast the pipeline runs;
//   - a downstream bound shorter than its upstream's cannot be met either,
//     because the downstream table cannot be fresher than what it reads.
//
// Either is an error by default, and a warning when the declaration says
// unachievable: warn.
func checkFreshness(loaded *project, rep *report) (errs, warnings []string) {
	declared := map[string]*declaredTable{} // table name -> declaration
	order := []*declaredTable{}
	for index, pipeline := range loaded.pipelines {
		if index >= len(rep.Pipelines) {
			break
		}
		wait, forever, triggerText, triggerErr := triggerWait(pipeline)
		if triggerErr != "" {
			errs = append(errs, fmt.Sprintf("pipeline %s: %s", pipeline.name, triggerErr))
			continue
		}
		for i := range rep.Pipelines[index].Tables {
			table := &rep.Pipelines[index].Tables[i]
			declaration, err := freshness.FromProperties(table.Properties)
			if err != nil {
				errs = append(errs, fmt.Sprintf("pipeline %s, table %s: %v", pipeline.name, table.Name, err))
				continue
			}
			declaration = freshness.Resolve(table.promised, declaration, pipeline.fresh)
			if !declaration.Declared() {
				continue
			}
			if err := declaration.Validate(); err != nil {
				for _, one := range splitErrors(err) {
					errs = append(errs, fmt.Sprintf("pipeline %s, table %s: %s", pipeline.name, table.Name, one))
				}
				continue
			}
			tableWait, tableForever, tableTrigger := wait, forever, triggerText
			if declaration.Mode != freshness.ModeNone {
				tableWait, tableForever, tableTrigger = modeWait(declaration)
			}
			table.Freshness = &freshnessReport{
				Measure: string(declaration.Of()), Mode: string(declaration.Mode),
				Trigger: tableTrigger, WorstWait: waitText(tableWait, tableForever),
			}
			if declaration.WarnAfter > 0 {
				table.Freshness.WarnAfter = declaration.WarnAfter.String()
			}
			if declaration.ErrorAfter > 0 {
				table.Freshness.ErrorAfter = declaration.ErrorAfter.String()
			}
			if declaration.Every > 0 {
				table.Freshness.Every = declaration.Every.String()
			}
			entry := &declaredTable{pipeline: pipeline.name, table: table.Name, declaration: declaration,
				wait: tableWait, forever: tableForever, inputs: table.Inputs}
			declared[table.Name] = entry
			order = append(order, entry)
		}
	}
	for _, entry := range order {
		if !entry.declaration.Bounded() {
			continue
		}
		errs, warnings = entry.checkTrigger(errs, warnings)
		errs, warnings = entry.checkUpstream(declared, errs, warnings)
	}
	return errs, warnings
}

// checkTrigger reports a bound the trigger cannot meet.
func (entry *declaredTable) checkTrigger(errs, warnings []string) (outErrs, outWarnings []string) {
	possible, warning := entry.declaration.Achievable(entry.wait, entry.forever)
	switch {
	case !possible:
		message := fmt.Sprintf("pipeline %s, table %s: freshness error_after %s cannot be met: the trigger leaves input unread for %s, "+
			"so the backlog is already past the bound before an update starts. %s",
			entry.pipeline, entry.table, entry.declaration.ErrorAfter, waitText(entry.wait, entry.forever), entry.suggestion())
		if entry.declaration.Fails() {
			return append(errs, message), warnings
		}
		return errs, append(warnings, message)
	case warning:
		return errs, append(warnings, fmt.Sprintf("pipeline %s, table %s: freshness warn_after %s is not met by the trigger alone: "+
			"it leaves input unread for %s, so the table sits at the warning level on a quiet schedule",
			entry.pipeline, entry.table, entry.declaration.WarnAfter, waitText(entry.wait, entry.forever)))
	}
	return errs, warnings
}

// checkUpstream reports a bound smaller than an upstream table's bound
// plus this table's own scheduling delay. The downstream table reads what
// the upstream committed, so it can never be fresher than that.
func (entry *declaredTable) checkUpstream(declared map[string]*declaredTable, errs, warnings []string) (outErrs, outWarnings []string) {
	for _, input := range entry.inputs {
		upstream := declared[input]
		if upstream == nil || !upstream.declaration.Bounded() || upstream.table == entry.table {
			continue
		}
		least := upstream.declaration.ErrorAfter + entry.wait
		if entry.declaration.ErrorAfter >= least {
			continue
		}
		message := fmt.Sprintf("pipeline %s, table %s: freshness error_after %s is shorter than what %s.%s promises (%s) plus this table's own wait (%s): "+
			"a table cannot be fresher than what it reads, so the bound needs to be at least %s",
			entry.pipeline, entry.table, entry.declaration.ErrorAfter, upstream.pipeline, upstream.table,
			upstream.declaration.ErrorAfter, waitText(entry.wait, entry.forever), least)
		if entry.declaration.Fails() {
			errs = append(errs, message)
			continue
		}
		warnings = append(warnings, message)
	}
	return errs, warnings
}

// suggestion names a trigger that would meet the bound.
func (entry *declaredTable) suggestion() string {
	bound := entry.declaration.ErrorAfter
	switch {
	case bound <= 5*time.Second:
		return "Use on_arrival, or freshness mode: eager, which the engine triggers itself."
	case bound <= time.Minute:
		return fmt.Sprintf("Use { every: %s } or on_arrival.", (bound / 4).Round(time.Second))
	}
	return fmt.Sprintf("Use { every: %s } or on_arrival, or raise error_after above %s.",
		(bound / 4).Round(time.Second), waitText(entry.wait, entry.forever))
}

// triggerWait is the worst wait of a pipeline's configured trigger.
func triggerWait(pipeline *sqlPipeline) (wait time.Duration, forever bool, text, problem string) {
	trigger, err := server.Trigger(pipeline.trigger)
	if err != nil {
		return 0, false, "", fmt.Sprintf("trigger: %v", err)
	}
	wait, forever = trigger.WorstWait(0)
	return wait, forever, pipeline.trigger.String(), ""
}

// modeWait is the worst wait of a table whose freshness mode has taken the
// triggering over.
func modeWait(declaration freshness.Declaration) (wait time.Duration, forever bool, text string) {
	if declaration.Mode == freshness.ModeDeferred {
		trigger := schedule.Every(declaration.Every)
		wait, forever = trigger.WorstWait(0)
		return wait, forever, "deferred every " + declaration.Every.String()
	}
	trigger := schedule.OnArrival(0, 0)
	wait, forever = trigger.WorstWait(0)
	return wait, forever, "eager (on_arrival)"
}

func waitText(wait time.Duration, forever bool) string {
	if forever {
		return "ever (it only runs when asked)"
	}
	return wait.String()
}

// printFreshness writes a table's freshness line.
func printFreshness(lines *strings.Builder, fresh *freshnessReport) {
	parts := []string{fresh.Measure}
	if fresh.WarnAfter != "" {
		parts = append(parts, "warn after "+fresh.WarnAfter)
	}
	if fresh.ErrorAfter != "" {
		parts = append(parts, "error after "+fresh.ErrorAfter)
	}
	if fresh.Mode != "" {
		mode := fresh.Mode
		if fresh.Every != "" {
			mode += " every " + fresh.Every
		}
		parts = append(parts, mode)
	}
	parts = append(parts, "trigger "+fresh.Trigger+", worst wait "+fresh.WorstWait)
	lines.WriteString(strings.Join(parts, "; "))
}

// sortedWarnings returns the warnings in a stable order.
func sortedWarnings(warnings []string) []string {
	out := slices.Clone(warnings)
	slices.Sort(out)
	return slices.Compact(out)
}
