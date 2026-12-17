package cli

import (
	"fmt"
	"slices"
	"strings"

	"github.com/uhstray-io/stream/freshness"
	"github.com/uhstray-io/stream/observe"
	"github.com/uhstray-io/stream/plan"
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

// checkFreshness uses the same declarations and bound checks as FromConfig.
func checkFreshness(loaded *project, rep *report) (errs, warnings []string) {
	var tables []schedule.TableFreshness
	for index, pipeline := range loaded.pipelines {
		trigger, err := server.Trigger(pipeline.trigger)
		if err != nil {
			errs = append(errs, fmt.Sprintf("pipeline %s: trigger: %v", pipeline.name, err))
			continue
		}
		info := &observe.PipelineInfo{Name: pipeline.name}
		reports := make(map[string]*tableReport)
		for i := range rep.Pipelines[index].Tables {
			table := &rep.Pipelines[index].Tables[i]
			reports[table.Name] = table
			detail := &observe.TableInfo{Name: table.Name, Location: table.Location, Properties: table.Properties}
			if contract := table.logical.Contract; contract != nil {
				detail.Freshness = contract.ServiceLevel.Freshness
			}
			detail.Inputs = inputNames(table.logical.Query, func(source plan.Source) string {
				feed, ok := source.(interface{ TableLocation() string })
				if !ok {
					return ""
				}
				info.Sources = append(info.Sources, &observe.SourceInfo{Name: source.Name(), TableLocation: feed.TableLocation()})
				return "source:" + source.Name()
			})
			info.Tables = append(info.Tables, detail)
		}
		entries, err := schedule.PlanFreshness(info, trigger, pipeline.fresh)
		if err != nil {
			errs = append(errs, err.Error())
			continue
		}
		tables = append(tables, entries...)
		for _, entry := range entries {
			table := reports[entry.Table]
			declaration := entry.Declaration
			tableTrigger := pipeline.trigger.String()
			switch declaration.Mode {
			case freshness.ModeDeferred:
				tableTrigger = "deferred every " + declaration.Every.String()
			case freshness.ModeEager:
				tableTrigger = "eager (on_arrival)"
			}
			table.Freshness = &freshnessReport{
				Measure: string(declaration.Of()), Mode: string(declaration.Mode),
				Trigger: tableTrigger, WorstWait: entry.WorstWait(),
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
		}
	}
	warnings, err := schedule.CheckFreshness(tables)
	return append(errs, splitErrors(err)...), warnings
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
