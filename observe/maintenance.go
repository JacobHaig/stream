package observe

import (
	"context"
	"strconv"

	"github.com/uhstray-io/stream/plan"
	"github.com/uhstray-io/stream/table"
)

// MaintenanceOf returns what a table's properties say about its history
// and maintenance, with the last run of each tier read from the table at
// location. A property it cannot read, or records it cannot read, show as
// Error; the rest is still filled in.
func MaintenanceOf(ctx context.Context, location string, properties map[string]string) TableMaintenance {
	out := TableMaintenance{Tiers: []MaintenanceTier{}}
	settings, err := plan.Maintenance(properties)
	if err != nil {
		out.Error = err.Error()
	}
	out.KeepVersions = settings.History.Versions
	if settings.History.Period > 0 {
		out.KeepFor = plan.LengthText(settings.History.Period)
	}
	out.Keeps = keepsText(settings.History)
	out.AfterWrites = !settings.History.IsZero()
	last := map[table.Tier]*MaintenanceRun{}
	if location != "" {
		runs, err := table.LastRuns(ctx, location)
		if err != nil && out.Error == "" {
			out.Error = "cannot read the last maintenance runs: " + err.Error()
		}
		for _, run := range runs {
			last[run.Tier] = &MaintenanceRun{Started: run.Started, Ended: run.Ended, Summary: run.Summary, Error: run.Error}
		}
	}
	for _, tier := range table.Tiers() {
		out.Tiers = append(out.Tiers, MaintenanceTier{Tier: string(tier), Schedule: settings.Tiers[tier].String(), Last: last[tier]})
	}
	return out
}

// keepsText says in words what history is kept.
func keepsText(history table.History) string {
	switch {
	case history.IsZero():
		return "every version of the last " + plan.LengthText(table.DefaultRetention) + " (the default)"
	case history.Period == 0 && history.Versions == 1:
		return "the latest version"
	case history.Period == 0:
		return "the latest " + strconv.Itoa(history.Versions) + " versions"
	case history.Versions == 0:
		return "every version of the last " + plan.LengthText(history.Period)
	}
	versions := "the latest version"
	if history.Versions > 1 {
		versions = "the latest " + strconv.Itoa(history.Versions) + " versions"
	}
	return versions + ", and every version of the last " + plan.LengthText(history.Period)
}
