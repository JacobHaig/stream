package server

import (
	"fmt"
	"slices"

	"github.com/uhstray-io/stream/config"
	"github.com/uhstray-io/stream/schedule"
)

// maintenanceOf converts a config's maintenance windows for the service.
// A window for a pipeline the config does not run is an error.
func maintenanceOf(cfg *config.Config, names []string) ([]schedule.MaintenanceWindow, error) {
	var out []schedule.MaintenanceWindow
	for i, declared := range cfg.Maintenance {
		if declared.Pipeline != "" && !slices.Contains(names, declared.Pipeline) {
			return nil, fmt.Errorf("maintenance[%d].pipeline: unknown pipeline %q (pipelines: %v)", i, declared.Pipeline, names)
		}
		cron, err := schedule.ParseCronIn(declared.Cron, declared.Timezone)
		if err != nil {
			return nil, fmt.Errorf("maintenance[%d]: %w", i, err)
		}
		out = append(out, schedule.MaintenanceWindow{Pool: declared.Pool, Pipeline: declared.Pipeline, Cron: cron,
			Duration: declared.Duration, Reason: declared.Reason})
	}
	return out, nil
}
