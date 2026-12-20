package config

import (
	"fmt"
	"strconv"
	"strings"
	"time"
)

// MaintenanceWindow holds a compute pool or one pipeline on a schedule: a
// window opens each time Cron matches and stays open for Duration. While
// it is open, the pipelines it holds start no update by themselves. An
// update that runs when the window opens finishes, and a person can still
// run one (run now or a full refresh).
type MaintenanceWindow struct {
	// Pool or Pipeline names what the window holds. Exactly one is set.
	Pool     string
	Pipeline string
	// Cron is when each window opens, in Timezone ("" is the local zone).
	Cron     string
	Timezone string
	// Duration is how long each window stays open.
	Duration time.Duration
	// Reason says why, for the dashboard and the notices, such as
	// "database backup".
	Reason string
	// Line is the line of the window in the config file, or 0.
	Line int
}

// Holds returns what the window holds, such as "pool large" or "pipeline
// ingest".
func (window *MaintenanceWindow) Holds() string {
	if window.Pool != "" {
		return "pool " + window.Pool
	}
	return "pipeline " + window.Pipeline
}

// maintenance decodes the maintenance list.
func (dec *decoder) maintenance(block *node, cfg *Config) {
	if block.null {
		return
	}
	if block.kind != seqNode {
		dec.errorf(block, "maintenance must be a list (- pool: large, cron: \"0 2 * * SUN\", duration: 2h), not %s", block.describe())
		return
	}
	for i, item := range block.items {
		what := "maintenance[" + strconv.Itoa(i) + "]"
		window := &MaintenanceWindow{Line: item.line}
		dec.mapping(item, what, []string{"pool", "pipeline", "cron", "timezone", "duration", "reason"}, func(field string, value *node) {
			place := what + "." + field
			switch field {
			case "pool":
				dec.str(value, place, &window.Pool)
			case "pipeline":
				dec.str(value, place, &window.Pipeline)
			case "cron":
				if dec.str(value, place, &window.Cron); window.Cron != "" {
					if err := checkCron(window.Cron); err != nil {
						dec.errorf(value, "%s %q: %v", place, window.Cron, err)
					}
				}
			case "timezone":
				if dec.str(value, place, &window.Timezone); window.Timezone != "" {
					if _, err := time.LoadLocation(window.Timezone); err != nil {
						dec.errorf(value, "%s: unknown time zone %q", place, window.Timezone)
					}
				}
			case "duration":
				if dec.duration(value, place, &window.Duration); window.Duration <= 0 {
					dec.errorf(value, "%s must be more than 0", place)
				}
			case "reason":
				dec.str(value, place, &window.Reason)
			}
		})
		if item.kind != mapNode {
			continue
		}
		switch {
		case window.Pool == "" && window.Pipeline == "":
			dec.errorf(item, "%s needs pool or pipeline: what the window holds", what)
		case window.Pool != "" && window.Pipeline != "":
			dec.errorf(item, "%s has both pool and pipeline; give one (a window per pipeline, or one for the pool)", what)
		}
		if item.get("cron") == nil {
			dec.errorf(item, "%s needs cron: when each window opens, such as \"0 2 * * SUN\"", what)
		}
		if item.get("duration") == nil {
			dec.errorf(item, "%s needs duration: how long each window stays open, such as 2h", what)
		}
		cfg.Maintenance = append(cfg.Maintenance, window)
	}
}

// checkMaintenance checks that each window's pool exists. The pipelines
// are checked by the service, which knows the pipelines found from the
// folder layout too.
func (dec *decoder) checkMaintenance(root *node, cfg *Config) {
	var items []*node
	if root.kind == mapNode {
		if block := root.get("maintenance"); block != nil && block.kind == seqNode {
			items = block.items
		}
	}
	for i, window := range cfg.Maintenance {
		if window.Pool == "" || cfg.Pool(window.Pool) != nil {
			continue
		}
		place := &node{line: window.Line, col: 1}
		if i < len(items) {
			place = items[i]
		}
		dec.errorf(place, "maintenance[%d].pool: unknown compute pool %q (pools: %s)", i, window.Pool, strings.Join(poolNames(cfg), ", "))
	}
}

// writeMaintenance writes the maintenance list.
func writeMaintenance(out *strings.Builder, windows []*MaintenanceWindow) {
	if len(windows) == 0 {
		return
	}
	out.WriteString("maintenance:\n")
	for _, window := range windows {
		if window.Pool != "" {
			fmt.Fprintf(out, "  - pool: %s\n", window.Pool)
		} else {
			fmt.Fprintf(out, "  - pipeline: %s\n", quote(window.Pipeline))
		}
		fmt.Fprintf(out, "    cron: %s\n", quote(window.Cron))
		if window.Timezone != "" {
			fmt.Fprintf(out, "    timezone: %s\n", quote(window.Timezone))
		}
		fmt.Fprintf(out, "    duration: %s\n", formatDuration(window.Duration))
		if window.Reason != "" {
			fmt.Fprintf(out, "    reason: %s\n", quote(window.Reason))
		}
	}
}
