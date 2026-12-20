package plan

import (
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/uhstray-io/stream/table"
)

// Retention and maintenance of a stored table, as table properties (SQL
// TBLPROPERTIES). See ADR-0036.
//
//	pipelines.retention.versions = '10'      keep the latest 10 versions
//	pipelines.retention.duration = '2 days'  keep every version of the last 2 days
//	pipelines.maintenance.compact_light = '1 hour'
//	pipelines.maintenance.compact_full = 'window'
//	pipelines.maintenance.expire_snapshots = '1 day'
//	pipelines.maintenance.remove_orphans = 'off'
//
// The retention properties say how much history the table keeps. When one
// is set, the engine drops older history after the table's writes (at most
// once a minute), and the expire_snapshots and remove_orphans tiers keep
// the same history. A tag still pins its version.
//
// Each maintenance property is one tier (table.Tiers) and when the
// service runs it: 'off' (the default: maintenance is opt-in), an
// interval such as '6 hours' (at the first moment the pipeline is idle
// after that long since the last run), or 'window' (once in each
// maintenance window that holds the pipeline).

// The retention properties.
const (
	RetentionVersionsProperty = "pipelines.retention.versions"
	RetentionDurationProperty = "pipelines.retention.duration"
)

// MaintenancePropertyPrefix starts the name of each maintenance tier's
// property: the prefix and then the tier, such as
// pipelines.maintenance.compact_light.
const MaintenancePropertyPrefix = "pipelines.maintenance."

// MinMaintenanceInterval is the shortest interval a tier may run at.
const MinMaintenanceInterval = time.Minute

// MaintenanceSchedule is when the service runs one tier of a table's
// maintenance. The zero schedule is off.
type MaintenanceSchedule struct {
	// Every runs the tier at the first idle point of the pipeline after
	// this long since its last run.
	Every time.Duration
	// Window runs the tier once in each maintenance window that holds the
	// pipeline, while the pipeline is idle.
	Window bool
}

// Off reports whether the tier never runs.
func (schedule MaintenanceSchedule) Off() bool { return schedule.Every == 0 && !schedule.Window }

// String is the schedule as the property writes it.
func (schedule MaintenanceSchedule) String() string {
	switch {
	case schedule.Window:
		return "window"
	case schedule.Every > 0:
		return LengthText(schedule.Every)
	}
	return "off"
}

// TableMaintenance is the retention and maintenance a table's properties
// ask for.
type TableMaintenance struct {
	History table.History
	// Tiers holds the schedule of each tier that is not off.
	Tiers map[table.Tier]MaintenanceSchedule
}

// Any reports whether the properties ask for any retention or maintenance.
func (maintenance TableMaintenance) Any() bool {
	return !maintenance.History.IsZero() || len(maintenance.Tiers) > 0
}

// Maintenance returns the retention and maintenance that properties ask
// for. A value it cannot read, or a maintenance property that names no
// tier, is an error.
func Maintenance(properties map[string]string) (TableMaintenance, error) {
	var out TableMaintenance
	if text, ok := properties[RetentionVersionsProperty]; ok {
		count, err := strconv.Atoi(strings.TrimSpace(text))
		if err != nil || count < 1 {
			return TableMaintenance{}, fmt.Errorf("%s = %q: want a whole number of versions, 1 or more", RetentionVersionsProperty, text)
		}
		out.History.Versions = count
	}
	if text, ok := properties[RetentionDurationProperty]; ok {
		length, err := ParseInterval(text)
		if err != nil || length < table.MinRetention {
			return TableMaintenance{}, fmt.Errorf("%s = %q: want a length of time of at least %s, such as '2 days'",
				RetentionDurationProperty, text, LengthText(table.MinRetention))
		}
		out.History.Period = length
	}
	keys := slices.Sorted(func(yield func(string) bool) {
		for key := range properties {
			if !yield(key) {
				return
			}
		}
	})
	for _, key := range keys {
		name, isTier := strings.CutPrefix(key, MaintenancePropertyPrefix)
		if !isTier {
			continue
		}
		tier := table.Tier(name)
		if !tier.Known() {
			var names []string
			for _, known := range table.Tiers() {
				names = append(names, MaintenancePropertyPrefix+string(known))
			}
			return TableMaintenance{}, fmt.Errorf("%s: no such maintenance tier; use %s", key, strings.Join(names, ", "))
		}
		schedule, err := parseMaintenanceSchedule(properties[key])
		if err != nil {
			return TableMaintenance{}, fmt.Errorf("%s = %q: %w", key, properties[key], err)
		}
		if schedule.Off() {
			continue
		}
		if out.Tiers == nil {
			out.Tiers = map[table.Tier]MaintenanceSchedule{}
		}
		out.Tiers[tier] = schedule
	}
	return out, nil
}

func parseMaintenanceSchedule(text string) (MaintenanceSchedule, error) {
	switch lower(strings.TrimSpace(text)) {
	case "off", "":
		return MaintenanceSchedule{}, nil
	case "window":
		return MaintenanceSchedule{Window: true}, nil
	}
	every, err := ParseInterval(text)
	if err != nil || every < MinMaintenanceInterval {
		return MaintenanceSchedule{}, fmt.Errorf("want 'off', 'window' or an interval of at least %s, such as '6 hours'",
			LengthText(MinMaintenanceInterval))
	}
	return MaintenanceSchedule{Every: every}, nil
}

// LengthText writes a length of time as a property value reads it: a whole
// number of the largest unit that holds it exactly, such as "6 hours" or
// "1 day". ParseInterval reads it back.
func LengthText(length time.Duration) string {
	for _, unit := range intervalUnits[1:] {
		if length%unit.length != 0 {
			continue
		}
		count := length / unit.length
		name := lower(unit.name)
		if count != 1 {
			name += "s"
		}
		return fmt.Sprintf("%d %s", count, name)
	}
	return fmt.Sprintf("%d microseconds", length/time.Microsecond)
}
