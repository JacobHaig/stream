package plan_test

import (
	"maps"
	"strings"
	"testing"
	"time"

	"github.com/uhstray-io/stream/plan"
	"github.com/uhstray-io/stream/table"
)

func TestMaintenanceProperties(t *testing.T) {
	for _, check := range []struct {
		name       string
		properties map[string]string
		history    table.History
		tiers      map[table.Tier]plan.MaintenanceSchedule
		fails      string
	}{
		{name: "none", properties: map[string]string{"owner": "sales"}},
		{name: "a count", properties: map[string]string{plan.RetentionVersionsProperty: " 10 "}, history: table.History{Versions: 10}},
		{name: "a duration", properties: map[string]string{plan.RetentionDurationProperty: "2 days"}, history: table.History{Period: 48 * time.Hour}},
		{name: "both", properties: map[string]string{plan.RetentionVersionsProperty: "3", plan.RetentionDurationProperty: "1 hour"},
			history: table.History{Versions: 3, Period: time.Hour}},
		{name: "every tier", properties: map[string]string{
			"pipelines.maintenance.compact_light":    "1 hour",
			"pipelines.maintenance.compact_full":     "WINDOW",
			"pipelines.maintenance.expire_snapshots": "1 day",
			"pipelines.maintenance.remove_orphans":   "off",
		}, tiers: map[table.Tier]plan.MaintenanceSchedule{
			table.TierLightCompaction: {Every: time.Hour},
			table.TierFullCompaction:  {Window: true},
			table.TierExpireSnapshots: {Every: 24 * time.Hour},
		}},
		{name: "a count of zero", properties: map[string]string{plan.RetentionVersionsProperty: "0"}, fails: "1 or more"},
		{name: "a count that is not a number", properties: map[string]string{plan.RetentionVersionsProperty: "ten"}, fails: "whole number"},
		{name: "a duration below the floor", properties: map[string]string{plan.RetentionDurationProperty: "5 minutes"}, fails: "at least 1 hour"},
		{name: "a month", properties: map[string]string{plan.RetentionDurationProperty: "1 month"}, fails: "at least 1 hour"},
		{name: "a typo in a tier", properties: map[string]string{"pipelines.maintenance.compact_lite": "1 hour"}, fails: "no such maintenance tier"},
		{name: "a short interval", properties: map[string]string{"pipelines.maintenance.compact_light": "10 seconds"}, fails: "at least 1 minute"},
		{name: "a word", properties: map[string]string{"pipelines.maintenance.compact_light": "nightly"}, fails: "'off', 'window'"},
	} {
		t.Run(check.name, func(t *testing.T) {
			got, err := plan.Maintenance(check.properties)
			if check.fails != "" {
				if err == nil || !strings.Contains(err.Error(), check.fails) {
					t.Fatalf("error %v, want one with %q", err, check.fails)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if got.History != check.history || !maps.Equal(got.Tiers, check.tiers) {
				t.Fatalf("got %+v, want history %+v and tiers %v", got, check.history, check.tiers)
			}
			if got.Any() != (!check.history.IsZero() || len(check.tiers) > 0) {
				t.Fatalf("Any() = %v", got.Any())
			}
		})
	}
}

func TestMaintenanceScheduleText(t *testing.T) {
	for schedule, want := range map[plan.MaintenanceSchedule]string{
		{}:                        "off",
		{Window: true}:            "window",
		{Every: time.Hour}:        "1 hour",
		{Every: 6 * time.Hour}:    "6 hours",
		{Every: 48 * time.Hour}:   "2 days",
		{Every: 90 * time.Minute}: "90 minutes",
	} {
		if got := schedule.String(); got != want {
			t.Errorf("%+v = %q, want %q", schedule, got, want)
		}
		if back, err := plan.Maintenance(map[string]string{"pipelines.maintenance.compact_full": want}); err != nil ||
			back.Tiers[table.TierFullCompaction] != schedule {
			t.Errorf("%q reads back as %+v (%v)", want, back.Tiers, err)
		}
	}
}

func TestCheckPropertiesRefusesABadMaintenanceValue(t *testing.T) {
	bad := &plan.Table{Name: "orders", Properties: map[string]string{"pipelines.maintenance.compact_full": "sometimes"}}
	if err := plan.CheckProperties(bad); err == nil || !strings.Contains(err.Error(), "table orders: pipelines.maintenance.compact_full") {
		t.Fatalf("CheckProperties: %v", err)
	}
}
