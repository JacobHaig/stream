package config

import (
	"strings"
	"testing"
	"time"
)

func TestMaintenance(t *testing.T) {
	cfg, err := Parse([]byte(`compute:
  large: { max_concurrent_updates: 1 }
maintenance:
  - pool: large
    cron: "0 2 * * SUN"
    duration: 2h
    timezone: Europe/Berlin
    reason: database backup
  - pipeline: ingest
    cron: "@daily"
    duration: 15m
`))
	if err != nil {
		t.Fatal(err)
	}
	if len(cfg.Maintenance) != 2 {
		t.Fatalf("maintenance: %+v", cfg.Maintenance)
	}
	pool, pipeline := cfg.Maintenance[0], cfg.Maintenance[1]
	if pool.Pool != "large" || pool.Cron != "0 2 * * SUN" || pool.Duration != 2*time.Hour || pool.Timezone != "Europe/Berlin" ||
		pool.Reason != "database backup" || pool.Holds() != "pool large" {
		t.Fatalf("the pool window: %+v", pool)
	}
	if pipeline.Pipeline != "ingest" || pipeline.Cron != "@daily" || pipeline.Duration != 15*time.Minute || pipeline.Holds() != "pipeline ingest" {
		t.Fatalf("the pipeline window: %+v", pipeline)
	}
	// What YAML writes, Parse reads back the same.
	again, err := Parse(cfg.YAML())
	if err != nil {
		t.Fatalf("%v\n%s", err, cfg.YAML())
	}
	if len(again.Maintenance) != 2 || *again.Maintenance[0] != *withLine(pool, again.Maintenance[0].Line) ||
		*again.Maintenance[1] != *withLine(pipeline, again.Maintenance[1].Line) {
		t.Fatalf("read back: %+v %+v\n%s", again.Maintenance[0], again.Maintenance[1], cfg.YAML())
	}
}

func withLine(window *MaintenanceWindow, line int) *MaintenanceWindow {
	out := *window
	out.Line = line
	return &out
}

func TestMaintenanceErrors(t *testing.T) {
	for _, test := range []struct{ yaml, want string }{
		{`maintenance: { pool: default }`, "must be a list"},
		{`maintenance: [ { cron: "0 2 * * *", duration: 1h } ]`, "needs pool or pipeline"},
		{`maintenance: [ { pool: default, pipeline: one, cron: "0 2 * * *", duration: 1h } ]`, "both pool and pipeline"},
		{`maintenance: [ { pool: default, duration: 1h } ]`, "needs cron"},
		{`maintenance: [ { pool: default, cron: "0 2 * * *" } ]`, "needs duration"},
		{`maintenance: [ { pool: default, cron: "0 2 * *", duration: 1h } ]`, "5 fields"},
		{`maintenance: [ { pool: default, cron: "0 2 * * *", duration: 0s } ]`, "must be more than 0"},
		{`maintenance: [ { pool: default, cron: "0 2 * * *", duration: 1h, timezone: Mars/Base } ]`, "unknown time zone"},
		{`maintenance: [ { pool: large, cron: "0 2 * * *", duration: 1h } ]`, `unknown compute pool "large"`},
		{`maintenance: [ { pool: default, cron: "0 2 * * *", duration: 1h, every: 2 } ]`, "unknown key"},
	} {
		_, err := Parse([]byte(test.yaml))
		if err == nil || !strings.Contains(err.Error(), test.want) {
			t.Errorf("%s: err = %v, want %q", test.yaml, err, test.want)
		}
	}
}
