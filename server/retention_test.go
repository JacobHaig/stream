package server_test

import (
	"context"
	"fmt"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/uhstray-io/stream/config"
	"github.com/uhstray-io/stream/engine"
	"github.com/uhstray-io/stream/observe"
	"github.com/uhstray-io/stream/server"
	"github.com/uhstray-io/stream/table"
)

// TestRetentionAndMaintenanceEndToEnd runs a SQL project whose table keeps
// its latest two versions and asks for a light compaction every hour, on
// a real server. After a few updates the old history is gone, the table
// page shows the settings and the last run of each tier, and the event log
// has the runs.
func TestRetentionAndMaintenanceEndToEnd(t *testing.T) {
	dir := project(t, `name: shop
storage: ./lake
checkpoints: ./ckpt
log: { level: error }
pipelines:
  - name: ingest
    sql: pipelines/ingest
    trigger: { every: 20ms }
`)
	t.Chdir(dir)
	sql := `CREATE OR REFRESH STREAMING TABLE views
TBLPROPERTIES (
  'pipelines.retention.versions' = '2',
  'pipelines.maintenance.compact_light' = '1 hour',
  'pipelines.maintenance.compact_full' = 'window'
)
AS SELECT * FROM STREAM read_files('landing/', format => 'json');`
	if err := os.WriteFile("pipelines/ingest/bronze.sql", []byte(sql), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.RemoveAll("pipelines/analytics"); err != nil {
		t.Fatal(err)
	}
	cfg, err := config.Load("stream.yaml")
	if err != nil {
		t.Fatal(err)
	}
	srv, err := server.FromConfig(cfg, server.NoSignals(), server.Logger(quiet()), server.EngineOptions(engine.HistoryInterval(0)))
	if err != nil {
		t.Fatal(err)
	}
	test := startServer(t, srv)
	api := &client{t: t, base: test}
	drop := func(round int) {
		content := fmt.Sprintf(`{"user_id": %d, "page": "p%d"}`+"\n", round, round%2)
		// The service can discover a file as soon as it appears in landing.
		name := fmt.Sprintf("part-%03d.json", round)
		if err := os.WriteFile(name, []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.Rename(name, filepath.Join("landing", name)); err != nil {
			t.Fatal(err)
		}
	}
	readViews := func() observe.Table {
		t.Helper()
		var detail observe.Table
		api.get("/api/tables/ingest/views", &detail)
		if detail.Error != "" {
			t.Fatalf("GET /api/tables/ingest/views: %s", detail.Error)
		}
		return detail
	}
	var detail observe.Table
	for round := 1; round <= 5; round++ {
		drop(round)
		waitFor(t, fmt.Sprintf("round %d", round), func() bool {
			detail = readViews()
			return detail.Stats.Rows != nil && *detail.Stats.Rows == int64(round)
		})
	}
	waitFor(t, "the old history to go", func() bool {
		detail = readViews()
		if len(detail.Versions) == 0 {
			t.Fatalf("GET /api/tables/ingest/views: no versions after five writes, stats %+v, maintenance %+v", detail.Stats, detail.Maintenance)
		}
		oldest := detail.Versions[len(detail.Versions)-1].Version
		return oldest > 1 && lastOf(detail.Maintenance, table.TierLightCompaction) != nil
	})
	maintenance := detail.Maintenance
	if maintenance.KeepVersions != 2 || !maintenance.AfterWrites || maintenance.Keeps != "the latest 2 versions" || maintenance.Error != "" {
		t.Fatalf("maintenance settings: %+v", maintenance)
	}
	schedules := map[string]string{}
	for _, tier := range maintenance.Tiers {
		schedules[tier.Tier] = tier.Schedule
	}
	if fmt.Sprint(schedules) != "map[compact_full:window compact_light:1 hour expire_snapshots:off remove_orphans:off]" {
		t.Fatalf("schedules: %v", schedules)
	}
	if lastOf(maintenance, table.TierExpireSnapshots) == nil || lastOf(maintenance, table.TierFullCompaction) != nil {
		t.Fatalf("last runs: %+v", maintenance.Tiers)
	}
	if _, err := table.Read(t.Context(), detail.Location, table.AtVersion(1)); err == nil {
		t.Fatal("version 1 still reads")
	}
	// The service records the event just after the run's record in the
	// table, so wait for it.
	waitFor(t, "the light compaction's event", func() bool {
		var events observe.Log
		api.get("/api/log?pipeline=ingest&type=table_maintenance&limit=500", &events)
		for _, event := range events.Events {
			if event.Type == "table_maintenance" && strings.Contains(event.Message, "compact_light (every 1 hour)") {
				return true
			}
		}
		return false
	})
}

func lastOf(maintenance observe.TableMaintenance, tier table.Tier) *observe.MaintenanceRun {
	for _, one := range maintenance.Tiers {
		if one.Tier == string(tier) {
			return one.Last
		}
	}
	return nil
}

// startServer runs srv's service and serves its API on a random port.
func startServer(t *testing.T, srv *server.Server) string {
	t.Helper()
	listener := httptest.NewServer(srv.Handler())
	t.Cleanup(listener.Close)
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- srv.RunService(ctx) }()
	t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil {
			t.Errorf("RunService = %v", err)
		}
	})
	return listener.URL
}
