package server_test

import (
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/uhstray-io/stream/config"
	"github.com/uhstray-io/stream/observe"
	"github.com/uhstray-io/stream/server"
)

// writeProject writes the files of a project into dir.
func writeProject(t *testing.T, dir string, files map[string]string) {
	t.Helper()
	for path, text := range files {
		if err := os.MkdirAll(filepath.Dir(filepath.Join(dir, path)), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, path), []byte(text), 0o644); err != nil {
			t.Fatal(err)
		}
	}
}

// TestMaintenanceInTheAPI: the windows of stream.yaml show in GET
// /api/compute, and an open one shows on the pool and the pipeline it
// holds.
func TestMaintenanceInTheAPI(t *testing.T) {
	dir := t.TempDir()
	// The window of shop opens every minute and stays open a day: it is
	// open now.
	yaml := settingsYAML + `maintenance:
  - pool: large
    cron: "0 3 * * *"
    timezone: UTC
    duration: 1h
  - pipeline: shop
    cron: "* * * * *"
    duration: 24h
    reason: vacuum
`
	writeProject(t, dir, map[string]string{"stream.yaml": yaml, "shop/shop.sql": settingsSQL})
	t.Chdir(dir)
	_, base, _ := settingsServer(t, dir)

	var compute struct {
		Maintenance []observe.Maintenance
		Pools       []struct {
			Name        string
			Maintenance *observe.Maintenance
		}
	}
	if status := sendJSON(t, http.MethodGet, base+"/api/compute", nil, &compute); status != http.StatusOK {
		t.Fatalf("compute: %d", status)
	}
	if len(compute.Maintenance) != 2 {
		t.Fatalf("maintenance: %+v", compute.Maintenance)
	}
	pool, pipeline := compute.Maintenance[0], compute.Maintenance[1]
	if pool.Pool != "large" || pool.Cron != "0 3 * * *" || pool.Timezone != "UTC" || pool.DurationSeconds != 3600 || pool.Next == nil {
		t.Fatalf("the pool window: %+v", pool)
	}
	if pipeline.Pipeline != "shop" || !pipeline.Open || pipeline.Until == nil || pipeline.Reason != "vacuum" {
		t.Fatalf("the pipeline window: %+v", pipeline)
	}
	var shop struct{ Maintenance *observe.Maintenance }
	if status := sendJSON(t, http.MethodGet, base+"/api/pipelines/shop", nil, &shop); status != http.StatusOK {
		t.Fatalf("pipeline: %d", status)
	}
	if shop.Maintenance == nil || shop.Maintenance.Pipeline != "shop" || !shop.Maintenance.Open {
		t.Fatalf("the pipeline shows %+v", shop.Maintenance)
	}
}

// TestMaintenanceNamesPipelinesThatRun: a window for a pipeline the
// config does not run is refused at start.
func TestMaintenanceNamesPipelinesThatRun(t *testing.T) {
	dir := t.TempDir()
	yaml := settingsYAML + `maintenance: [ { pipeline: shopp, cron: "@daily", duration: 1h } ]
`
	writeProject(t, dir, map[string]string{"stream.yaml": yaml, "shop/shop.sql": settingsSQL})
	cfg, err := config.Load(filepath.Join(dir, "stream.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := server.FromConfig(cfg, server.NoSignals(), server.Logger(quiet())); err == nil ||
		!strings.Contains(err.Error(), `maintenance[0].pipeline: unknown pipeline "shopp"`) {
		t.Fatalf("FromConfig = %v, want the unknown pipeline", err)
	}
}
