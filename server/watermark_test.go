package server_test

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/uhstray-io/stream/config"
	"github.com/uhstray-io/stream/observe"
	"github.com/uhstray-io/stream/server"
)

// Two pipelines in one server: ingest declares a watermark on clicks, and
// analytics counts the clicks per hour. The table API gives clicks its
// committed watermark, version by version, and gives per_hour the
// watermark of clicks with the pipeline that declares it.
func TestWatermarkOfAnotherPipelineThroughTheAPI(t *testing.T) {
	dir := project(t, `log: { level: error }
defaults:
  trigger: { every: 50ms }
pipelines:
  - name: ingest
    sql: pipelines/ingest
  - name: analytics
    sql: pipelines/analytics
`)
	for name, text := range map[string]string{
		"pipelines/ingest/bronze.sql": `CREATE OR REFRESH STREAMING TABLE clicks (
  WATERMARK FOR ts AS ts - INTERVAL '10' MINUTE
) AS SELECT CAST(ts AS TIMESTAMP) AS ts, page FROM STREAM read_files('landing/', format => 'json');`,
		"pipelines/analytics/gold.sql": `CREATE OR REFRESH MATERIALIZED VIEW per_hour AS
SELECT date_trunc('hour', ts) AS hour, page, count(*) AS n FROM clicks GROUP BY 1, 2;`,
		"landing/1.json": `{"ts":"2026-12-01T10:30:00Z","page":"a"}` + "\n",
	} {
		if err := os.WriteFile(filepath.Join(dir, filepath.FromSlash(name)), []byte(text), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	t.Chdir(dir)
	cfg, err := config.Load(filepath.Join(dir, "stream.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	srv, err := server.FromConfig(cfg, server.NoSignals())
	if err != nil {
		t.Fatal(err)
	}
	apiClient := startService(t, srv)
	rowsOf := func(path string) int64 {
		var detail observe.Table
		apiClient.get(path, &detail)
		if detail.Stats.Rows == nil {
			return 0
		}
		return *detail.Stats.Rows
	}
	waitFor(t, "the first hour", func() bool { return rowsOf("/api/tables/analytics/per_hour") == 1 })
	late := `{"ts":"2026-12-01T12:30:00Z","page":"a"}` + "\n" + `{"ts":"2026-12-01T09:00:00Z","page":"late"}` + "\n"
	if err := os.WriteFile(filepath.Join(dir, "landing", "2.json"), []byte(late), 0o644); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "the second hour", func() bool { return rowsOf("/api/tables/analytics/per_hour") == 2 })

	wantTime := time.Date(2026, 12, 1, 12, 20, 0, 0, time.UTC)
	var clicks observe.Table
	waitFor(t, "the watermark of clicks", func() bool {
		apiClient.get("/api/tables/ingest/clicks", &clicks)
		return clicks.Watermark != nil && clicks.Watermark.Time.Equal(wantTime)
	})
	if clicks.Watermark.Column != "ts" || clicks.Watermark.Pipeline != "ingest" {
		t.Errorf("clicks watermark %+v, want ts of pipeline ingest", clicks.Watermark)
	}
	if len(clicks.Versions) < 2 || clicks.Versions[0].Watermark == nil || !clicks.Versions[0].Watermark.Equal(wantTime) {
		t.Errorf("the newest version of clicks does not record the watermark: %+v", clicks.Versions)
	}
	if len(clicks.Watermarks) != 1 || clicks.Watermarks[0].Pipeline != "ingest" || clicks.Watermarks[0].Source != "" {
		t.Errorf("clicks watermarks %+v, want its own", clicks.Watermarks)
	}

	var perHour observe.Table
	apiClient.get("/api/tables/analytics/per_hour", &perHour)
	if len(perHour.Watermarks) != 1 {
		t.Fatalf("per_hour watermarks %+v, want the one of clicks", perHour.Watermarks)
	}
	mark := perHour.Watermarks[0]
	if mark.Name != "ingest.clicks.ts" || mark.Pipeline != "ingest" || mark.Source != "clicks" || mark.Time == nil || !mark.Time.Equal(wantTime) {
		t.Errorf("per_hour watermark %+v, want ingest.clicks.ts at 12:20 through the feed clicks", mark)
	}
	if perHour.Watermark != nil {
		t.Errorf("per_hour has a watermark of its own: %+v", perHour.Watermark)
	}
}
