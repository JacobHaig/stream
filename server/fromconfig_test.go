package server_test

import (
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/uhstray-io/stream/config"
	"github.com/uhstray-io/stream/observe"
	"github.com/uhstray-io/stream/schedule"
	"github.com/uhstray-io/stream/server"
)

func TestTrigger(t *testing.T) {
	tests := []struct {
		in   config.Trigger
		kind string
		text string
	}{
		{config.Trigger{Kind: config.TriggerEvery, Every: 30 * time.Second}, "every", "every 30s"},
		{config.Trigger{Kind: config.TriggerContinuous}, "continuous", "continuous"},
		{config.Trigger{Kind: config.TriggerManual}, "manual", "manual"},
		{config.Trigger{Kind: config.TriggerOnce}, "once", "once"},
		{config.Trigger{Kind: config.TriggerCron, Cron: "0 3 * * *"}, "cron", "cron 0 3 * * *"},
		{config.Trigger{Kind: config.TriggerCron, Cron: "@daily", Timezone: "UTC"}, "cron", "cron @daily in UTC"},
		{config.Trigger{Kind: config.TriggerOnArrival}, "on_arrival", "on_arrival 250ms settle 1s"},
		{config.Trigger{Kind: config.TriggerOnArrival, Every: 500 * time.Millisecond}, "on_arrival", "on_arrival 500ms settle 1s"},
		{config.Trigger{Kind: config.TriggerOnArrival, Every: time.Second, Settle: 5 * time.Second}, "on_arrival", "on_arrival 1s settle 5s"},
	}
	for _, tt := range tests {
		got, err := server.Trigger(tt.in)
		if err != nil {
			t.Errorf("Trigger(%v): %v", tt.in, err)
			continue
		}
		if got.Kind() != tt.kind || got.String() != tt.text {
			t.Errorf("Trigger(%v) = %s %q, want %s %q", tt.in, got.Kind(), got.String(), tt.kind, tt.text)
		}
	}
	if _, err := server.Trigger(config.Trigger{Kind: "sometimes"}); err == nil {
		t.Error("unknown kind: no error")
	}
}

// project writes a §2.1-style project folder and returns it.
func project(t *testing.T, yaml string) string {
	t.Helper()
	dir := t.TempDir()
	files := map[string]string{
		"stream.yaml": yaml,
		"pipelines/ingest/bronze.sql": `CREATE OR REFRESH STREAMING TABLE views AS
SELECT * FROM STREAM read_files('landing/', format => 'json');`,
		"pipelines/analytics/gold.sql": `CREATE OR REFRESH MATERIALIZED VIEW per_page AS
SELECT page, count(*) AS n FROM views GROUP BY page;`,
	}
	for name, content := range files {
		p := filepath.Join(dir, filepath.FromSlash(name))
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.MkdirAll(filepath.Join(dir, "landing"), 0o755); err != nil {
		t.Fatal(err)
	}
	return dir
}

func TestFromConfig(t *testing.T) {
	dir := project(t, `name: shop
storage: ./lake
checkpoints: ./ckpt
server:
  address: 127.0.0.1:0
  auth_token: s3cret
  dashboard: false
history: { max_updates: 7, retention: 1d }
log: { level: error }
pipelines:
  - name: ingest
    sql: pipelines/ingest
    trigger: { every: 50ms }
  - name: analytics
    sql: pipelines/analytics
    trigger: { cron: "@hourly", timezone: UTC }
`)
	t.Chdir(dir)
	cfg, err := config.Load(filepath.Join(dir, "stream.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	srv, err := server.FromConfig(cfg, server.NoSignals())
	if err != nil {
		t.Fatal(err)
	}
	svc := srv.Service()
	if got := strings.Join(svc.Names(), ","); got != "ingest,analytics" {
		t.Errorf("pipelines %s", got)
	}
	for name, want := range map[string]string{"ingest": "every 50ms", "analytics": "cron @hourly in UTC"} {
		if tr, ok := svc.Trigger(name); !ok || tr.String() != want {
			t.Errorf("%s trigger %v, want %s", name, tr, want)
		}
	}
	if svc.Checkpoints() != filepath.Join(dir, "ckpt") {
		t.Errorf("checkpoints %s", svc.Checkpoints())
	}

	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()
	get := func(path, token string) (int, string) {
		req, _ := http.NewRequest("GET", ts.URL+path, nil)
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		b, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, string(b)
	}
	// The token is required.
	if code, _ := get("/api/info", ""); code != http.StatusUnauthorized {
		t.Errorf("info without token: %d", code)
	}
	code, body := get("/api/info", "s3cret")
	var info observe.ServerInfo
	if code != http.StatusOK || json.Unmarshal([]byte(body), &info) != nil {
		t.Fatalf("info: %d %s", code, body)
	}
	if info.Name != "shop" || !info.Auth || info.Checkpoints != filepath.Join(dir, "ckpt") || info.Pipelines != 2 {
		t.Errorf("info %+v", info)
	}
	// Metrics on (the default), dashboard off.
	if code, _ := get("/metrics", "s3cret"); code != http.StatusOK {
		t.Errorf("metrics: %d", code)
	}
	if code, _ := get("/", "s3cret"); code == http.StatusOK {
		t.Errorf("dashboard is off but / answers 200")
	}
	// The dashboard sees where each pipeline comes from.
	code, body = get("/api/pipelines/analytics", "s3cret")
	if code != http.StatusOK || !strings.Contains(body, `"origin":"sql"`) || !strings.Contains(body, `"path":"pipelines/analytics"`) {
		t.Errorf("analytics: %d %s", code, body)
	}
}

func TestFromConfigErrors(t *testing.T) {
	dir := project(t, "pipelines: [{ sql: pipelines/ingest }, { sql: pipelines/again }]\n")
	if err := os.MkdirAll(filepath.Join(dir, "pipelines/again"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "pipelines/again/x.sql"),
		[]byte("CREATE OR REFRESH STREAMING TABLE views AS SELECT * FROM STREAM read_files('landing/', format => 'json');"), 0o644); err != nil {
		t.Fatal(err)
	}
	cfg, err := config.Load(filepath.Join(dir, "stream.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	_, err = server.FromConfig(cfg)
	if err == nil || !strings.Contains(err.Error(), "table views is defined in pipeline ingest and in pipeline again") {
		t.Errorf("got %v", err)
	}
	if _, err := server.FromConfig(&config.Config{}); err == nil {
		t.Error("unresolved config: no error")
	}
}

func TestFromConfigChecksEffectiveFreshnessWait(t *testing.T) {
	for _, testCase := range []struct {
		name      string
		trigger   string
		freshness string
		idle      time.Duration
		problem   string
		warning   string
	}{
		{"hourly", "{ every: 1h }", "error_after: 2s", 0, "error_after 2s cannot be met", ""},
		{"warn explicitly", "{ every: 1h }", "error_after: 2s, unachievable: warn", 0, "", "error_after 2s cannot be met"},
		{"warning threshold only", "{ every: 1m }", "warn_after: 30s, error_after: 2m", 0, "", "warn_after 30s"},
		{"eager replaces manual", "manual", "mode: eager, error_after: 1m", 0, "", ""},
		{"deferred replaces fast trigger", "{ every: 1s }", "mode: deferred, every: 1h, error_after: 1m", 0, "1h0m0s", ""},
		{"slow continuous", "continuous", "error_after: 2s", 3 * time.Second, "3s", ""},
		{"fast continuous", "continuous", "error_after: 500ms", 100 * time.Millisecond, "", ""},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			dir := project(t, `pipelines:
  - name: raw
    sql: pipelines/ingest
    trigger: `+testCase.trigger+`
    freshness: { `+testCase.freshness+` }
`)
			t.Chdir(dir)
			cfg, err := config.Load("stream.yaml")
			if err != nil {
				t.Fatal(err)
			}
			var logs strings.Builder
			opts := []server.Option{server.Logger(slog.New(slog.NewTextHandler(&logs, nil)))}
			if testCase.idle > 0 {
				opts = append(opts, server.ServiceOptions(schedule.ContinuousIdle(testCase.idle)))
			}
			srv, err := server.FromConfig(cfg, opts...)
			if testCase.problem != "" {
				if srv != nil || err == nil || !strings.Contains(err.Error(), "pipeline raw, table views") || !strings.Contains(err.Error(), testCase.problem) {
					t.Fatalf("want refusal with %q, got %v", testCase.problem, err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if testCase.warning == "" && logs.Len() != 0 || !strings.Contains(logs.String(), testCase.warning) {
				t.Fatalf("want warning %q, got %q", testCase.warning, logs.String())
			}
		})
	}
}

func TestFromConfigChecksUpstreamFreshnessBeforeFirstCommit(t *testing.T) {
	dir := project(t, `defaults: { trigger: { every: 30s } }
pipelines:
  - name: report
    sql: pipelines/analytics
    freshness: { error_after: 5m }
  - name: raw
    sql: pipelines/ingest
`)
	t.Chdir(dir)
	// The contract wins over the property. There is no source data yet.
	sql := `CREATE STREAMING TABLE views
CONTRACT (page STRING, FRESHNESS (error_after = '5m'))
TBLPROPERTIES ('freshness.error_after' = '1m')
AS SELECT * FROM STREAM read_files('landing/', format => 'json');`
	if err := os.WriteFile("pipelines/ingest/bronze.sql", []byte(sql), 0o644); err != nil {
		t.Fatal(err)
	}
	cfg, err := config.Load("stream.yaml")
	if err != nil {
		t.Fatal(err)
	}
	_, err = server.FromConfig(cfg)
	if err == nil || !strings.Contains(err.Error(), "per_page") || !strings.Contains(err.Error(), "raw.views") || !strings.Contains(err.Error(), "5m30s") {
		t.Fatalf("want upstream bound plus 30s, got %v", err)
	}
	cfg.Pipelines[0].Freshness.Unachievable = "warn"
	var logs strings.Builder
	if _, err := server.FromConfig(cfg, server.Logger(slog.New(slog.NewTextHandler(&logs, nil)))); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(logs.String(), "raw.views") {
		t.Fatalf("missing warning about upstream promise: %s", logs.String())
	}
}

func TestFromConfigAppliesTableFreshnessModeAcrossPipeline(t *testing.T) {
	dir := project(t, `pipelines:
  - name: raw
    sql: pipelines/ingest
    trigger: manual
    freshness: { mode: eager }
`)
	t.Chdir(dir)
	sql := `CREATE STREAMING TABLE views
TBLPROPERTIES ('freshness.error_after' = '1m')
AS SELECT * FROM STREAM read_files('landing/', format => 'json');
CREATE STREAMING TABLE refunds
TBLPROPERTIES ('freshness.mode' = 'deferred', 'freshness.every' = '1h')
AS SELECT * FROM STREAM read_files('landing/', format => 'json');`
	cfg, err := config.Load("stream.yaml")
	if err != nil {
		t.Fatal(err)
	}
	for _, testCase := range []struct{ query, problem string }{
		{sql, "table views: freshness error_after 1m0s cannot be met"},
		{strings.Replace(sql, "1h", "10s", 1), ""},
		{strings.Replace(sql, "'1m'", "'1m', 'freshness.mode' = 'eager'", 1), "different freshness modes"},
	} {
		if err := os.WriteFile("pipelines/ingest/bronze.sql", []byte(testCase.query), 0o644); err != nil {
			t.Fatal(err)
		}
		srv, err := server.FromConfig(cfg)
		if testCase.problem == "" {
			if err != nil {
				t.Fatal(err)
			}
			if trigger, found := srv.Service().Trigger("raw"); !found || trigger.String() != "every 10s" {
				t.Fatalf("wrong effective trigger %v", trigger)
			}
		} else if err == nil || !strings.Contains(err.Error(), testCase.problem) {
			t.Fatalf("want %q, got %v", testCase.problem, err)
		}
	}
}
