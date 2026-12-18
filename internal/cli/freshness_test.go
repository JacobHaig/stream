package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/uhstray-io/stream/config"
	"github.com/uhstray-io/stream/observe"
	"github.com/uhstray-io/stream/server"
)

// freshnessProject writes a two-pipeline project whose freshness block is
// given per pipeline, and returns the folder.
func freshnessProject(t *testing.T, yaml string) string {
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
		path := filepath.Join(dir, filepath.FromSlash(name))
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.MkdirAll(filepath.Join(dir, "landing"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "landing", "a.json"), []byte(`{"user_id": 1, "page": "a"}`+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	return dir
}

// runValidate runs `stream validate --json` and returns the report.
func runValidate(t *testing.T, dir string) (report, int, string) {
	t.Helper()
	var stdout, stderr bytes.Buffer
	code := Main(t.Context(), []string{"validate", dir, "--json"}, &stdout, &stderr)
	var rep report
	if stdout.Len() > 0 {
		if err := json.Unmarshal(stdout.Bytes(), &rep); err != nil {
			t.Fatalf("validate output is not JSON: %v\n%s", err, stdout.String())
		}
	}
	return rep, code, stderr.String()
}

// TestValidateChecksABoundAgainstTheTrigger is section 5 of issue 7: a
// five-minute bound is rejected on an hourly cron, on manual and on
// every 10m, and accepted on every 30s and on on_arrival.
func TestValidateChecksABoundAgainstTheTrigger(t *testing.T) {
	cases := []struct {
		name     string
		trigger  string
		possible bool
	}{
		{"hourly cron", `{ cron: "0 * * * *" }`, false},
		{"manual", `manual`, false},
		{"every 10m", `{ every: 10m }`, false},
		{"every 30s", `{ every: 30s }`, true},
		{"on arrival", `on_arrival`, true},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			t.Chdir(t.TempDir())
			dir := freshnessProject(t, `storage: ./data
defaults:
  trigger: `+testCase.trigger+`
  freshness:
    error_after: 5m
pipelines:
  - name: raw
    sql: pipelines/ingest
`)
			rep, code, stderr := runValidate(t, dir)
			if testCase.possible {
				if code != 0 || !rep.OK {
					t.Fatalf("want the bound accepted on %s, got exit %d, errors %v\n%s", testCase.trigger, code, rep.Errors, stderr)
				}
				fresh := rep.Pipelines[0].Tables[0].Freshness
				if fresh == nil || fresh.ErrorAfter != "5m0s" {
					t.Fatalf("the report must carry the declaration, got %+v", fresh)
				}
				return
			}
			if code == 0 || rep.OK {
				t.Fatalf("want the bound rejected on %s, got exit %d", testCase.trigger, code)
			}
			if len(rep.Errors) == 0 || !strings.Contains(rep.Errors[0], "cannot be met") {
				t.Fatalf("want an unachievable-bound error, got %v", rep.Errors)
			}
		})
	}
}

// TestValidateDowngradesAnUnachievableBoundToAWarning checks the option
// the issue asks for: unachievable: warn keeps the declaration.
func TestValidateDowngradesAnUnachievableBoundToAWarning(t *testing.T) {
	t.Chdir(t.TempDir())
	dir := freshnessProject(t, `storage: ./data
defaults:
  trigger: { every: 10m }
  freshness:
    error_after: 5m
    unachievable: warn
pipelines:
  - name: raw
    sql: pipelines/ingest
`)
	rep, code, stderr := runValidate(t, dir)
	if code != 0 || !rep.OK {
		t.Fatalf("unachievable: warn must not fail validate, got exit %d, %v\n%s", code, rep.Errors, stderr)
	}
	if len(rep.Warnings) == 0 || !strings.Contains(rep.Warnings[0], "cannot be met") {
		t.Fatalf("want a warning, got %v", rep.Warnings)
	}
}

// TestValidateRejectsWarnAfterTheBreach checks that the bound levels are
// validated where they are written.
func TestValidateRejectsWarnAfterTheBreach(t *testing.T) {
	t.Chdir(t.TempDir())
	dir := freshnessProject(t, `storage: ./data
defaults:
  trigger: { every: 30s }
  freshness:
    warn_after: 10m
    error_after: 5m
pipelines:
  - name: raw
    sql: pipelines/ingest
`)
	var stdout, stderr bytes.Buffer
	if code := Main(t.Context(), []string{"validate", dir}, &stdout, &stderr); code == 0 {
		t.Fatalf("want validate to fail on warn_after > error_after\n%s", stdout.String())
	}
	if !strings.Contains(stderr.String(), "warn first") {
		t.Fatalf("want an error about the order of the levels, got %s", stderr.String())
	}
}

// TestValidateChecksPropagationAcrossPipelines is issue 7 item 12: a
// downstream bound shorter than its upstream's plus the downstream's own
// wait fails, and the message names both tables.
func TestValidateChecksPropagationAcrossPipelines(t *testing.T) {
	t.Chdir(t.TempDir())
	dir := freshnessProject(t, `storage: ./data
defaults:
  trigger: { every: 30s }
pipelines:
  - name: raw
    sql: pipelines/ingest
    freshness:
      error_after: 10m
  - name: report
    sql: pipelines/analytics/gold.sql
    freshness:
      error_after: 5m
`)
	rep, code, stderr := runValidate(t, dir)
	if code == 0 || rep.OK {
		t.Fatalf("want a propagation error, got exit %d\n%s", code, stderr)
	}
	found := false
	for _, message := range rep.Errors {
		if strings.Contains(message, "per_page") && strings.Contains(message, "views") && strings.Contains(message, "cannot be fresher") {
			found = true
		}
	}
	if !found {
		t.Fatalf("the error must name both tables, got %v", rep.Errors)
	}
}

// TestValidateAcceptsPropagationWithRoom checks that a downstream bound
// wide enough for its upstream plus its own wait passes.
func TestValidateAcceptsPropagationWithRoom(t *testing.T) {
	t.Chdir(t.TempDir())
	dir := freshnessProject(t, `storage: ./data
defaults:
  trigger: { every: 30s }
pipelines:
  - name: raw
    sql: pipelines/ingest
    freshness:
      error_after: 5m
  - name: report
    sql: pipelines/analytics/gold.sql
    freshness:
      error_after: 10m
`)
	rep, code, stderr := runValidate(t, dir)
	if code != 0 || !rep.OK {
		t.Fatalf("want the project accepted, got exit %d, %v\n%s", code, rep.Errors, stderr)
	}
}

// TestValidateReadsABoundFromTableProperties checks the SQL side of the
// declaration: TBLPROPERTIES says the same thing as stream.yaml.
func TestValidateReadsABoundFromTableProperties(t *testing.T) {
	t.Chdir(t.TempDir())
	dir := freshnessProject(t, `storage: ./data
defaults:
  trigger: { every: 10m }
pipelines:
  - name: raw
    sql: pipelines/ingest
`)
	sql := `CREATE OR REFRESH STREAMING TABLE views
TBLPROPERTIES ('freshness.error_after' = '5m', 'freshness.warn_after' = '2m')
AS SELECT * FROM STREAM read_files('landing/', format => 'json');`
	if err := os.WriteFile(filepath.Join(dir, "pipelines", "ingest", "bronze.sql"), []byte(sql), 0o644); err != nil {
		t.Fatal(err)
	}
	rep, code, stderr := runValidate(t, dir)
	if code == 0 || rep.OK {
		t.Fatalf("want the SQL bound checked against every 10m, got exit %d\n%s", code, stderr)
	}
	if len(rep.Errors) == 0 || !strings.Contains(rep.Errors[0], "cannot be met") {
		t.Fatalf("want an unachievable-bound error, got %v", rep.Errors)
	}
}

// TestValidateReadsABoundFromTheContract checks that a contract's bound is
// held to the trigger too, and that it outranks a table property that the
// trigger could meet.
func TestValidateReadsABoundFromTheContract(t *testing.T) {
	t.Chdir(t.TempDir())
	dir := freshnessProject(t, `storage: ./data
defaults:
  trigger: { every: 10m }
pipelines:
  - name: raw
    sql: pipelines/ingest
`)
	sql := `CREATE OR REFRESH STREAMING TABLE views
CONTRACT (user_id BIGINT, page STRING, FRESHNESS (error_after = '5m'))
TBLPROPERTIES ('freshness.error_after' = '1h')
AS SELECT * FROM STREAM read_files('landing/', format => 'json');`
	if err := os.WriteFile(filepath.Join(dir, "pipelines", "ingest", "bronze.sql"), []byte(sql), 0o644); err != nil {
		t.Fatal(err)
	}
	rep, code, stderr := runValidate(t, dir)
	if code == 0 || rep.OK {
		t.Fatalf("want the contract's bound checked against every 10m, got exit %d\n%s", code, stderr)
	}
	if len(rep.Errors) == 0 || !strings.Contains(rep.Errors[0], "cannot be met") {
		t.Fatalf("want an unachievable-bound error, got %v", rep.Errors)
	}
}

// TestValidateIgnoresAProjectWithNoDeclaration proves the no-cost rule at
// plan time: a project that declares nothing gets no freshness report,
// no warning and no error.
func TestValidateIgnoresAProjectWithNoDeclaration(t *testing.T) {
	t.Chdir(t.TempDir())
	dir := freshnessProject(t, `storage: ./data
defaults:
  trigger: manual
pipelines:
  - name: raw
    sql: pipelines/ingest
`)
	rep, code, stderr := runValidate(t, dir)
	if code != 0 || !rep.OK {
		t.Fatalf("a project with no declaration must still validate, got exit %d\n%s", code, stderr)
	}
	if len(rep.Warnings) != 0 {
		t.Fatalf("want no warnings, got %v", rep.Warnings)
	}
	for _, pipeline := range rep.Pipelines {
		for _, table := range pipeline.Tables {
			if table.Freshness != nil {
				t.Fatalf("table %s got a freshness report without a declaration", table.Name)
			}
		}
	}
}

// TestValidateChecksAModeInsteadOfTheTrigger checks that a declared mode
// takes the triggering over: eager meets a bound that the pipeline's own
// manual trigger never could.
func TestValidateChecksAModeInsteadOfTheTrigger(t *testing.T) {
	t.Chdir(t.TempDir())
	dir := freshnessProject(t, `storage: ./data
defaults:
  trigger: manual
pipelines:
  - name: raw
    sql: pipelines/ingest
    freshness:
      error_after: 5m
      mode: eager
`)
	rep, code, stderr := runValidate(t, dir)
	if code != 0 || !rep.OK {
		t.Fatalf("eager mode must meet a 5m bound, got exit %d, %v\n%s", code, rep.Errors, stderr)
	}
	fresh := rep.Pipelines[0].Tables[0].Freshness
	if fresh == nil || fresh.Mode != "eager" || !strings.Contains(fresh.Trigger, "eager") {
		t.Fatalf("the report must show the mode's trigger, got %+v", fresh)
	}
}

func TestServeRejectsUnachievableFreshnessBeforeWriting(t *testing.T) {
	t.Chdir(t.TempDir())
	dir := freshnessProject(t, `storage: ./data
checkpoints: ./state
pipelines:
  - name: shop
    sql: pipelines/ingest
    trigger: { every: 1h }
    freshness: { warn_after: 1s, error_after: 2s }
`)
	rep, code, stderr := runValidate(t, dir)
	if code != 1 || len(rep.Errors) != 1 || !strings.Contains(rep.Errors[0], "error_after 2s cannot be met") {
		t.Fatalf("validate exit %d, errors %v, stderr %s", code, rep.Errors, stderr)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	var output, problems syncBuffer
	code = Main(ctx, []string{"serve", dir, "--addr", "127.0.0.1:0"}, &output, &problems)
	if code != 1 || !strings.Contains(problems.String(), rep.Errors[0]) {
		t.Errorf("serve exit %d, want the validation error %q, got %s", code, rep.Errors[0], &problems)
	}
	for _, name := range []string{"data", "state"} {
		if _, err := os.Stat(filepath.Join(dir, name)); !os.IsNotExist(err) {
			t.Errorf("expected no %s before refusal, stat returned %v", name, err)
		}
	}
}

func TestServeStartsWithExplicitFreshnessWarning(t *testing.T) {
	dir := settingsProject(t, `pipelines:
  - name: shop
    sql: shop
    trigger: { every: 1h }
    freshness: { error_after: 2s, unachievable: warn }
`, map[string]string{"shop": copyOf("orders")})
	land(t, dir, "orders.json", `{"id":1}`)
	serveUntil(t, dir, "first update with the declared bound", func(snapshot observe.Pipeline) bool {
		return len(snapshot.Freshness) == 1 && snapshot.Freshness[0].ErrorAfterSeconds == 2 && rowCount(t, dir, "orders") == 1
	}, "shop")
}

func TestValidateUsesTheModeOfAnotherTableInThePipeline(t *testing.T) {
	dir := settingsProject(t, `pipelines:
  - name: shop
    sql: shop
    trigger: manual
    freshness: { mode: eager }
`, map[string]string{"shop": `CREATE STREAMING TABLE orders
TBLPROPERTIES ('freshness.error_after' = '1m')
AS SELECT * FROM STREAM read_files('landing/', format => 'json');
CREATE STREAMING TABLE refunds
TBLPROPERTIES ('freshness.mode' = 'deferred', 'freshness.every' = '1h')
AS SELECT * FROM STREAM read_files('returns/', format => 'json');`})
	land(t, dir, "orders.json", `{"id":1}`)
	write(t, filepath.Join(dir, "returns", "refunds.json"), "{\"id\":1}\n")
	rep, code, stderr := runValidate(t, dir)
	if code != 1 || len(rep.Errors) != 1 || !strings.Contains(rep.Errors[0], "orders") {
		t.Fatalf("want rejection of the orders bound, got %v, %s", rep.Errors, stderr)
	}
	for _, table := range rep.Pipelines[0].Tables {
		if table.Freshness == nil || table.Freshness.Mode != "deferred" || table.Freshness.WorstWait != "1h0m0s" {
			t.Fatalf("%s has the wrong effective schedule: %+v", table.Name, table.Freshness)
		}
	}
}

func TestFreshnessDoesNotTreatAFileSourceAsAnUpstreamTable(t *testing.T) {
	dir := settingsProject(t, `defaults: { trigger: { every: 1s }, freshness: { error_after: 1m } }
pipelines:
  - { name: raw, sql: raw }
  - { name: other, sql: other }
`, map[string]string{"raw": copyOf("views"), "other": copyOf("views_files")})
	land(t, dir, "input.json", `{"id":1}`)
	rep, code, stderr := runValidate(t, dir)
	if code != 0 || !rep.OK {
		t.Fatalf("independent tables should validate, got %v, %s", rep.Errors, stderr)
	}
	cfg, err := config.ForService(dir)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := server.FromConfig(cfg); err != nil {
		t.Fatal(err)
	}
}
