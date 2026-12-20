package cli

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"

	"github.com/uhstray-io/stream/plan"
)

const stateQueries = `CREATE STREAMING TABLE orders AS SELECT * FROM STREAM read_files('landing/', format => 'json');
CREATE MATERIALIZED VIEW per_region AS SELECT region, count(*) AS n FROM orders GROUP BY region;
CREATE MATERIALIZED VIEW joined AS SELECT a.id, b.region FROM orders a JOIN orders b ON a.id = b.id;
`

// validate lists the operators that keep state, and warns about state
// that grows with every input row unless the table says how large it is.
func TestValidateWarnsAboutGrowingState(t *testing.T) {
	dir := settingsProject(t, "pipelines: [{ name: shop, sql: shop }]\n", map[string]string{"shop": stateQueries})
	land(t, dir, "1.json", `{"id":1,"region":"us"}`)

	out := runCLI(t, "validate", dir)
	for _, want := range []string{
		"state     aggregate GROUP BY region: keeps one running value per aggregate in each group\n",
		"state     join orders INNER JOIN orders: keeps every row of both inputs (grows with every input row)",
		"warning: pipeline shop: table joined keeps state in memory that grows with every input row",
		"TBLPROPERTIES ('state.expected_rows' = '<rows>')",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("validate output lacks %q:\n%s", want, out)
		}
	}
	if strings.Contains(out, "table per_region keeps state") {
		t.Errorf("a GROUP BY with running values got a warning:\n%s", out)
	}

	var rep report
	if err := json.Unmarshal([]byte(runCLI(t, "validate", dir, "--json")), &rep); err != nil {
		t.Fatal(err)
	}
	if len(rep.Warnings) != 1 || !strings.Contains(rep.Warnings[0], "table joined") {
		t.Errorf("JSON warnings %q, want one about joined", rep.Warnings)
	}

	// Saying how large the state is accepts it.
	write(t, dir+"/shop/shop.sql", strings.Replace(stateQueries, "CREATE MATERIALIZED VIEW joined AS",
		"CREATE MATERIALIZED VIEW joined TBLPROPERTIES ('state.expected_rows' = '5000') AS", 1))
	out = runCLI(t, "validate", dir)
	if strings.Contains(out, "warning:") || !strings.Contains(out, "expected at most 5000 rows") {
		t.Errorf("validate after state.expected_rows:\n%s", out)
	}
}

// A property the engine reads must have a value it understands.
func TestValidateRejectsBadPropertyValues(t *testing.T) {
	for property, value := range map[string]string{plan.ExpectedRowsProperty: "lots", plan.ResetAllowedProperty: "maybe"} {
		dir := settingsProject(t, "pipelines: [{ name: shop, sql: shop }]\n", map[string]string{"shop": "CREATE STREAMING TABLE orders TBLPROPERTIES ('" +
			property + "' = '" + value + "') AS SELECT * FROM STREAM read_files('landing/', format => 'json');\n"})
		land(t, dir, "1.json", `{"id":1}`)
		var stdout, stderr bytes.Buffer
		if code := Main(t.Context(), []string{"validate", dir}, &stdout, &stderr); code != 1 ||
			!strings.Contains(stdout.String()+stderr.String(), property) {
			t.Errorf("validate with %s = %s exited %d:\n%s%s", property, value, code, &stdout, &stderr)
		}
	}
}

// A table with pipelines.reset.allowed = false keeps its rows through
// `stream run --full-refresh`, which fails and says why.
func TestRunRefusesToResetAProtectedTable(t *testing.T) {
	dir := settingsProject(t, "pipelines: [{ name: shop, sql: shop }]\n", map[string]string{"shop": "CREATE STREAMING TABLE history " +
		"TBLPROPERTIES ('pipelines.reset.allowed' = 'false') AS SELECT * FROM STREAM read_files('landing/', format => 'json');\n"})
	land(t, dir, "1.json", `{"id":1}`, `{"id":2}`)
	runCLI(t, "run", dir, "--once")
	var stdout, stderr syncBuffer
	if code := Main(t.Context(), []string{"run", dir, "--once", "--full-refresh", "all"}, &stdout, &stderr); code == 0 ||
		!strings.Contains(stderr.String(), "table history sets pipelines.reset.allowed = false") {
		t.Errorf("run --full-refresh exited %d, stderr:\n%s", code, &stderr)
	}
	if got := rowCount(t, dir, "history"); got != 2 {
		t.Errorf("history has %d rows after the refused refresh, want 2", got)
	}
}

const watermarkQueries = `CREATE STREAMING TABLE clicks (
  WATERMARK FOR ts AS ts - INTERVAL '10' MINUTE
) AS SELECT CAST(ts AS TIMESTAMP) AS ts, page FROM STREAM read_files('landing/', format => 'json');
CREATE MATERIALIZED VIEW per_hour AS
  SELECT date_trunc('hour', ts) AS hour, page, count(*) AS n FROM clicks GROUP BY 1, 2;
CREATE MATERIALIZED VIEW pages AS SELECT DISTINCT page FROM clicks;
`

// validate says which state a watermark bounds, and warns only about the
// rest; a run drops the rows that come too late.
func TestValidateShowsWatermarkBounds(t *testing.T) {
	dir := settingsProject(t, "pipelines: [{ name: web, sql: web }]\n", map[string]string{"web": watermarkQueries})
	land(t, dir, "1.json", `{"ts":"2026-12-01T10:30:00Z","page":"a"}`, `{"ts":"2026-12-01T11:30:00Z","page":"b"}`)

	out := runCLI(t, "validate", dir)
	for _, want := range []string{
		"state     aggregate GROUP BY hour, page: keeps one running value per aggregate in each group (bounded by the watermark on clicks.ts)",
		"state     distinct SELECT DISTINCT over clicks: keeps every distinct row of its input (grows with every input row)",
		"warning: pipeline web: table pages keeps state in memory that grows with every input row",
		"Declare a WATERMARK on the streaming table it reads",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("validate output lacks %q:\n%s", want, out)
		}
	}
	if strings.Contains(out, "table per_hour keeps state") {
		t.Errorf("state bounded by a watermark got a warning:\n%s", out)
	}

	runCLI(t, "run", dir, "--once")
	land(t, dir, "2.json", `{"ts":"2026-12-01T09:00:00Z","page":"late"}`, `{"ts":"2026-12-01T11:25:00Z","page":"c"}`)
	runCLI(t, "run", dir, "--once")
	if got := rowCount(t, dir, "clicks"); got != 3 {
		t.Errorf("clicks has %d rows, want 3: the row an hour and a half behind is late", got)
	}
}

// validate says which state a time to live bounds, and gives it no warning.
func TestValidateShowsStateTTL(t *testing.T) {
	queries := strings.Replace(watermarkQueries, "CREATE MATERIALIZED VIEW pages AS",
		"CREATE MATERIALIZED VIEW pages TBLPROPERTIES ('pipelines.state.ttl' = '2 hours') AS", 1)
	dir := settingsProject(t, "pipelines: [{ name: web, sql: web }]\n", map[string]string{"web": queries})
	land(t, dir, "1.json", `{"ts":"2026-12-01T10:30:00Z","page":"a"}`, `{"ts":"2026-12-01T11:30:00Z","page":"b"}`)

	out := runCLI(t, "validate", dir)
	want := "state     distinct SELECT DISTINCT over clicks: keeps every distinct row of its input " +
		"(bounded by a time to live of INTERVAL '2' HOUR of event time, on the watermark of clicks.ts)"
	if !strings.Contains(out, want) {
		t.Errorf("validate output lacks %q:\n%s", want, out)
	}
	if strings.Contains(out, "table pages keeps state") {
		t.Errorf("state bounded by a time to live got a warning:\n%s", out)
	}
	runCLI(t, "run", dir, "--once")
	if got := rowCount(t, dir, "pages"); got != 2 {
		t.Errorf("pages has %d rows, want 2", got)
	}
}

// An AUTO CDC table with a time to live forgets its deleted keys; validate
// says so.
func TestValidateShowsTombstoneTTL(t *testing.T) {
	queries := `CREATE STREAMING TABLE changes (
  WATERMARK FOR received AS received - INTERVAL '1' MINUTE
) AS SELECT CAST(received AS TIMESTAMP) AS received, id, version, op FROM STREAM read_files('landing/', format => 'json');
CREATE OR REFRESH STREAMING TABLE users TBLPROPERTIES ('pipelines.state.ttl' = '7 days');
CREATE FLOW users_cdc AS AUTO CDC INTO users
FROM STREAM changes
KEYS (id)
APPLY AS DELETE WHEN op = 'D'
SEQUENCE BY version
STORED AS SCD TYPE 1;
`
	dir := settingsProject(t, "pipelines: [{ name: crm, sql: crm }]\n", map[string]string{"crm": queries})
	land(t, dir, "1.json", `{"received":"2026-12-01T10:30:00Z","id":1,"version":1,"op":"U"}`,
		`{"received":"2026-12-01T10:31:00Z","id":2,"version":1,"op":"U"}`)
	out := runCLI(t, "validate", dir)
	want := "(a deleted key is forgotten after INTERVAL '7' DAY of event time, on the watermark of changes.received)"
	if !strings.Contains(out, want) {
		t.Errorf("validate output lacks %q:\n%s", want, out)
	}
	runCLI(t, "run", dir, "--once")
	if got := rowCount(t, dir, "users"); got != 2 {
		t.Errorf("users has %d rows, want 2", got)
	}
}

// validate in a pipeline that reads another pipeline's watermarked table
// says the watermark bounds its state and where it is declared, before
// either pipeline has run.
func TestValidateShowsAWatermarkOfAnotherPipeline(t *testing.T) {
	dir := settingsProject(t, "pipelines: [{ name: web, sql: web }, { name: reports, sql: reports }]\n", map[string]string{
		"web": `CREATE STREAMING TABLE clicks (
  WATERMARK FOR ts AS ts - INTERVAL '10' MINUTE
) AS SELECT CAST(ts AS TIMESTAMP) AS ts, page FROM STREAM read_files('landing/', format => 'json');
`,
		"reports": `CREATE MATERIALIZED VIEW per_hour AS
  SELECT date_trunc('hour', ts) AS hour, page, count(*) AS n FROM clicks GROUP BY 1, 2;
CREATE MATERIALIZED VIEW per_minute AS SELECT DISTINCT date_trunc('minute', ts) AS minute, page FROM clicks;
`})
	land(t, dir, "1.json", `{"ts":"2026-12-01T10:30:00Z","page":"a"}`)

	out := runCLI(t, "validate", dir)
	for _, want := range []string{
		"watermark clicks.ts (declared on this table)",
		"watermark web.clicks.ts (declared on clicks.ts by pipeline web; read with each version of that table (source clicks))",
		"(bounded by the watermark on web.clicks.ts)",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("validate output lacks %q:\n%s", want, out)
		}
	}
	if strings.Contains(out, "table per_minute keeps state") {
		t.Errorf("state bounded by another pipeline's watermark got a warning:\n%s", out)
	}
}
