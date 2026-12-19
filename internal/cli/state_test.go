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
