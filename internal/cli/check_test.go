package cli

import (
	"bytes"
	"encoding/json"
	"path/filepath"
	"strings"
	"testing"

	"github.com/uhstray-io/stream/observe"
)

// gatedProject writes a pipeline whose table has a range gate with two
// levels, and a landing folder with one row out of range in three.
func gatedProject(t *testing.T, rule string) string {
	t.Helper()
	dir := t.TempDir()
	write(t, filepath.Join(dir, "pipelines", "shop", "orders.sql"),
		"CREATE OR REFRESH STREAMING TABLE orders (\n"+
			"  CONSTRAINT amounts GATE ("+rule+") WARN AT 1 ERROR AT 0.5 THEN FAIL UPDATE\n"+
			") AS SELECT id, amount FROM STREAM read_files('landing/', format => 'json');\n")
	write(t, filepath.Join(dir, "landing", "a.json"), `{"id": 1, "amount": 5}`+"\n"+`{"id": 2, "amount": 50}`+"\n"+`{"id": 3, "amount": 500}`+"\n")
	return dir
}

// runMain runs the command line and returns its exit code and output.
func runMain(t *testing.T, args ...string) (int, string) {
	t.Helper()
	var out bytes.Buffer
	code := Main(t.Context(), args, &out, &out)
	return code, out.String()
}

// TestRunFailOn proves --fail-on: a run whose gate warned succeeds, and
// fails with --fail-on warn, though the update committed.
func TestRunFailOn(t *testing.T) {
	dir := gatedProject(t, "range(amount, 0, 100)")
	code, out := runMain(t, "run", dir, "--once")
	if code != 0 || !strings.Contains(out, "gate amounts: warn, 1 of 3 failing") {
		t.Fatalf("run = %d, want 0 and the warning:\n%s", code, out)
	}
	write(t, filepath.Join(dir, "landing", "b.json"), `{"id": 4, "amount": 6}`+"\n")
	code, out = runMain(t, "run", dir, "--once", "--fail-on", "warn")
	if code != 1 || !strings.Contains(out, "gates failed: 1 gate reached warn or worse in this run: amounts") {
		t.Fatalf("run --fail-on warn = %d, want 1:\n%s", code, out)
	}
	if code, out := runMain(t, "run", dir, "--once", "--fail-on", "fatal"); code != 2 {
		t.Errorf("--fail-on fatal = %d, want a usage error:\n%s", code, out)
	}
}

// TestRunPrintsTheFailure proves a failed update prints where it failed:
// the table, the gate, the SQL as it ran and the plan.
func TestRunPrintsTheFailure(t *testing.T) {
	dir := gatedProject(t, "range(amount, 0, 10)")
	code, out := runMain(t, "run", dir, "--once")
	if code != 1 {
		t.Fatalf("run = %d, want 1:\n%s", code, out)
	}
	for _, want := range []string{
		"failure: shop, update 1",
		"where     table orders (pipelines/shop/orders.sql:1)",
		"operator  gate amounts",
		"SQL, as it ran: pipelines/shop/orders.sql",
		"CONSTRAINT amounts GATE (range(amount, 0, 10)) WARN AT 1 ERROR AT 0.5 THEN FAIL UPDATE",
		"plan:",
		"└─ project  [id, amount]",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("the output does not say %q:\n%s", want, out)
		}
	}
}

// TestCheckCommand proves `stream check`: it measures the stored table
// with the rule as it is now, exits 1 at the --fail-on level and 0 below
// it, and prints JSON.
func TestCheckCommand(t *testing.T) {
	dir := gatedProject(t, "range(amount, 0, 1000)")
	if code, out := runMain(t, "run", dir, "--once"); code != 0 {
		t.Fatalf("run = %d:\n%s", code, out)
	}
	if code, out := runMain(t, "check", dir); code != 0 || !strings.Contains(out, "1 passed") {
		t.Fatalf("check = %d, want 0 and a pass:\n%s", code, out)
	}

	// A stricter rule, checked against the stored rows without a run.
	write(t, filepath.Join(dir, "pipelines", "shop", "orders.sql"),
		"CREATE OR REFRESH STREAMING TABLE orders (\n"+
			"  CONSTRAINT amounts GATE (range(amount, 0, 10)) WARN AT 1 ERROR AT 0.5 THEN FAIL UPDATE\n"+
			") AS SELECT id, amount FROM STREAM read_files('landing/', format => 'json');\n")
	code, out := runMain(t, "check", dir)
	if code != 1 || !strings.Contains(out, "2 of 3 failing") || !strings.Contains(out, "check failed: 1 gate reached error or worse") {
		t.Fatalf("check = %d, want 1 and the error level:\n%s", code, out)
	}
	if code, out := runMain(t, "check", dir, "--fail-on", "critical"); code != 0 {
		t.Errorf("check --fail-on critical = %d, want 0:\n%s", code, out)
	}
	code, out = runMain(t, "check", dir, "--json", "--fail-on", "none", "--table", "orders")
	var runs []observe.CheckRun
	if err := json.Unmarshal([]byte(out), &runs); err != nil || code != 0 {
		t.Fatalf("check --json = %d, %v:\n%s", code, err, out)
	}
	if len(runs) != 1 || runs[0].Summary.Error != 1 || runs[0].Tables[0].Rows != 3 {
		t.Errorf("runs %+v", runs)
	}
	if code, out := runMain(t, "check", dir, "--table", "nope"); code != 2 {
		t.Errorf("check --table nope = %d, want 2:\n%s", code, out)
	}
}
