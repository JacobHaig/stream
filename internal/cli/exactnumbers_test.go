package cli

import (
	"bytes"
	"path/filepath"
	"strings"
	"testing"
)

// exactProject writes a project whose view sums the current rows of an
// AUTO CDC table, as in the reproduction of the direction review
// (plans/development/2026-12-17-direction-review.md, blocker 1).
func exactProject(t *testing.T, view string) string {
	t.Helper()
	dir := t.TempDir()
	write(t, filepath.Join(dir, "shop", "shop.sql"),
		"CREATE STREAMING TABLE accounts;\n"+
			"CREATE FLOW changes AS AUTO CDC INTO accounts\n"+
			"  FROM STREAM read_files('landing/', format => 'json')\n"+
			"  KEYS (id) SEQUENCE BY seq STORED AS SCD TYPE 1;\n"+
			view+"\n")
	t.Chdir(dir)
	return dir
}

// runStream runs one stream command and returns its exit code and output.
func runStream(t *testing.T, args ...string) (int, string) {
	t.Helper()
	var stdout, stderr bytes.Buffer
	code := Main(t.Context(), args, &stdout, &stderr)
	return code, stdout.String() + stderr.String()
}

// TestSQLSumAfterUpdateIsExact: an update in an AUTO CDC table takes the
// old amount out of a sum and an average exactly, so the incremental view
// shows what a full refresh shows.
func TestSQLSumAfterUpdateIsExact(t *testing.T) {
	dir := exactProject(t, "CREATE MATERIALIZED VIEW totals AS SELECT sum(amt) AS total, avg(amt) AS mean FROM accounts;")
	write(t, filepath.Join(dir, "landing", "a.jsonl"),
		`{"id":3,"seq":1,"amt":10000000000000000}`+"\n"+`{"id":4,"seq":1,"amt":1.25}`+"\n")
	runCLI(t, "run", dir, "--once")
	write(t, filepath.Join(dir, "landing", "b.jsonl"), `{"id":3,"seq":2,"amt":0.5}`+"\n")
	runCLI(t, "run", dir, "--once")
	incremental := shownRows(runCLI(t, "show", "totals", "--dir", dir))
	for _, want := range []string{"1.75", "0.875"} {
		if !strings.Contains(incremental, want) {
			t.Errorf("after the update the view does not show %s:\n%s", want, incremental)
		}
	}
	runCLI(t, "run", dir, "--once", "--full-refresh", "all")
	if refreshed := shownRows(runCLI(t, "show", "totals", "--dir", dir)); refreshed != incremental {
		t.Errorf("the incremental view differs from a full refresh:\n%s\nfull refresh:\n%s", incremental, refreshed)
	}
}

// shownRows drops the first line of stream show, which names the version.
func shownRows(shown string) string {
	_, rows, _ := strings.Cut(shown, "\n")
	return rows
}

// TestSQLBigintSumOverflowFails: a BIGINT sum that does not fit fails the
// run and names the aggregate. It never wraps to a wrong total.
func TestSQLBigintSumOverflowFails(t *testing.T) {
	dir := exactProject(t, "CREATE MATERIALIZED VIEW totals AS SELECT sum(amt) AS total FROM accounts;")
	write(t, filepath.Join(dir, "landing", "a.jsonl"),
		`{"id":1,"seq":1,"amt":9000000000000000000}`+"\n"+`{"id":2,"seq":1,"amt":9000000000000000000}`+"\n")
	code, out := runStream(t, "run", dir, "--once")
	if code == 0 || strings.Contains(out, "-446744073709551616") {
		t.Fatalf("an overflowing sum did not fail the run (exit %d):\n%s", code, out)
	}
	if !strings.Contains(out, "sum(amt)") || !strings.Contains(out, "18000000000000000000") {
		t.Errorf("the error does not name the sum and its value:\n%s", out)
	}
}

// TestSQLBigintArithmeticOverflowFails: integer +, - and * that leave the
// range of BIGINT fail the run with a message that names the expression.
func TestSQLBigintArithmeticOverflowFails(t *testing.T) {
	for _, expr := range []string{"amt + amt", "amt * 3", "-amt - amt", "-(amt - amt - amt - 1 - amt)"} {
		t.Run(expr, func(t *testing.T) {
			dir := exactProject(t, "CREATE MATERIALIZED VIEW twice AS SELECT id, "+expr+" AS big FROM accounts;")
			write(t, filepath.Join(dir, "landing", "a.jsonl"), `{"id":1,"seq":1,"amt":9000000000000000000}`+"\n")
			code, out := runStream(t, "run", dir, "--once")
			if code == 0 {
				t.Fatalf("an overflowing %s did not fail the run:\n%s", expr, out)
			}
			if !strings.Contains(out, "out of range") {
				t.Errorf("the error does not say the number is out of range:\n%s", out)
			}
		})
	}
}
