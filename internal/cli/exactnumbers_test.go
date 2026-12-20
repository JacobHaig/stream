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

// TestSQLDecimalMoneyIsExact: amounts cast to DECIMAL sum and average
// exactly through updates, show every digit of their scale, are strings in
// JSON, and match a full refresh.
func TestSQLDecimalMoneyIsExact(t *testing.T) {
	dir := exactProject(t, "CREATE MATERIALIZED VIEW totals AS SELECT team, sum(CAST(amt AS DECIMAL(16, 2))) AS total,\n"+
		"  avg(CAST(amt AS DECIMAL(16, 2))) AS mean, sum(CAST(amt AS DECIMAL(16, 2)) * 1.10) AS taxed FROM accounts GROUP BY team;")
	write(t, filepath.Join(dir, "landing", "a.jsonl"),
		`{"id":1,"seq":1,"team":"a","amt":"0.10"}`+"\n"+`{"id":2,"seq":1,"team":"a","amt":"0.20"}`+"\n"+
			`{"id":3,"seq":1,"team":"b","amt":"10000000000.01"}`+"\n"+`{"id":4,"seq":1,"team":"b","amt":"1.25"}`+"\n")
	runCLI(t, "run", dir, "--once")
	write(t, filepath.Join(dir, "landing", "b.jsonl"),
		`{"id":1,"seq":2,"team":"a","amt":"0.15"}`+"\n"+`{"id":3,"seq":2,"team":"b","amt":"0.5"}`+"\n")
	runCLI(t, "run", dir, "--once")
	shown := runCLI(t, "show", "totals", "--dir", dir, "--json")
	for _, want := range []string{`"0.35"`, `"0.175000"`, `"0.3850"`, `"1.75"`, `"0.875000"`, `"1.9250"`} {
		if !strings.Contains(shown, want) {
			t.Errorf("the view does not show %s:\n%s", want, shown)
		}
	}
	schema := runCLI(t, "show", "totals", "--dir", dir, "--schema")
	for _, want := range []string{"decimal(26,2)", "decimal(20,6)", "decimal(30,4)"} {
		if !strings.Contains(schema, want) {
			t.Errorf("the schema does not show %s:\n%s", want, schema)
		}
	}
	incremental := shownRows(runCLI(t, "show", "totals", "--dir", dir))
	runCLI(t, "run", dir, "--once", "--full-refresh", "all")
	if refreshed := shownRows(runCLI(t, "show", "totals", "--dir", dir)); refreshed != incremental {
		t.Errorf("the incremental view differs from a full refresh:\n%s\nfull refresh:\n%s", incremental, refreshed)
	}
}

// TestSQLDecimalOverflowFails: an amount too large for its DECIMAL fails
// the run and names the cast. It never becomes NULL or wraps.
func TestSQLDecimalOverflowFails(t *testing.T) {
	dir := exactProject(t, "CREATE MATERIALIZED VIEW totals AS SELECT sum(CAST(amt AS DECIMAL(4, 2))) AS total FROM accounts;")
	write(t, filepath.Join(dir, "landing", "a.jsonl"), `{"id":1,"seq":1,"amt":"123.45"}`+"\n")
	code, out := runStream(t, "run", dir, "--once")
	if code == 0 || !strings.Contains(out, "out of range") || !strings.Contains(out, "DECIMAL(4,2)") {
		t.Fatalf("an amount too large for DECIMAL(4, 2) did not fail the run (exit %d):\n%s", code, out)
	}
}

// TestSQLDeclaredDecimalColumn: a declared DECIMAL column is a decimal in
// the stored table, and a later change of its type is refused until a full
// refresh.
func TestSQLDeclaredDecimalColumn(t *testing.T) {
	dir := t.TempDir()
	sql := func(columnType string) {
		write(t, filepath.Join(dir, "shop", "shop.sql"),
			"CREATE STREAMING TABLE payments (id BIGINT, amount "+columnType+") AS\n"+
				"SELECT * FROM STREAM read_files('landing/', format => 'json');\n")
	}
	sql("DECIMAL(10, 2)")
	t.Chdir(dir)
	write(t, filepath.Join(dir, "landing", "a.jsonl"), `{"id":1,"amount":"12.5"}`+"\n"+`{"id":2,"amount":"0.1"}`+"\n")
	runCLI(t, "run", dir, "--once")
	if schema := runCLI(t, "show", "payments", "--dir", dir, "--schema"); !strings.Contains(schema, "decimal(10,2)") {
		t.Errorf("the declared column is not stored as decimal(10,2):\n%s", schema)
	}
	if shown := runCLI(t, "show", "payments", "--dir", dir); !strings.Contains(shown, "12.50") || !strings.Contains(shown, "0.10") {
		t.Errorf("the amounts are not shown with two places:\n%s", shown)
	}
	sql("DECIMAL(12, 3)")
	write(t, filepath.Join(dir, "landing", "b.jsonl"), `{"id":3,"amount":"1"}`+"\n")
	code, out := runStream(t, "run", dir, "--once")
	if code == 0 {
		t.Fatalf("the stored decimal(10,2) column took decimal(12,3) values:\n%s", out)
	}
	if !strings.Contains(out, "decimal(10,2)") || !strings.Contains(strings.ToLower(out), "full refresh") {
		t.Errorf("the refusal does not name the types and the way out:\n%s", out)
	}
}

// TestSQLFloatIsRefused: FLOAT and REAL are refused with a hint, because
// dialects disagree on their size.
func TestSQLFloatIsRefused(t *testing.T) {
	for _, typeName := range []string{"FLOAT", "REAL"} {
		dir := exactProject(t, "CREATE MATERIALIZED VIEW totals AS SELECT CAST(amt AS "+typeName+") AS amount FROM accounts;")
		code, out := runStream(t, "validate", dir)
		if code == 0 || !strings.Contains(out, "FLOAT") || !strings.Contains(out, "DOUBLE") {
			t.Errorf("CAST(... AS %s) was not refused with a hint to write DOUBLE (exit %d):\n%s", typeName, code, out)
		}
	}
}

// TestDeclaredDecimalsAreReadExactly: a column declared DECIMAL that the
// query takes straight from read_files is read from the digits in the
// file. Through a DOUBLE, 1234567890123456789.25 would come out as
// 1234567890123456768.00, and the sum would be wrong too.
func TestDeclaredDecimalsAreReadExactly(t *testing.T) {
	for _, source := range []struct{ format, name, content string }{
		{"json", "a.jsonl", `{"id":1,"amount":1234567890123456789.25}` + "\n" + `{"id":2,"amount":"0.10"}` + "\n"},
		{"csv", "a.csv", "id,amount\n1,1234567890123456789.25\n2,0.10\n"},
	} {
		t.Run(source.format, func(t *testing.T) {
			dir := t.TempDir()
			write(t, filepath.Join(dir, "shop", "shop.sql"),
				"CREATE STREAMING TABLE payments (id BIGINT, amount DECIMAL(30, 2)) AS\n"+
					"  SELECT * FROM STREAM read_files('landing/', format => '"+source.format+"');\n"+
					"CREATE MATERIALIZED VIEW totals AS SELECT sum(amount) AS total FROM payments;\n")
			t.Chdir(dir)
			write(t, filepath.Join(dir, "landing", source.name), source.content)
			runCLI(t, "run", dir, "--once")
			payments := runCLI(t, "show", "payments", "--dir", dir)
			if !strings.Contains(payments, "1234567890123456789.25") || !strings.Contains(payments, "0.10") {
				t.Errorf("the amounts are not exact:\n%s", payments)
			}
			if totals := runCLI(t, "show", "totals", "--dir", dir); !strings.Contains(totals, "1234567890123456789.35") {
				t.Errorf("the total is not exact:\n%s", totals)
			}
		})
	}
}

// TestSQLVarianceAfterUpdateIsExact: VAR and STDDEV keep exact sums of the
// values and of their squares, so an update takes the old value out
// exactly. Running floats would have lost 1.25 next to 1e16 for good.
func TestSQLVarianceAfterUpdateIsExact(t *testing.T) {
	dir := exactProject(t, "CREATE MATERIALIZED VIEW spread AS SELECT var_samp(amt) AS v, variance(amt) AS v2, "+
		"var_pop(amt) AS vp, stddev_pop(amt) AS sp, stddev(amt) AS ss, std(amt) AS ss2 FROM accounts;")
	write(t, filepath.Join(dir, "landing", "a.jsonl"),
		`{"id":3,"seq":1,"amt":10000000000000000}`+"\n"+`{"id":4,"seq":1,"amt":1.25}`+"\n")
	runCLI(t, "run", dir, "--once")
	write(t, filepath.Join(dir, "landing", "b.jsonl"), `{"id":3,"seq":2,"amt":0.5}`+"\n")
	runCLI(t, "run", dir, "--once")
	incremental := shownRows(runCLI(t, "show", "spread", "--dir", dir))
	// Of 0.5 and 1.25: the mean is 0.875, each is 0.375 from it.
	for _, want := range []string{"0.28125", "0.140625", "0.375", "0.5303300858899106"} {
		if !strings.Contains(incremental, want) {
			t.Errorf("after the update the view does not show %s:\n%s", want, incremental)
		}
	}
	runCLI(t, "run", dir, "--once", "--full-refresh", "all")
	if refreshed := shownRows(runCLI(t, "show", "spread", "--dir", dir)); refreshed != incremental {
		t.Errorf("the incremental view differs from a full refresh:\n%s\nfull refresh:\n%s", incremental, refreshed)
	}
}
