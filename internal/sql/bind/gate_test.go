package bind_test

import (
	"strings"
	"testing"

	"github.com/uhstray-io/stream/internal/sql/bind"
	"github.com/uhstray-io/stream/internal/sql/parser"
)

// TestQuarantineAndGateBind checks the two clauses this feature adds:
// ON VIOLATION QUARANTINE on a row-level rule, and CONSTRAINT ... GATE for
// a rule about the table.
func TestQuarantineAndGateBind(t *testing.T) {
	got := bindFile(t, `
CREATE STREAMING TABLE raw AS SELECT * FROM STREAM read_files('mem://in/', format => 'json');

CREATE STREAMING TABLE clean (
  CONSTRAINT has_user EXPECT (user IS NOT NULL) ON VIOLATION QUARANTINE,
  CONSTRAINT one_per_id GATE (unique(id)) ON VIOLATION FAIL UPDATE,
  CONSTRAINT not_empty GATE (row_count() >= 1),
  CONSTRAINT in_range GATE (row_count() BETWEEN 1 AND 1000) ON VIOLATION FAIL UPDATE
) AS SELECT id, user FROM STREAM(raw);
`)
	want := lines(
		"table clean STREAMING TABLE",
		"  expect has_user (user IS NOT NULL) on violation QUARANTINE",
		"  gate one_per_id unique(id) ERROR AT 1 THEN FAIL UPDATE",
		"  gate not_empty (row_count() >= 1) WARN AT 1 THEN LOG",
		"  gate in_range (row_count() BETWEEN 1 AND 1000) ERROR AT 1 THEN FAIL UPDATE",
		"  project id, user",
		"    scan raw",
		"table raw STREAMING TABLE",
		"  scan source raw_files = files(mem://in/, json)",
	)
	if got != want {
		t.Fatalf("got\n%swant\n%s", got, want)
	}
}

// TestGateRuleIsNotAScalarFunction proves the gate rules bind only inside
// a gate: they say nothing about one row.
func TestGateRuleIsNotAScalarFunction(t *testing.T) {
	for _, src := range []string{
		"CREATE STREAMING TABLE t AS SELECT unique(id) AS u FROM STREAM(a2)",
		"CREATE STREAMING TABLE t (CONSTRAINT c EXPECT (row_count() > 0)) AS SELECT * FROM STREAM(a2)",
	} {
		file, err := parser.ParseFile("test.sql", src)
		if err != nil {
			t.Fatal(err)
		}
		conf := cfg()
		conf.Tables = []string{"a2"}
		_, err = bind.Files(conf, file)
		if err == nil {
			t.Errorf("%s compiled, want an unknown function error", src)
			continue
		}
		if !strings.Contains(err.Error(), "unknown function") {
			t.Errorf("%s: error %q, want an unknown function error", src, err)
		}
	}
}

// TestGradedGatesBind proves the levels, NON BLOCKING and RETRIES reach
// the plan, with the totals and the named argument of reconcile().
func TestGradedGatesBind(t *testing.T) {
	got := bindFile(t, `
CREATE STREAMING TABLE raw AS SELECT * FROM STREAM read_files('mem://in/', format => 'json');

CREATE STREAMING TABLE clean (
  CONSTRAINT amounts GATE (range(amount, 0, 100)) WARN AT 1 ERROR AT 0.05 THEN QUARANTINE CRITICAL AT 0.5 THEN FAIL UPDATE,
  CONSTRAINT totals GATE (reconcile(sum(amount), raw, count(*), tolerance => 0.01)) ERROR AT 1 THEN PAUSE PIPELINE NON BLOCKING RETRIES 2
) AS SELECT id, amount FROM STREAM(raw);
`)
	for _, want := range []string{
		"gate amounts range(amount, 0, 100) WARN AT 1 THEN LOG ERROR AT 0.05 THEN QUARANTINE CRITICAL AT 0.5 THEN FAIL UPDATE",
		"gate totals reconcile(sum(amount), raw, count(), tolerance => 0.01) ERROR AT 1 THEN PAUSE PIPELINE NON BLOCKING RETRIES 2",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("bound\n%s\ndoes not contain %q", got, want)
		}
	}
}

// TestGradedGateMistakes proves a mistake in a grading is reported at the
// threshold or clause that has it.
func TestGradedGateMistakes(t *testing.T) {
	for _, testCase := range []struct{ levels, want string }{
		{"WARN AT 1.5", "a fraction must be above 0 and below 1"},
		{"WARN AT 0", "a count must be a whole number of 1 or more"},
		{"ON VIOLATION FAIL UPDATE WARN AT 1", "either ON VIOLATION or levels"},
		{"RETRIES 1.5", "RETRIES takes a whole number"},
	} {
		src := "CREATE STREAMING TABLE t (CONSTRAINT c GATE (unique(id)) " + testCase.levels + ") AS SELECT * FROM STREAM(a2)"
		file, err := parser.ParseFile("test.sql", src)
		if err != nil {
			t.Fatalf("%s: %v", testCase.levels, err)
		}
		conf := cfg()
		conf.Tables = []string{"a2"}
		if _, err := bind.Files(conf, file); err == nil || !strings.Contains(err.Error(), testCase.want) {
			t.Errorf("%s: error %v, want %q", testCase.levels, err, testCase.want)
		}
	}
}
