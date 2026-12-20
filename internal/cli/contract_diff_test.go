package cli

import (
	"bytes"
	"encoding/json"
	"path/filepath"
	"strings"
	"testing"
)

// contractCLI runs stream with args and returns its exit code and output.
func contractCLI(t *testing.T, args ...string) (int, string, string) {
	t.Helper()
	var stdout, stderr bytes.Buffer
	code := Main(t.Context(), args, &stdout, &stderr)
	return code, stdout.String(), stderr.String()
}

// ordersSQL is a table with a contract and two enforced expectations; the
// cases below edit it.
const ordersSQL = `
CREATE OR REFRESH STREAMING TABLE orders (
  CONSTRAINT known_status EXPECT (status IN ('new', 'paid', 'void')) ON VIOLATION DROP ROW,
  CONSTRAINT has_customer EXPECT (customer IS NOT NULL) ON VIOLATION DROP ROW
)
CONTRACT (
  order_id BIGINT NOT NULL,
  amount   BIGINT,
  customer STRING,
  status   STRING,
  VERSION '1.0',
  KEYS (order_id)
)
AS SELECT * FROM STREAM read_files('landing', format => 'json');
`

// TestContractDiffFiles runs stream contract diff on two SQL files for
// each kind of edit and checks the exit code and the line it prints.
func TestContractDiffFiles(t *testing.T) {
	cases := []struct {
		name      string
		from      string
		into      string
		code      int
		wantLines []string
	}{
		{"unchanged", "", "", 0, []string{"0 breaking changes and 0 compatible changes in 0 tables; 1 table unchanged"}},
		{"column added", "  status   STRING,\n", "  status   STRING,\n  note     STRING,\n", 0,
			[]string{"compatible  column note string is added"}},
		{"type widened", "amount   BIGINT", "amount   DOUBLE", 0, []string{"compatible  column amount widens from int to float"}},
		{"now not null", "customer STRING", "customer STRING NOT NULL", 0, []string{"compatible  column customer is now NOT NULL"}},
		{"column removed", "  customer STRING,\n", "", 1, []string{"breaking    column customer is removed", "orders  breaking, not announced (version 1.0 -> 1.0)"}},
		{"type narrowed", "amount   BIGINT", "amount   DOUBLE", 1, []string{"breaking    column amount narrows from float to int"}},
		{"now nullable", "order_id BIGINT NOT NULL", "order_id BIGINT", 1, []string{"breaking    column order_id may now be NULL"}},
		{"key changed", "KEYS (order_id)", "KEYS (order_id, status)", 1, []string{"breaking    the key order_id becomes order_id, status"}},
		{"value removed", "'paid', 'void'", "'paid'", 1, []string{"breaking    expectation known_status no longer allows 'void' in status"}},
		{"value added", "'paid', 'void'", "'paid', 'void', 'held'", 0, []string{"compatible  expectation known_status now allows 'held' in status"}},
		{"rule only warns", "(customer IS NOT NULL) ON VIOLATION DROP ROW", "(customer IS NOT NULL)", 1,
			[]string{"breaking    expectation has_customer now only warns"}},
		{"announced", "  customer STRING,\n  status   STRING,\n  VERSION '1.0'", "  status   STRING,\n  VERSION '2.0'", 0,
			[]string{"orders  breaking, announced (version 1.0 -> 2.0)"}},
		{"contract removed", "CONTRACT (\n  order_id BIGINT NOT NULL,\n  amount   BIGINT,\n  customer STRING,\n  status   STRING,\n  VERSION '1.0',\n  KEYS (order_id)\n)\n", "", 1,
			[]string{"breaking    the contract is removed"}},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			dir := t.TempDir()
			oldFile, newFile := filepath.Join(dir, "old.sql"), filepath.Join(dir, "new.sql")
			write(t, oldFile, ordersSQL)
			edited := ordersSQL
			if testCase.from != "" {
				if !strings.Contains(edited, testCase.from) {
					t.Fatalf("the SQL has no %q", testCase.from)
				}
				edited = strings.Replace(edited, testCase.from, testCase.into, 1)
			}
			write(t, newFile, edited)
			// Narrowing is widening read backwards: the edited file is the old one.
			if testCase.name == "type narrowed" {
				oldFile, newFile = newFile, oldFile
			}
			code, out, errOut := contractCLI(t, "contract", "diff", oldFile, newFile)
			if code != testCase.code {
				t.Fatalf("exit %d, want %d\n%s%s", code, testCase.code, out, errOut)
			}
			for _, want := range testCase.wantLines {
				if !strings.Contains(out, want) {
					t.Errorf("the output has no %q:\n%s", want, out)
				}
			}
		})
	}
}

// TestContractDiffJSON: --json prints the report, and the exit code is the
// same as without it.
func TestContractDiffJSON(t *testing.T) {
	dir := t.TempDir()
	oldFile, newFile := filepath.Join(dir, "old.sql"), filepath.Join(dir, "new.sql")
	write(t, oldFile, ordersSQL)
	write(t, newFile, strings.Replace(ordersSQL, "  customer STRING,\n", "", 1))
	code, out, errOut := contractCLI(t, "contract", "diff", oldFile, newFile, "--json")
	if code != 1 {
		t.Fatalf("exit %d, want 1\n%s%s", code, out, errOut)
	}
	var report struct {
		Old, New string
		Failing  bool
		Breaking int
		Tables   []struct {
			Table     string
			Breaking  bool
			Announced bool
			Changes   []struct {
				Kind, Column string
				Breaking     bool
			}
		}
	}
	if err := json.Unmarshal([]byte(out), &report); err != nil {
		t.Fatalf("decode: %v\n%s", err, out)
	}
	if !report.Failing || report.Breaking != 1 || len(report.Tables) != 1 || report.Tables[0].Table != "orders" {
		t.Fatalf("report: %+v", report)
	}
	change := report.Tables[0].Changes[0]
	if change.Kind != "column_removed" || change.Column != "customer" || !change.Breaking {
		t.Errorf("change: %+v", change)
	}
}

// TestContractDiffUsage: wrong arguments exit 2, and a file that does not
// load exits 1 with its error.
func TestContractDiffUsage(t *testing.T) {
	dir := t.TempDir()
	good, bad := filepath.Join(dir, "good.sql"), filepath.Join(dir, "bad.sql")
	write(t, good, ordersSQL)
	write(t, bad, "CREATE OR REFRESH STREAMING TABLE broken AS SELEC 1;\n")
	for _, args := range [][]string{
		{"contract"},
		{"contract", "compare", good, good},
		{"contract", "diff"},
		{"contract", "diff", good, good, good},
		{"contract", "diff", good, good, "--server", "http://127.0.0.1:1"},
		{"contract", "quality"},
	} {
		if code, out, errOut := contractCLI(t, args...); code != 2 {
			t.Errorf("stream %s: exit %d, want 2\n%s%s", strings.Join(args, " "), code, out, errOut)
		}
	}
	code, _, errOut := contractCLI(t, "contract", "diff", good, bad)
	if code != 1 || !strings.Contains(errOut, "bad.sql") {
		t.Errorf("a file that does not parse: exit %d, want 1 naming the file\n%s", code, errOut)
	}
	code, _, errOut = contractCLI(t, "contract", "diff", good, filepath.Join(dir, "missing.sql"))
	if code != 1 || !strings.Contains(errOut, "no file or folder") {
		t.Errorf("a missing file: exit %d, want 1\n%s", code, errOut)
	}
}

// TestContractDiffFolders compares two project folders: tables match by
// name across pipelines, and a removed table with a contract is breaking.
func TestContractDiffFolders(t *testing.T) {
	oldRoot, newRoot := t.TempDir(), t.TempDir()
	write(t, filepath.Join(oldRoot, "shop", "orders.sql"), ordersSQL)
	write(t, filepath.Join(oldRoot, "shop", "refunds.sql"),
		"CREATE OR REFRESH STREAMING TABLE refunds CONTRACT (id BIGINT NOT NULL) AS SELECT * FROM STREAM read_files('refunds', format => 'json');\n")
	write(t, filepath.Join(newRoot, "sales", "orders.sql"), ordersSQL)
	code, out, errOut := contractCLI(t, "contract", "diff", oldRoot, newRoot)
	if code != 1 || !strings.Contains(out, "breaking    table refunds is removed") || !strings.Contains(out, "1 table unchanged") {
		t.Errorf("exit %d, want 1 with refunds removed and orders unchanged\n%s%s", code, out, errOut)
	}
}

// TestContractDiffRecorded compares the code with the contract versions the
// catalog recorded when the pipeline ran, and validate makes the same check.
func TestContractDiffRecorded(t *testing.T) {
	root := contractProject(t, soundContract)
	t.Chdir(root)
	code, out, errOut := contractCLI(t, "contract", "diff", root)
	if code != 0 || !strings.Contains(out, "compatible  table orders is added") {
		t.Fatalf("before any run: exit %d, want 0 with every table added\n%s%s", code, out, errOut)
	}
	runCLI(t, "run", root, "--once")
	if code, out, errOut := contractCLI(t, "contract", "diff", root); code != 0 || !strings.Contains(out, "2 tables unchanged") {
		t.Fatalf("after a run: exit %d, want 0 with two unchanged tables\n%s%s", code, out, errOut)
	}
	sqlFile := filepath.Join(root, "shop", "pipeline.sql")
	landing := filepath.ToSlash(filepath.Join(root, "landing"))
	writeSQL := func(sql string) { write(t, sqlFile, strings.ReplaceAll(sql, "__LANDING__", landing)) }

	// A promised column leaves the contract: breaking, not announced.
	dropped := strings.Replace(soundContract, "  customer STRING,\n  VERSION '1.2',", "  VERSION '1.3',", 1)
	writeSQL(dropped)
	code, out, errOut = contractCLI(t, "contract", "diff", root)
	if code != 1 || !strings.Contains(out, "breaking    column customer is removed") || !strings.Contains(out, "(version 1.2 -> 1.3)") {
		t.Fatalf("a removed column: exit %d, want 1\n%s%s", code, out, errOut)
	}
	code, out, errOut = validateProject(t, root)
	if code != 1 || !strings.Contains(out+errOut, "table orders: the contract change breaks its readers: column customer is removed; declare VERSION '2.0'") {
		t.Fatalf("validate: exit %d, want 1 naming the break and the version\n%s%s", code, out, errOut)
	}
	if !strings.Contains(out, "for readers: breaking") {
		t.Errorf("validate does not print the readers' verdict:\n%s", out)
	}

	// Version 2.0 announces it.
	writeSQL(strings.Replace(dropped, "VERSION '1.3'", "VERSION '2.0'", 1))
	if code, out, errOut := contractCLI(t, "contract", "diff", root); code != 0 || !strings.Contains(out, "breaking, announced") {
		t.Fatalf("announced: exit %d, want 0\n%s%s", code, out, errOut)
	}
	if code, out, errOut := validateProject(t, root); code != 0 || !strings.Contains(out, "for readers: breaking, announced by a new major version") {
		t.Fatalf("validate of an announced break: exit %d, want 0\n%s%s", code, out, errOut)
	}

	// The table is gone from the code, and its contract is on record.
	writeSQL(soundContract[:strings.Index(soundContract, "CREATE OR REFRESH MATERIALIZED VIEW")])
	if code, out, errOut := contractCLI(t, "contract", "diff", root, "--json"); code != 1 || !strings.Contains(out, `"kind": "table_removed"`) {
		t.Fatalf("a removed table: exit %d, want 1\n%s%s", code, out, errOut)
	}
}

// TestContractQualityFromCode prints the four dimensions of each table, as
// text and as JSON.
func TestContractQualityFromCode(t *testing.T) {
	root := t.TempDir()
	write(t, filepath.Join(root, "shop", "orders.sql"), ordersSQL)
	code, out, errOut := contractCLI(t, "contract", "quality", root)
	if code != 0 {
		t.Fatalf("exit %d\n%s%s", code, out, errOut)
	}
	for _, want := range []string{
		"shop.orders",
		"completeness  unmeasured",
		"contract: order_id NOT NULL",
		"expectation has_customer: customer IS NOT NULL (enforced)",
		"uniqueness    unmeasured",
		"contract: KEYS (order_id)",
		"timeliness    none",
		"expectation known_status: status IN ('new', 'paid', 'void') (enforced)",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("the output has no %q:\n%s", want, out)
		}
	}
	code, out, errOut = contractCLI(t, "contract", "quality", root, "--json")
	if code != 0 {
		t.Fatalf("--json: exit %d\n%s", code, errOut)
	}
	var report struct {
		Measured  bool
		Pipelines []PipelineQuality
	}
	if err := json.Unmarshal([]byte(out), &report); err != nil {
		t.Fatalf("decode: %v\n%s", err, out)
	}
	if report.Measured || len(report.Pipelines) != 1 || len(report.Pipelines[0].Tables) != 1 ||
		len(report.Pipelines[0].Tables[0].Dimensions) != 4 {
		t.Errorf("report: %+v", report)
	}
}
