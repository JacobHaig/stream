package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// contractProject writes a project with a landing folder and one SQL
// file, and returns the project root.
//
// The folder is removed on a best effort basis rather than with
// t.TempDir, because validate leaves a handle on a landing file open on
// Windows and t.TempDir fails the test when it cannot delete it. That
// handle is there without contracts too; it is not this feature's doing.
func contractProject(t *testing.T, sql string) string {
	t.Helper()
	root, err := os.MkdirTemp("", "stream-declared-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(root) })
	landing := filepath.Join(root, "landing")
	write(t, filepath.Join(landing, "day1.json"),
		"{\"order_id\":1,\"amount\":10,\"customer\":\"a\"}\n{\"order_id\":2,\"amount\":3,\"customer\":\"b\"}\n")
	write(t, filepath.Join(root, "shop", "pipeline.sql"),
		strings.ReplaceAll(sql, "__LANDING__", filepath.ToSlash(landing)))
	return root
}

// validateProject runs stream validate on root and returns its exit code,
// stdout and stderr.
func validateProject(t *testing.T, root string, args ...string) (int, string, string) {
	t.Helper()
	var out, errOut bytes.Buffer
	code := Main(context.Background(), append([]string{"validate", root}, args...), &out, &errOut)
	return code, out.String(), errOut.String()
}

const soundContract = `
CREATE OR REFRESH STREAMING TABLE orders
CONTRACT (
  order_id BIGINT NOT NULL,
  amount BIGINT,
  customer STRING,
  VERSION '1.2',
  KEYS (order_id),
  ON VIOLATION FAIL
)
AS SELECT * FROM STREAM read_files('__LANDING__', format => 'json');

CREATE OR REFRESH MATERIALIZED VIEW per_customer
CONTRACT (
  customer STRING NOT NULL,
  total BIGINT,
  REQUIRES orders (order_id BIGINT NOT NULL, amount BIGINT) KEYS (order_id)
)
AS SELECT customer, sum(amount) AS total FROM orders GROUP BY customer;
`

// TestValidatePrintsContracts is the checklist item "stream validate
// prints contracts and compatibility results".
func TestValidatePrintsContracts(t *testing.T) {
	root := contractProject(t, soundContract)
	code, out, errOut := validateProject(t, root)
	if code != 0 {
		t.Fatalf("validate exited %d\nstdout:\n%s\nstderr:\n%s", code, out, errOut)
	}
	for _, want := range []string{
		"contract  version 1.2, on violation FAIL",
		"order_id  int NOT NULL",
		"keys order_id",
		"requires orders (order_id int NOT NULL, amount int) KEYS (order_id)",
		"nothing recorded to compare with",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("validate output does not contain %q:\n%s", want, out)
		}
	}
}

// TestValidateContractsAsJSON: the same facts are in the JSON report, for
// anything that reads validate rather than looks at it.
func TestValidateContractsAsJSON(t *testing.T) {
	root := contractProject(t, soundContract)
	code, out, errOut := validateProject(t, root, "--json")
	if code != 0 {
		t.Fatalf("validate --json exited %d\nstderr:\n%s", code, errOut)
	}
	var report struct {
		Pipelines []struct {
			Tables []struct {
				Name     string `json:"name"`
				Contract *struct {
					Version       string   `json:"version"`
					OnViolation   string   `json:"on_violation"`
					Keys          []string `json:"keys"`
					Requires      []string `json:"requires"`
					Compatibility string   `json:"compatibility"`
					Columns       []struct {
						Name string `json:"name"`
						Type string `json:"type"`
					} `json:"columns"`
				} `json:"contract"`
			} `json:"tables"`
		} `json:"pipelines"`
	}
	if err := json.Unmarshal([]byte(out), &report); err != nil {
		t.Fatalf("decode the JSON report: %v\n%s", err, out)
	}
	found := map[string]bool{}
	for _, pipeline := range report.Pipelines {
		for _, table := range pipeline.Tables {
			if table.Contract == nil {
				t.Errorf("table %s has no contract in the JSON report", table.Name)
				continue
			}
			found[table.Name] = true
			if table.Contract.OnViolation != "fail" {
				t.Errorf("table %s: on_violation = %q, want fail", table.Name, table.Contract.OnViolation)
			}
			if table.Contract.Compatibility != "new" {
				t.Errorf("table %s: compatibility = %q, want new", table.Name, table.Contract.Compatibility)
			}
		}
	}
	if !found["orders"] || !found["per_customer"] {
		t.Errorf("the JSON report is missing a contracted table: %v", found)
	}
}

// TestValidateFailsOnAnUnmetRequirement is the success criterion "A
// producer change that violates a consumer's declared input fails at
// stream validate before any data is written".
func TestValidateFailsOnAnUnmetRequirement(t *testing.T) {
	// orders promises amount as a string; per_customer needs an int.
	root := contractProject(t, `
CREATE OR REFRESH STREAMING TABLE orders
CONTRACT (order_id BIGINT NOT NULL, amount STRING, customer STRING, VERSION '2.0')
AS SELECT order_id, cast(amount AS STRING) AS amount, customer
   FROM STREAM read_files('__LANDING__', format => 'json');

CREATE OR REFRESH MATERIALIZED VIEW per_customer
CONTRACT (
  customer STRING NOT NULL,
  VERSION '1.0',
  REQUIRES orders (amount BIGINT)
)
AS SELECT customer FROM orders GROUP BY customer;
`)
	code, out, errOut := validateProject(t, root)
	if code == 0 {
		t.Fatalf("validate accepted an unmet requirement\n%s", out)
	}
	text := out + errOut
	for _, want := range []string{"orders -> per_customer", `column "amount"`, "want int, got string",
		"contract orders 2.0", "per_customer 1.0"} {
		if !strings.Contains(text, want) {
			t.Errorf("validate output does not contain %q:\n%s", want, text)
		}
	}
}

// TestValidateFailsWhenTheOutputDoesNotMeetThePromise: a contract that
// promises a column the query does not produce fails validate.
func TestValidateFailsWhenTheOutputDoesNotMeetThePromise(t *testing.T) {
	root := contractProject(t, `
CREATE OR REFRESH STREAMING TABLE orders
CONTRACT (order_id BIGINT NOT NULL, missing STRING)
AS SELECT order_id FROM STREAM read_files('__LANDING__', format => 'json');
`)
	code, out, errOut := validateProject(t, root)
	if code == 0 {
		t.Fatalf("validate accepted an unmet output promise\n%s", out)
	}
	if text := out + errOut; !strings.Contains(text, `column "missing"`) {
		t.Errorf("validate output does not name the missing column:\n%s", text)
	}
}

// TestValidateWithoutContractsPrintsNoContractLine: a project that
// declares no contract looks exactly as it did.
func TestValidateWithoutContractsPrintsNoContractLine(t *testing.T) {
	root := contractProject(t, `
CREATE OR REFRESH STREAMING TABLE orders
AS SELECT * FROM STREAM read_files('__LANDING__', format => 'json');
`)
	code, out, errOut := validateProject(t, root)
	if code != 0 {
		t.Fatalf("validate exited %d\nstderr:\n%s", code, errOut)
	}
	if strings.Contains(out, "contract") {
		t.Errorf("a project with no contract printed a contract line:\n%s", out)
	}
}

// TestContractSQLRoundTrip: every part of the CONTRACT clause survives
// parsing and binding, including a clause that declares its own columns
// rather than reusing the table's.
func TestContractSQLRoundTrip(t *testing.T) {
	root := contractProject(t, `
CREATE OR REFRESH STREAMING TABLE orders (
  order_id BIGINT NOT NULL,
  amount BIGINT,
  customer STRING
)
CONTRACT (KEYS (order_id), ON VIOLATION DROP, ALLOW RESCUED DATA, VERSION '3.4')
AS SELECT * FROM STREAM read_files('__LANDING__', format => 'json');
`)
	code, out, errOut := validateProject(t, root)
	if code != 0 {
		t.Fatalf("validate exited %d\nstdout:\n%s\nstderr:\n%s", code, out, errOut)
	}
	for _, want := range []string{
		"contract  version 3.4, on violation DROP, rescued data allowed",
		"order_id  int NOT NULL",
		"keys order_id",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("validate output does not contain %q:\n%s", want, out)
		}
	}
}
