package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

const contractOrders = `CREATE OR REFRESH STREAMING TABLE orders (
  CONSTRAINT known_status EXPECT (status IN ('new', 'paid', 'void')) ON VIOLATION DROP ROW
)
CONTRACT (order_id BIGINT NOT NULL, amount BIGINT, status STRING, VERSION '1.0', KEYS (order_id))
AS SELECT * FROM STREAM read_files('landing', format => 'json');
`

func writeContractFile(t *testing.T, path, text string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(text), 0o644); err != nil {
		t.Fatal(err)
	}
}

// TestContractDiffExitCodes runs the binary as CI would: 0 when nothing
// breaks, 1 for a break that no new major version announces, 0 again once
// the version announces it, and 2 for a usage error.
func TestContractDiffExitCodes(t *testing.T) {
	dir := t.TempDir()
	base := filepath.Join(dir, "base.sql")
	writeContractFile(t, base, contractOrders)
	edit := func(name, from, into string) string {
		t.Helper()
		if !strings.Contains(contractOrders, from) {
			t.Fatalf("the SQL has no %q", from)
		}
		path := filepath.Join(dir, name+".sql")
		writeContractFile(t, path, strings.Replace(contractOrders, from, into, 1))
		return path
	}
	added := edit("added", "status STRING,", "status STRING, note STRING,")
	removed := edit("removed", "amount BIGINT, ", "")
	announced := edit("announced", "amount BIGINT, status STRING, VERSION '1.0'", "status STRING, VERSION '2.0'")
	narrowed := edit("narrowed", "'paid', 'void'", "'paid'")

	result := must(t, 0, "contract", "diff", base, added)
	contains(t, "stdout", result.stdout, "compatible  column note string is added", "1 compatible change in 1 table")
	result = must(t, 1, "contract", "diff", base, removed)
	contains(t, "stdout", result.stdout, "breaking    column amount is removed", "a breaking change is not announced")
	result = must(t, 0, "contract", "diff", base, announced)
	contains(t, "stdout", result.stdout, "orders  breaking, announced (version 1.0 -> 2.0)")
	result = must(t, 1, "contract", "diff", base, narrowed, "--json")
	var report struct {
		Failing bool
		Tables  []struct {
			Changes []struct {
				Kind     string
				Breaking bool
			}
		}
	}
	if err := json.Unmarshal([]byte(result.stdout), &report); err != nil {
		t.Fatalf("decode: %v\n%s", err, result)
	}
	if !report.Failing || len(report.Tables) != 1 || report.Tables[0].Changes[0].Kind != "allowed_value_removed" {
		t.Errorf("report: %+v", report)
	}
	must(t, 2, "contract", "diff", base)
	must(t, 2, "contract", "frobnicate")
	result = must(t, 1, "contract", "diff", base, filepath.Join(dir, "missing.sql"))
	contains(t, "stderr", result.stderr, "no file or folder")
}

// TestContractQualityCommand prints the dimensions the code declares.
func TestContractQualityCommand(t *testing.T) {
	dir := t.TempDir()
	writeContractFile(t, filepath.Join(dir, "shop", "orders.sql"), contractOrders)
	result := must(t, 0, "contract", "quality", dir)
	contains(t, "stdout", result.stdout, "shop.orders", "completeness  unmeasured", "contract: order_id NOT NULL",
		"uniqueness    unmeasured", "timeliness    none", "expectation known_status")
}
