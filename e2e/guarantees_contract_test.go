package e2e

import (
	"os"
	"path/filepath"
	"testing"
)

// A contract that drops or quarantines a row keeps it out of its table and
// out of every table that reads that table. It makes no difference whether
// the contract was there from the start or was added over stored rows.
func TestGuaranteesContractHoldsDownstream(t *testing.T) {
	const query = " AS SELECT order_id, amount FROM STREAM read_files('landing/', format => 'json');\n" +
		"CREATE OR REFRESH MATERIALIZED VIEW totals AS SELECT count(*) AS orders, sum(amount) AS amount FROM orders;\n"
	contract := func(mode string) string {
		return " CONTRACT (order_id BIGINT NOT NULL, amount BIGINT NOT NULL, VERSION '1.0', ON VIOLATION " + mode + ")"
	}
	for _, test := range []struct {
		name  string
		steps []string
	}{
		{"drop from the start", []string{contract("DROP")}},
		{"quarantine from the start", []string{contract("QUARANTINE")}},
		{"drop added later", []string{"", contract("DROP")}},
		{"quarantine added later", []string{"", contract("QUARANTINE")}},
	} {
		t.Run(test.name, func(t *testing.T) {
			root := guaranteesProject(t, "100")
			root.drop(t, "second.jsonl", orderNoID)
			for _, declared := range test.steps {
				must(t, os.WriteFile(filepath.Join(root.dir, "sql", "orders.sql"),
					[]byte("CREATE OR REFRESH STREAMING TABLE orders"+declared+query), 0o644))
				root.succeed(t, "run", ".", "--once")
			}
			checkRows(t, "orders", filepath.Join(root.lake(), "orders"),
				append(lines("order_id=102 amount=-5"), firstOrders...))
			checkRows(t, "totals", filepath.Join(root.lake(), "totals"), lines("orders=3 amount=195"))
		})
	}
}
