package e2e

import (
	"os"
	"path/filepath"
	"slices"
	"testing"
)

// A version names the files of the epochs that produced it and no others
// (issue #4). Here a gate refuses the epoch that read second.jsonl. The
// file is taken away and an edit of another table lets the next epoch
// replace the refused one, so no row of second.jsonl is ever stored.
func TestGuaranteesLineageLeavesOutARefusedEpoch(t *testing.T) {
	root := guaranteesProject(t, "100")
	audit := filepath.Join(root.dir, "sql", "audit.sql")
	write := func(column string) {
		t.Helper()
		must(t, os.WriteFile(audit, []byte("CREATE OR REFRESH STREAMING TABLE audit AS SELECT "+column+
			" FROM STREAM read_files('landing/', format => 'json');\n"), 0o644))
	}
	write("order_id")
	root.succeed(t, "run", ".", "--once")
	root.drop(t, "second.jsonl", order101Again)
	root.refuse(t, "gate one_per_order failed")

	must(t, os.Remove(filepath.Join(root.dir, "landing", "second.jsonl")))
	root.drop(t, "third.jsonl", order104)
	write("order_id + 0 AS order_id")
	root.succeed(t, "run", ".", "--once")
	checkRows(t, "orders", filepath.Join(root.lake(), "orders"), append(lines("order_id=104 amount=35"), firstOrders...))
	if got := fileNames(root.ordersVersion(t, 2)); !slices.Equal(got, []string{"third.jsonl"}) {
		t.Errorf("version 2 read %v, want third.jsonl alone", got)
	}
}
