package e2e

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"
)

// Use folder discovery so a saved pipeline is picked up on restart. Only
// Deploy can start an update in this project, even after rediscovery.
func TestServeEditorNewPipelinesBrowser(t *testing.T) {
	if os.Getenv("STREAM_CHROMIUM") == "" {
		t.Skip("set STREAM_CHROMIUM to run the live browser walkthrough")
	}
	root := project{dir: t.TempDir()}
	for _, folder := range []string{"seed", "orders", "views"} {
		must(t, os.Mkdir(filepath.Join(root.dir, folder), 0700))
	}
	copyFile(t, "../examples/sql-medallion/landing/orders/1.jsonl", filepath.Join(root.dir, "orders/data.json"))
	copyFile(t, "../cmd/stream/testdata/data/page_views_day1.json", filepath.Join(root.dir, "views/data.json"))
	must(t, os.WriteFile(filepath.Join(root.dir, "stream.yaml"), []byte("name: shop\ndefaults: { trigger: manual }\n"), 0600))
	must(t, os.WriteFile(filepath.Join(root.dir, "seed/seed.sql"), []byte(
		"CREATE MATERIALIZED VIEW all_orders AS SELECT * FROM read_files('orders', format => 'json');\n"), 0600))

	for _, phase := range []string{"create", "reopen"} {
		server := serveEditor(t, root)
		ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
		runner := exec.CommandContext(ctx, "node", "testdata/editor_new.mjs", server.base, t.TempDir(), root.dir, phase)
		out, err := runner.CombinedOutput()
		cancel()
		t.Logf("%s\n%s", phase, out)
		must(t, err)
		server.stopClean(t)
	}
}
