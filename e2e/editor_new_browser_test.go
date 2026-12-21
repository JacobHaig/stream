package e2e

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"
)

// Start with no SQL and use folder discovery. Both first deployments and
// both replacements must finish in the same service, with no trigger races.
// STREAM_CHROMIUM=/path/to/chrome go test -race ./e2e -run TestServeEditorNewPipelinesBrowser -count=1
func TestServeEditorNewPipelinesBrowser(t *testing.T) {
	if os.Getenv("STREAM_CHROMIUM") == "" {
		t.Skip("set STREAM_CHROMIUM to run the live browser walkthrough")
	}
	root := project{dir: t.TempDir()}
	for _, folder := range []string{"orders", "views"} {
		must(t, os.Mkdir(filepath.Join(root.dir, folder), 0700))
	}
	copyFile(t, "../examples/sql-medallion/landing/orders/1.jsonl", filepath.Join(root.dir, "orders/data.json"))
	copyFile(t, "../cmd/stream/testdata/data/page_views_day1.json", filepath.Join(root.dir, "views/data.json"))
	must(t, os.WriteFile(filepath.Join(root.dir, "stream.yaml"), []byte("name: shop\ndefaults: { trigger: manual }\n"), 0600))

	// The editor can validate the schema and deploy offline. Reading
	// records after deployment is covered by the Redpanda service tests.
	t.Setenv("STREAM_KAFKA_EDITORTEST_BROKERS", "broker.invalid:9092")
	server := serveEditor(t, root)
	ctx, cancel := context.WithTimeout(t.Context(), 180*time.Second)
	defer cancel()
	runner := exec.CommandContext(ctx, "node", "testdata/editor_new.mjs", server.base, t.TempDir(), root.dir)
	out, err := runner.CombinedOutput()
	t.Logf("%s", out)
	must(t, err)
	server.stopClean(t)
}
