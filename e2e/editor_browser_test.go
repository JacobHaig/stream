package e2e

import (
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"testing"
	"time"
)

// Set STREAM_CHROMIUM to a Chromium executable and put Node on PATH.
// STREAM_CHROMIUM=/path/to/chrome go test -race ./e2e -run TestServeEditorBrowser -count=1
func TestServeEditorBrowser(t *testing.T) {
	if os.Getenv("STREAM_CHROMIUM") == "" {
		t.Skip("set STREAM_CHROMIUM to run the live browser walkthrough")
	}
	root := editorProject(t)
	server := serveEditor(t, root)
	first := runOrders(t, server, "amount=100", "amount=700", "amount=900")
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	runner := exec.CommandContext(ctx, "node", "testdata/editor.mjs", server.base, t.TempDir(), filepath.Join(root.dir, editorPath))
	runner.Stderr = os.Stderr
	data, err := runner.Output()
	must(t, err)
	var results []editorResult
	must(t, json.Unmarshal(data, &results))
	if len(results) != 2 {
		t.Fatalf("expected desktop and phone deployments: %s", data)
	}
	epochs := make([][]uint64, len(results))
	previous := first
	for index, result := range results {
		update := checkFilterDeployment(t, server, previous, result)
		epochs[index] = update.Epochs
		previous = update
	}
	checkSaved(t, root, server, results[1])
	if server.lastUpdateID(t) != previous.ID {
		t.Fatal("a refused deployment queued another update")
	}
	checkOrders(t, server, "amount=900")
	server.stopClean(t)

	restarted := serveEditor(t, root)
	checkSaved(t, root, restarted, results[1])
	for index, result := range results {
		restored := committedUpdate(t, restarted, result.UpdateID)
		if restored.Reason != "deploy revision "+result.Revision || !slices.Equal(restored.Epochs, epochs[index]) {
			t.Fatalf("restored %+v", restored)
		}
	}
	root.drop(t, "after.json", "{\"amount\":750}\n{\"amount\":850}\n")
	runOrders(t, restarted, "amount=850", "amount=900")
	restarted.stopClean(t)
}
