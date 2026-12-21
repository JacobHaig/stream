package e2e

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/uhstray-io/stream/inspect"
	"github.com/uhstray-io/stream/internal/editor"
	"github.com/uhstray-io/stream/observe"
	"github.com/uhstray-io/stream/schedule"
)

const editorSQL = "CREATE MATERIALIZED VIEW orders AS SELECT * FROM read_files('landing', format => 'json') WHERE amount > 0;\n"
const editorPath = "medallion/medallion.sql"

// Manual triggers keep every commit attributable to a single request.
// A second owner lets us provoke a real rejection after the SQL is written.
func editorProject(t *testing.T) project {
	root := project{dir: t.TempDir()}
	for _, folder := range []string{pipeline, "other", "landing", "_incoming"} {
		must(t, os.Mkdir(filepath.Join(root.dir, folder), 0755))
	}
	for name, data := range map[string]string{
		"stream.yaml": `name: shop
defaults: { trigger: manual }
pipelines:
  - name: medallion
    sql: medallion
  - name: other
    sql: other
`,
		editorPath:        editorSQL,
		"other/other.sql": strings.Replace(editorSQL, "orders", "taken", 1),
	} {
		must(t, os.WriteFile(filepath.Join(root.dir, name), []byte(data), 0644))
	}
	root.drop(t, "first.json", "{\"amount\":100}\n{\"amount\":700}\n{\"amount\":900}\n")
	return root
}

func serveEditor(t *testing.T, root project) *serveProc {
	server := startServe(t, root, "")
	server.waitFor(t, 15*time.Second, "lease and history", func() (bool, string) {
		code, body, _, err := server.request("GET", "/readyz", "")
		return code == http.StatusOK, fmt.Sprintf("%d %s %v", code, body, err)
	})
	return server
}

type editorResult struct {
	Revision, SQL, Path, Pipeline, Error string
	UpdateID                             int64 `json:"update_id,string"`
}

func submitEditor(t *testing.T, server *serveProc, action string, body any, status int, result any) {
	t.Helper()
	data, err := json.Marshal(body)
	must(t, err)
	server.waitFor(t, 15*time.Second, "editor "+action, func() (bool, string) {
		response, err := httpClient.Post(server.base+"/api/editor/"+action, "application/json", bytes.NewReader(data))
		must(t, err)
		defer response.Body.Close()
		reply, err := io.ReadAll(response.Body)
		must(t, err)
		// The recorder can show completion while the scheduler is still
		// refreshing sources. Only this rejection is safe to retry.
		if action == "deploy" && response.StatusCode == http.StatusConflict {
			var refused editorResult
			must(t, json.Unmarshal(reply, &refused))
			if refused.Error == schedule.ErrBusy.Error() {
				return false, fmt.Sprintf("%s %s", response.Status, reply)
			}
		}
		if response.StatusCode != status {
			t.Fatalf("%s: got %d, want %d: %s", action, response.StatusCode, status, reply)
		}
		if result != nil {
			must(t, json.Unmarshal(reply, result))
		}
		return true, ""
	})
}

func committedUpdate(t *testing.T, server *serveProc, updateID int64) observe.Update {
	t.Helper()
	var update observe.Update
	server.waitFor(t, 15*time.Second, fmt.Sprintf("update %d", updateID), func() (bool, string) {
		update = server.update(t, updateID)
		return finished(update.State), string(update.State)
	})
	if update.ID != updateID || update.Pipeline != pipeline || update.State != "completed" || len(update.Epochs) == 0 {
		t.Fatalf("expected commit for update %d, got %+v", updateID, update)
	}
	return update
}

// Both filter changes remove exactly one row by recomputing orders.
func checkFilterDeployment(t *testing.T, server *serveProc, previous observe.Update, result editorResult) observe.Update {
	t.Helper()
	update := committedUpdate(t, server, result.UpdateID)
	if result.Pipeline != pipeline || update.ID <= previous.ID || update.Reason != "deploy revision "+result.Revision {
		t.Fatalf("deployment %+v identified the wrong update: %+v", result, update)
	}
	if update.FirstEpoch != previous.LastEpoch+1 || update.RowsRemoved != 1 || update.RowsAdded != 0 {
		t.Fatalf("expected one retraction after epoch %d, got %+v", previous.LastEpoch, update)
	}
	if len(update.Flows) != 1 || update.Flows[0].Table != "orders" || update.Flows[0].Decision == nil || update.Flows[0].Decision.Kind != "recompute" {
		t.Fatalf("expected orders recompute, got %+v", update.Flows)
	}
	return update
}

func runOrders(t *testing.T, server *serveProc, want ...string) observe.Update {
	t.Helper()
	previous := server.lastUpdateID(t)
	status, _, body := server.control(t, "run", "")
	if status/100 != 2 {
		t.Fatalf("run: %d %s", status, body)
	}
	// Run may reply before the recorder assigns its ID. With manual triggers
	// the only possible new update is the one we just requested.
	var latest int64
	server.waitFor(t, 15*time.Second, "manual update", func() (bool, string) {
		latest = server.lastUpdateID(t)
		return latest > previous, fmt.Sprint(latest)
	})
	update := committedUpdate(t, server, latest)
	checkOrders(t, server, want...)
	return update
}

func checkOrders(t *testing.T, server *serveProc, want ...string) {
	t.Helper()
	got, err := server.previewRows("orders")
	must(t, err)
	if !slices.Equal(got, want) {
		t.Fatalf("orders: got %v, want %v", got, want)
	}
}

func checkSaved(t *testing.T, root project, server *serveProc, result editorResult) {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(root.dir, editorPath))
	must(t, err)
	var loaded struct{ Revision string }
	server.get(t, "/api/editor/document/"+pipeline, &loaded)
	if result.Path != editorPath || result.SQL != string(data) || result.Revision == "" || result.Revision != loaded.Revision {
		t.Fatalf("file %q at revision %q differs from response %+v", data, loaded.Revision, result)
	}
}

func TestServeEditorWorkflow(t *testing.T) {
	root := editorProject(t)
	server := serveEditor(t, root)
	first := runOrders(t, server, "amount=100", "amount=700", "amount=900")
	var loaded struct {
		editor.Document
		Revision string
	}
	server.get(t, "/api/editor/document/"+pipeline, &loaded)
	if len(loaded.Nodes) != 3 || loaded.Nodes[1].Kind != "filter" {
		t.Fatalf("expected source, filter and output: %+v", loaded)
	}
	filter := loaded.Nodes[1]
	filter.Fields["condition"] = "amount > 500"
	draft := map[string]any{"document": &loaded.Document, "base_revision": loaded.Revision}
	var report inspect.Report
	submitEditor(t, server, "preview", map[string]any{"document": &loaded.Document, "node": filter.NodeID, "view": "report"}, 200, &report)
	if step := report.Step(report.Focus); step == nil || step.RowsIn != 3 || step.RowsOut != 2 || step.Dropped != 1 {
		t.Fatalf("filter sample: %+v", step)
	}
	var review struct {
		Changes []struct{ Table, Decision string }
	}
	submitEditor(t, server, "changes", draft, 200, &review)
	if len(review.Changes) != 1 || review.Changes[0].Table != "orders" || review.Changes[0].Decision != "recompute" {
		t.Fatalf("review: %+v", review)
	}
	checkSaved(t, root, server, editorResult{Path: editorPath, Revision: loaded.Revision, SQL: editorSQL})
	var saved editorResult
	submitEditor(t, server, "save", draft, 200, &saved)
	checkSaved(t, root, server, saved)
	if saved.SQL != strings.Replace(editorSQL, "> 0", "> 500", 1) || server.lastUpdateID(t) != first.ID {
		t.Fatalf("save changed more than the filter: %+v", saved)
	}
	submitEditor(t, server, "deploy", draft, 412, nil)
	checkSaved(t, root, server, saved)
	draft["base_revision"] = saved.Revision
	var deployed editorResult
	submitEditor(t, server, "deploy", draft, 200, &deployed)
	checkSaved(t, root, server, deployed)
	if deployed.SQL != saved.SQL {
		t.Fatalf("deployed SQL %q differs from save %q", deployed.SQL, saved.SQL)
	}
	update := checkFilterDeployment(t, server, first, deployed)
	checkOrders(t, server, "amount=700", "amount=900")

	// Make the refused definition distinguishable on the next input too.
	loaded.Nodes[2].Fields["name"] = "taken"
	filter.Fields["condition"] = "amount > 800"
	draft["base_revision"] = deployed.Revision
	var refused editorResult
	submitEditor(t, server, "deploy", draft, 409, &refused)
	// The project loader refuses a table name another pipeline writes
	// before the running service is asked to swap.
	if !strings.Contains(refused.Error, "table names must be unique") || server.lastUpdateID(t) != update.ID {
		t.Fatalf("refused swap: %+v", refused)
	}
	checkSaved(t, root, server, deployed)
	root.drop(t, "second.json", "{\"amount\":200}\n{\"amount\":600}\n")
	next := runOrders(t, server, "amount=600", "amount=700", "amount=900")

	// Even an idle service owns the checkpoint history until it shuts down.
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	contender := exec.CommandContext(ctx, streamBinary(t), "serve", root.dir, "--addr", "127.0.0.1:0")
	contender.Dir, contender.Env = root.dir, server.cmd.Env
	output, err := contender.CombinedOutput()
	if err == nil || ctx.Err() != nil || !bytes.Contains(output, []byte("checkpoint location is in use")) || bytes.Contains(output, []byte("DATA RACE")) {
		t.Fatalf("competing service: %v %s", err, output)
	}
	server.stopClean(t)

	restarted := serveEditor(t, root)
	checkSaved(t, root, restarted, deployed)
	restored := committedUpdate(t, restarted, deployed.UpdateID)
	if restored.Reason != update.Reason || !slices.Equal(restored.Epochs, update.Epochs) {
		t.Fatalf("lost deployment history: %+v", restored)
	}
	root.drop(t, "third.json", "{\"amount\":400}\n{\"amount\":550}\n")
	last := runOrders(t, restarted, "amount=550", "amount=600", "amount=700", "amount=900")
	if last.ID <= next.ID || last.FirstEpoch != next.LastEpoch+1 {
		t.Fatalf("restart: %+v after %+v", last, next)
	}
	restarted.stopClean(t)
}
