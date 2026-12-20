package server_test

import (
	"bytes"
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/uhstray-io/stream/config"
	"github.com/uhstray-io/stream/observe"
	"github.com/uhstray-io/stream/server"
	"github.com/uhstray-io/stream/table"
)

// settingsYAML has two compute pools and one SQL pipeline whose filter is
// a parameter.
const settingsYAML = `log: { level: error }
compute:
  small: { description: one core, parallelism: 1 }
  large: { parallelism: 4, max_concurrent_updates: 1 }
defaults: { trigger: manual }
pipelines:
  - name: shop
    sql: shop
    parameters: { smallest: { type: int, default: 0 } }
`

const settingsSQL = "-- keeps ids over {{smallest}}\n" +
	"CREATE STREAMING TABLE picked AS SELECT * FROM STREAM read_files('landing/', format => 'json') WHERE id > {{ smallest }};\n"

func settingsServer(t *testing.T, dir string) (*server.Server, string, func()) {
	t.Helper()
	cfg, err := config.Load(filepath.Join(dir, "stream.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	return serveDeploy(t, cfg)
}

type settingsReply struct {
	Saved     config.Overrides
	Effective struct {
		Trigger     config.TriggerSpec
		Compute     string
		Parallelism int
		Parameters  map[string]string
	}
	Sources    map[string]string
	Parameters []struct {
		Name, Value, Source string
		Referenced          bool
	}
	Missing     []string
	RunOverride *observe.RunOverride `json:"run_override"`
	Pools       []struct{ Name string }
	Error       string
}

// tableChange is one table's planned change in a reply.
type tableChange struct{ Table, Decision, Action, Category string }

type changeReply struct {
	DefinitionChanged bool `json:"definition_changed"`
	ComputeChanged    bool `json:"compute_changed"`
	NeedsFullRefresh  bool `json:"needs_full_refresh"`
	Changes           []tableChange
	RevertChanges     []tableChange `json:"revert_changes"`
	Warnings          []string
	UpdateID          string `json:"update_id"`
	Pending           bool
	Version           string
	SettingsHash      string `json:"settings_hash"`
	Message           string
	Error             string
}

func sendJSON(t *testing.T, method, url string, body any, out any) int {
	t.Helper()
	var reader *bytes.Reader
	if body != nil {
		data, err := json.Marshal(body)
		if err != nil {
			t.Fatal(err)
		}
		reader = bytes.NewReader(data)
	} else {
		reader = bytes.NewReader(nil)
	}
	request, err := http.NewRequestWithContext(t.Context(), method, url, reader)
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("Content-Type", "application/json")
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	if out != nil {
		if err := json.NewDecoder(response.Body).Decode(out); err != nil {
			t.Fatalf("%s %s: %v", method, url, err)
		}
	}
	return response.StatusCode
}

// rowsOf counts the rows of a table under the project's lake.
func rowsOf(t *testing.T, dir, name string) int {
	t.Helper()
	snapshot, err := table.Read(t.Context(), filepath.Join(dir, "_lake", name))
	if err != nil {
		return 0
	}
	return len(snapshot.Rows)
}

// waitDone waits for an update to end and checks that it completed.
func waitDone(t *testing.T, srv *server.Server, name, updateID string) observe.Update {
	t.Helper()
	number, err := strconv.ParseInt(updateID, 10, 64)
	if err != nil || number <= 0 {
		t.Fatalf("update id %q", updateID)
	}
	var update observe.Update
	waitFor(t, "update "+updateID, func() bool {
		var found bool
		update, found = srv.Recorder().Update(name, number)
		return found && update.Ended != nil
	})
	if update.State != observe.UpdateCompleted {
		t.Fatalf("update %s: %+v", updateID, update)
	}
	return update
}

// runAndWait asks for a run (with a body, or none) until the pipeline is
// free to take it, and waits for that update.
//
// A plain run answers with the control result, not an update id. Its
// update is the first one newer than the newest before the request,
// found in the update history, which keeps it once it ended. A run can
// open and end between two looks, so a wait for an open update could miss
// it.
func runAndWait(t *testing.T, srv *server.Server, base string, body any) changeReply {
	t.Helper()
	var reply changeReply
	var before int64
	waitFor(t, "a run to be taken", func() bool {
		before = newestUpdate(srv, "shop")
		reply = changeReply{}
		status := sendJSON(t, http.MethodPost, base+"/api/pipelines/shop/run", body, &reply)
		if status == http.StatusConflict && strings.Contains(reply.Error, "busy") {
			return false
		}
		if status != http.StatusAccepted {
			t.Fatalf("run %v: %d %+v", body, status, reply)
		}
		return true
	})
	if reply.UpdateID == "" {
		waitFor(t, "the run's update", func() bool {
			newest := newestUpdate(srv, "shop")
			if newest > before {
				reply.UpdateID = strconv.FormatInt(newest, 10)
			}
			return newest > before
		})
	}
	waitDone(t, srv, "shop", reply.UpdateID)
	return reply
}

// newestUpdate is the id of the pipeline's newest update, open or ended,
// or 0 when it has none.
func newestUpdate(srv *server.Server, name string) int64 {
	if updates := srv.Recorder().Updates(name, 0, 1); len(updates) > 0 {
		return updates[0].ID
	}
	return 0
}

func TestPipelineSettingsAPI(t *testing.T) {
	dir := t.TempDir()
	for path, text := range map[string]string{"stream.yaml": settingsYAML, "shop/shop.sql": settingsSQL,
		"landing/1.json": "{\"id\":1}\n{\"id\":200}\n{\"id\":300}\n"} {
		if err := os.MkdirAll(filepath.Dir(filepath.Join(dir, path)), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, path), []byte(text), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	t.Chdir(dir)
	srv, base, stop := settingsServer(t, dir)
	settingsURL := base + "/api/pipelines/shop/settings"

	runAndWait(t, srv, base, nil)
	if got := rowsOf(t, dir, "picked"); got != 3 {
		t.Fatalf("picked has %d rows, want 3 with smallest 0", got)
	}

	var view settingsReply
	if status := sendJSON(t, http.MethodGet, settingsURL, nil, &view); status != http.StatusOK {
		t.Fatalf("get: %d %+v", status, view)
	}
	if view.Effective.Parameters["smallest"] != "0" || view.Effective.Compute != "default" || view.Effective.Trigger.Kind != "manual" ||
		len(view.Parameters) != 1 || !view.Parameters[0].Referenced || view.Parameters[0].Source != "stream.yaml" ||
		view.Sources["trigger"] != "stream.yaml" || len(view.Pools) != 3 {
		t.Fatalf("settings: %+v", view)
	}

	// A dry run says what would change and saves nothing.
	var dry changeReply
	if status := sendJSON(t, http.MethodPut, settingsURL+"?dry_run=true", map[string]any{"parameters": map[string]string{"smallest": "100"}}, &dry); status != http.StatusOK ||
		!dry.DefinitionChanged || len(dry.Changes) != 1 || dry.Changes[0].Table != "picked" || dry.Changes[0].Decision != "recompute" {
		t.Fatalf("dry run: %d %+v", status, dry)
	}
	if _, err := os.Stat(filepath.Join(dir, "_lake", "_checkpoints", config.SettingsDir, "shop.json")); !os.IsNotExist(err) {
		t.Fatalf("a dry run saved the settings: %v", err)
	}
	if status := sendJSON(t, http.MethodPut, settingsURL, map[string]any{"parameters": map[string]string{"smallest": "1"}, "colour": "red"}, nil); status != http.StatusBadRequest {
		t.Fatalf("an unknown field: %d, want 400", status)
	}
	if status := sendJSON(t, http.MethodPut, settingsURL, map[string]any{"compute": "huge"}, nil); status != http.StatusBadRequest {
		t.Fatalf("an unknown pool: %d, want 400", status)
	}
	var typo changeReply
	if status := sendJSON(t, http.MethodPut, settingsURL, map[string]any{"parameters": map[string]string{"smalest": "1"}}, &typo); status != http.StatusBadRequest ||
		!strings.Contains(typo.Error, "{{smalest}}") || !strings.Contains(typo.Error, "{{smallest}}") {
		t.Fatalf("a parameter no SQL uses: %d %+v", status, typo)
	}
	if status := sendJSON(t, http.MethodPost, base+"/api/pipelines/shop/run", map[string]any{"parameters": map[string]string{"smalest": "1"}}, nil); status != http.StatusBadRequest {
		t.Fatalf("a run with a parameter no SQL uses: %d, want 400", status)
	}

	// Saving changes the definition through one update, and the file.
	var saved changeReply
	waitFor(t, "the settings to be saved", func() bool {
		saved = changeReply{}
		status := sendJSON(t, http.MethodPut, settingsURL, map[string]any{"parameters": map[string]string{"smallest": "100"}}, &saved)
		if status == http.StatusConflict && strings.Contains(saved.Error, "busy") {
			return false
		}
		if status != http.StatusOK {
			t.Fatalf("save: %d %+v", status, saved)
		}
		return true
	})
	waitDone(t, srv, "shop", saved.UpdateID)
	if got := rowsOf(t, dir, "picked"); got != 2 {
		t.Fatalf("picked has %d rows, want 2 with smallest 100", got)
	}
	if _, err := os.Stat(filepath.Join(dir, "_lake", "_checkpoints", config.SettingsDir, "shop.json")); err != nil {
		t.Fatalf("saved settings file: %v", err)
	}

	// A run with its own parameters uses them once: it says what the run
	// and the update after it recompute, and the saved settings are back
	// as soon as it ends.
	var planned changeReply
	if status := sendJSON(t, http.MethodPost, base+"/api/pipelines/shop/run?dry_run=true", map[string]any{"parameters": map[string]string{"smallest": "250"}}, &planned); status != http.StatusOK ||
		len(planned.Changes) != 1 || planned.Changes[0].Decision != "recompute" ||
		len(planned.RevertChanges) != 1 || planned.RevertChanges[0].Table != "picked" || planned.RevertChanges[0].Decision != "recompute" ||
		len(planned.Warnings) != 2 {
		t.Fatalf("a dry run with parameters: %d %+v", status, planned)
	}
	override := runAndWait(t, srv, base, map[string]any{"parameters": map[string]string{"smallest": "250"}})
	if !override.DefinitionChanged {
		t.Fatalf("run with parameters: %+v", override)
	}
	if got := rowsOf(t, dir, "picked"); got != 1 {
		t.Fatalf("picked has %d rows, want 1 after a run with smallest 250", got)
	}
	waitFor(t, "the saved settings to be back", func() bool {
		snapshot, _ := srv.Service().Snapshot("shop")
		return snapshot.RunOverride == nil
	})
	update, _ := srv.Recorder().Update("shop", mustInt(t, override.UpdateID))
	if update.Reason != "run with parameters smallest" || update.SettingsHash != override.SettingsHash || override.SettingsHash == "" {
		t.Fatalf("the run's reason %q and settings %q, want %q", update.Reason, update.SettingsHash, override.SettingsHash)
	}
	runAndWait(t, srv, base, nil)
	if got := rowsOf(t, dir, "picked"); got != 2 {
		t.Fatalf("picked has %d rows, want 2 once the saved settings are back", got)
	}

	// The trigger changes at once. The pool changes where updates wait,
	// and its parallelism changes the definition, which no table notices.
	var moved changeReply
	waitFor(t, "the move", func() bool {
		moved = changeReply{}
		status := sendJSON(t, http.MethodPut, settingsURL, map[string]any{"parameters": map[string]string{"smallest": "100"},
			"trigger": map[string]string{"kind": "every", "every": "1h"}, "compute": "large"}, &moved)
		if status == http.StatusConflict && strings.Contains(moved.Error, "busy") {
			return false
		}
		if status != http.StatusOK || !moved.DefinitionChanged || !moved.ComputeChanged || moved.UpdateID == "" ||
			len(moved.Changes) != 1 || moved.Changes[0].Decision != "unchanged" {
			t.Fatalf("trigger and compute: %d %+v", status, moved)
		}
		return true
	})
	waitDone(t, srv, "shop", moved.UpdateID)
	if trigger, _ := srv.Service().Trigger("shop"); trigger.String() != "every 1h0m0s" {
		t.Fatalf("trigger: %s", trigger)
	}
	if snapshot, _ := srv.Service().Snapshot("shop"); snapshot.Compute != "large" {
		t.Fatalf("compute: %q", snapshot.Compute)
	}
	stop()

	// Saved settings survive a restart.
	srv, base, stop = settingsServer(t, dir)
	if trigger, _ := srv.Service().Trigger("shop"); trigger.String() != "every 1h0m0s" {
		t.Fatalf("trigger after a restart: %s", trigger)
	}
	view = settingsReply{}
	sendJSON(t, http.MethodGet, base+"/api/pipelines/shop/settings", nil, &view)
	if view.Effective.Parameters["smallest"] != "100" || view.Effective.Compute != "large" || view.Effective.Parallelism != 4 ||
		view.Sources["parallelism"] != "compute" || view.Sources["trigger"] != "saved" {
		t.Fatalf("settings after a restart: %+v", view)
	}

	// Reset goes back to stream.yaml.
	var reset changeReply
	waitFor(t, "the reset", func() bool {
		reset = changeReply{}
		status := sendJSON(t, http.MethodDelete, base+"/api/pipelines/shop/settings", nil, &reset)
		if status == http.StatusConflict && strings.Contains(reset.Error, "busy") {
			return false
		}
		if status != http.StatusOK {
			t.Fatalf("reset: %d %+v", status, reset)
		}
		return true
	})
	if trigger, _ := srv.Service().Trigger("shop"); trigger.String() != "manual" {
		t.Fatalf("trigger after reset: %s", trigger)
	}
	if _, err := os.Stat(filepath.Join(dir, "_lake", "_checkpoints", config.SettingsDir, "shop.json")); !os.IsNotExist(err) {
		t.Fatalf("reset left the file: %v", err)
	}
	stop()
}

func mustInt(t *testing.T, text string) int64 {
	t.Helper()
	number, err := strconv.ParseInt(text, 10, 64)
	if err != nil {
		t.Fatal(err)
	}
	return number
}
