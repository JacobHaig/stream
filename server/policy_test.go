package server_test

import (
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// TestPolicySettingsAPI: the timeout, the retries and the priority are
// settings like the others: stream.yaml gives them, the saved layer
// changes them at once (no update runs), and the scheduler takes them.
func TestPolicySettingsAPI(t *testing.T) {
	dir := t.TempDir()
	yaml := strings.Replace(settingsYAML, "defaults: { trigger: manual }",
		"defaults: { trigger: manual, timeout: 30m, retries: { count: 2, on: [source] } }", 1)
	for path, text := range map[string]string{"stream.yaml": yaml, "shop/shop.sql": settingsSQL,
		"landing/1.json": "{\"id\":1}\n"} {
		if err := os.MkdirAll(filepath.Dir(filepath.Join(dir, path)), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, path), []byte(text), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	t.Chdir(dir)
	srv, base, _ := settingsServer(t, dir)
	settingsURL := base + "/api/pipelines/shop/settings"

	type policyView struct {
		Effective struct {
			Timeout  string
			Priority int
			Retries  *struct {
				Count *int
				Kinds []string `json:"on"`
			}
		}
		Sources map[string]string
		Error   string
	}
	var view policyView
	if status := sendJSON(t, http.MethodGet, settingsURL, nil, &view); status != http.StatusOK {
		t.Fatalf("get: %d %+v", status, view)
	}
	if view.Effective.Timeout != "30m" || view.Effective.Retries == nil || *view.Effective.Retries.Count != 2 ||
		view.Sources["timeout"] != "stream.yaml" || view.Sources["priority"] != "default" {
		t.Fatalf("settings: %+v", view)
	}

	var reply struct {
		DefinitionChanged bool `json:"definition_changed"`
		PolicyChanged     bool `json:"policy_changed"`
		UpdateID          string
		Error             string
	}
	body := map[string]any{"timeout": "0", "priority": 7, "retries": map[string]any{"count": 0}}
	if status := sendJSON(t, http.MethodPut, settingsURL, body, &reply); status != http.StatusOK ||
		reply.DefinitionChanged || !reply.PolicyChanged || reply.UpdateID != "" {
		t.Fatalf("put: %d %+v", status, reply)
	}
	snapshot, _ := srv.Service().Snapshot("shop")
	if snapshot.Priority != 7 {
		t.Fatalf("the scheduler has priority %d, want 7", snapshot.Priority)
	}
	view = policyView{}
	sendJSON(t, http.MethodGet, settingsURL, nil, &view)
	if view.Effective.Timeout != "" || view.Effective.Priority != 7 || *view.Effective.Retries.Count != 0 ||
		len(view.Effective.Retries.Kinds) != 0 || view.Sources["retries"] != "saved" {
		t.Fatalf("after the change: %+v", view)
	}

	if status := sendJSON(t, http.MethodPut, settingsURL, map[string]any{"retries": map[string]any{"on": []string{"waiting"}}}, &reply); status != http.StatusBadRequest ||
		!strings.Contains(reply.Error, `unknown failure kind "waiting"`) {
		t.Fatalf("bad kind: %d %+v", status, reply)
	}
	if status := sendJSON(t, http.MethodPost, base+"/api/pipelines/shop/run", map[string]any{"timeout": "1m"}, &reply); status != http.StatusBadRequest ||
		!strings.Contains(reply.Error, "not of one run") {
		t.Fatalf("a run with a timeout: %d %+v", status, reply)
	}
}
