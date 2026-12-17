package server_test

import (
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"github.com/uhstray-io/stream/config"
	"github.com/uhstray-io/stream/engine"
	"github.com/uhstray-io/stream/internal/sqlproject"
	"github.com/uhstray-io/stream/server"
)

func TestEditorChangesCompareSavedSQL(t *testing.T) {
	initial, project := editorServer(t)
	document := editorDocument("landing/orders")
	body := map[string]any{"document": document}
	check := func(base string, want string) {
		t.Helper()
		response := postEditor(t, base, "/api/editor/changes", body)
		result := decodeEditor[struct {
			Changes []struct{ Table, Decision, Reason string }
			Error   string
		}](t, response)
		if response.StatusCode != http.StatusOK || len(result.Changes) != 1 || result.Changes[0].Table != "big_orders" || result.Changes[0].Decision != want || result.Changes[0].Reason == "" {
			t.Fatalf("want %s, got %s %+v", want, response.Status, result)
		}
	}
	check(initial.URL, "new")
	for _, name := range []string{"shop", "_editor", "_lake"} {
		if _, err := os.Stat(filepath.Join(project, name)); !os.IsNotExist(err) {
			t.Fatalf("draft preview created %s: %v", name, err)
		}
	}
	response := postEditor(t, initial.URL, "/api/editor/save", body)
	if response.StatusCode != http.StatusOK {
		t.Fatalf("save: %s %v", response.Status, decodeEditor[any](t, response))
	}
	cfg, err := config.Discover(project)
	if err != nil {
		t.Fatal(err)
	}
	cfg.Pipelines[0].RefreshPolicy = "new_data_only"
	loaded, err := sqlproject.FromConfig(cfg, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Chdir(project)
	runner := engine.New(engine.Checkpoints(cfg.Checkpoints))
	if err := runner.Add(loaded.Pipelines[0], engine.Triggered()); err != nil {
		t.Fatal(err)
	}
	if err := runner.Run(t.Context()); err != nil {
		t.Fatal(err)
	}
	configured, err := server.FromConfig(cfg, server.Dashboard(), server.NoSignals(), server.Logger(quiet()), server.Token(""))
	if err != nil {
		t.Fatal(err)
	}
	live := httptest.NewServer(configured.Handler())
	defer live.Close()
	check(live.URL, "unchanged")
	nodes := document["nodes"].([]map[string]any)
	nodes[1]["fields"].(map[string]string)["condition"] = "amount > 900"
	check(live.URL, "new_data_only")
	nodes[1]["fields"].(map[string]string)["condition"] = "missing_column > 900"
	invalid := postEditor(t, live.URL, "/api/editor/changes", body)
	if invalid.StatusCode != http.StatusUnprocessableEntity {
		t.Fatalf("invalid draft: %s", invalid.Status)
	}
}

func TestEditorChangesRejectInvalidRequests(t *testing.T) {
	service, _ := editorServer(t)
	for _, document := range []any{nil, map[string]any{"pipeline": "../shop"}, map[string]any{"pipeline": "shop", "nodes": []any{nil}}} {
		response := postEditor(t, service.URL, "/api/editor/changes", map[string]any{"document": document})
		if response.StatusCode != http.StatusBadRequest {
			t.Errorf("%v: %s", document, response.Status)
		}
	}
}

func TestEditorSaveRequiresOutput(t *testing.T) {
	service, project := editorServer(t)
	document := editorDocument("landing/orders")
	body := map[string]any{"document": document}
	response := postEditor(t, service.URL, "/api/editor/save", body)
	if response.StatusCode != http.StatusOK {
		t.Fatalf("save = %s", response.Status)
	}
	saved := decodeEditor[struct{ Revision, SQL string }](t, response)
	body["base_revision"] = saved.Revision
	document["nodes"] = document["nodes"].([]map[string]any)[:2]
	document["edges"] = document["edges"].([]map[string]any)[:1]
	refused := postEditor(t, service.URL, "/api/editor/save", body)
	if refused.StatusCode != http.StatusConflict {
		t.Fatalf("save without an output = %s", refused.Status)
	}
	written, err := os.ReadFile(filepath.Join(project, "shop", "shop.sql"))
	if err != nil || string(written) != saved.SQL {
		t.Fatalf("original SQL changed: %v %s", err, written)
	}
}
