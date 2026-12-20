package server_test

import (
	"errors"
	"io/fs"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/uhstray-io/stream/config"
)

// targetsYAML runs the shop pipeline of settingsYAML in two targets: dev
// takes saved settings, prod refuses them and keeps its own checkpoints.
const targetsYAML = settingsYAML + `targets:
  dev:
    storage: ./_dev
  prod:
    storage: ./_prod
    saved_settings: refuse
    pipelines:
      shop:
        compute: small
`

type driftReply struct {
	Target        string
	SavedSettings string `json:"saved_settings"`
	Pipelines     []struct {
		Pipeline string
		Drift    bool
		Applied  bool
		Changed  []config.Difference
		Same     []string
	}
	Drifted int
}

type patchReply struct {
	Pipeline, Target, Keys, YAML string
	Path                         []string
	Changed                      []config.Difference
	Applied                      bool
	Error                        string
}

// targetsProject writes the project of targetsYAML and changes to it.
func targetsProject(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	for path, text := range map[string]string{"stream.yaml": targetsYAML, "shop/shop.sql": settingsSQL,
		"landing/1.json": "{\"id\":1}\n"} {
		if err := os.MkdirAll(filepath.Dir(filepath.Join(dir, path)), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, path), []byte(text), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	t.Chdir(dir)
	return dir
}

func loadTarget(t *testing.T, dir, target string) *config.Config {
	t.Helper()
	cfg, err := config.Load(filepath.Join(dir, "stream.yaml"), config.WithTarget(target))
	if err != nil {
		t.Fatal(err)
	}
	return cfg
}

// TestTargetDriftAndPatch saves a setting under a target that allows it,
// and checks that the API shows the drift and the stream.yaml keys that
// promote it under that target.
func TestTargetDriftAndPatch(t *testing.T) {
	dir := targetsProject(t)
	_, base, _ := serveDeploy(t, loadTarget(t, dir, "dev"))
	settingsURL := base + "/api/pipelines/shop/settings"

	var info struct{ Target, SavedSettings string }
	if status := sendJSON(t, http.MethodGet, base+"/api/info", nil, &info); status != http.StatusOK || info.Target != "dev" {
		t.Fatalf("info: %d %+v", status, info)
	}
	var drift driftReply
	if sendJSON(t, http.MethodGet, base+"/api/settings/drift", nil, &drift); drift.Drifted != 0 || len(drift.Pipelines) != 0 || drift.Target != "dev" || drift.SavedSettings != "allow" {
		t.Fatalf("drift with nothing saved: %+v", drift)
	}

	var change changeReply
	if status := sendJSON(t, http.MethodPut, settingsURL, map[string]any{"trigger": map[string]string{"kind": "every", "every": "30s"},
		"compute": "default"}, &change); status != http.StatusOK {
		t.Fatalf("put: %d %+v", status, change)
	}
	var view struct {
		Target        string
		SavedSettings string `json:"saved_settings"`
		Drift         []config.Difference
	}
	if sendJSON(t, http.MethodGet, settingsURL, nil, &view); view.Target != "dev" || view.SavedSettings != "allow" ||
		len(view.Drift) != 1 || view.Drift[0].Setting != "trigger" || view.Drift[0].File != "manual" || view.Drift[0].Saved != "every 30s" {
		t.Fatalf("settings: %+v", view)
	}
	if sendJSON(t, http.MethodGet, base+"/api/settings/drift", nil, &drift); drift.Drifted != 1 || len(drift.Pipelines) != 1 ||
		!drift.Pipelines[0].Applied || strings.Join(drift.Pipelines[0].Same, ",") != "compute" {
		t.Fatalf("drift: %+v", drift)
	}
	var patch patchReply
	if status := sendJSON(t, http.MethodGet, settingsURL+"/patch", nil, &patch); status != http.StatusOK || patch.Target != "dev" ||
		strings.Join(patch.Path, ".") != "targets.dev.pipelines.shop" || patch.Keys != "trigger: { every: 30s }\n" ||
		!strings.Contains(patch.YAML, "targets:\n  dev:\n    pipelines:\n      shop:\n        trigger: { every: 30s }\n") {
		t.Fatalf("patch: %d %+v", status, patch)
	}
	if status := sendJSON(t, http.MethodGet, base+"/api/pipelines/nope/settings/patch", nil, &patch); status != http.StatusNotFound {
		t.Fatalf("patch of an unknown pipeline: %d", status)
	}
}

// TestTargetRefusesSavedSettings checks saved_settings: refuse: a saved
// file found at start does not apply but shows as drift, every save is
// refused, and a reset deletes the file.
func TestTargetRefusesSavedSettings(t *testing.T) {
	dir := targetsProject(t)
	saved := filepath.Join(dir, "_prod", "_checkpoints", config.SettingsDir, "shop.json")
	if err := os.MkdirAll(filepath.Dir(saved), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(saved, []byte(`{"version":1,"pipeline":"shop","updated_at":"2026-12-19T10:00:00Z","overrides":{"trigger":{"kind":"every","every":"1m"}}}`), 0o644); err != nil {
		t.Fatal(err)
	}
	_, base, _ := serveDeploy(t, loadTarget(t, dir, "prod"))
	settingsURL := base + "/api/pipelines/shop/settings"

	var view struct {
		SavedSettings string `json:"saved_settings"`
		Saved         config.Overrides
		Ignored       *config.Overrides
		Drift         []config.Difference
		Effective     struct {
			Trigger config.TriggerSpec
			Compute string
		}
	}
	if sendJSON(t, http.MethodGet, settingsURL, nil, &view); view.SavedSettings != "refuse" || !view.Saved.IsZero() || view.Ignored == nil ||
		view.Effective.Trigger.Kind != "manual" || view.Effective.Compute != "small" || len(view.Drift) != 1 {
		t.Fatalf("a refused saved file must not apply: %+v", view)
	}
	var drift driftReply
	if sendJSON(t, http.MethodGet, base+"/api/settings/drift", nil, &drift); drift.Drifted != 1 || drift.Pipelines[0].Applied {
		t.Fatalf("drift: %+v", drift)
	}
	var refused changeReply
	if status := sendJSON(t, http.MethodPut, settingsURL, map[string]any{"priority": 3}, &refused); status != http.StatusConflict ||
		!strings.Contains(refused.Error, "target prod refuses saved settings") {
		t.Fatalf("put under refuse: %d %+v", status, refused)
	}
	if status := sendJSON(t, http.MethodPost, settingsURL+"/rollback", map[string]any{"version": 0}, &refused); status != http.StatusConflict {
		t.Fatalf("rollback under refuse: %d %+v", status, refused)
	}
	var patch patchReply
	if sendJSON(t, http.MethodGet, settingsURL+"/patch", nil, &patch); patch.Applied || !strings.Contains(patch.YAML, "  prod:\n") {
		t.Fatalf("the patch of an ignored layer: %+v", patch)
	}
	var reset changeReply
	if status := sendJSON(t, http.MethodDelete, settingsURL, nil, &reset); status != http.StatusOK || !strings.Contains(reset.Message, "deleted") {
		t.Fatalf("reset under refuse: %d %+v", status, reset)
	}
	if _, err := os.Stat(saved); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("the saved file is still there: %v", err)
	}
	if sendJSON(t, http.MethodGet, base+"/api/settings/drift", nil, &drift); drift.Drifted != 0 {
		t.Fatalf("drift after the reset: %+v", drift)
	}
}
