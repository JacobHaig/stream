package cli

import (
	"encoding/json"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/uhstray-io/stream/config"
)

// targetsCommandYAML is settingsCommandYAML with two targets: dev with
// its own lake, prod with its own lake and pool, refusing saved settings.
const targetsCommandYAML = settingsCommandYAML + `targets:
  dev:
    storage: ./_dev
  prod:
    storage: ./_prod
    saved_settings: refuse
    compute:
      large: { parallelism: 16 }
    pipelines:
      shop:
        trigger: manual
`

// TestTargetCommands checks --target and STREAM_TARGET on config show,
// config targets, validate and run.
func TestTargetCommands(t *testing.T) {
	isolateServerEnv(t)
	t.Setenv(config.TargetEnv, "")
	dir := settingsProject(t, targetsCommandYAML, map[string]string{"shop": settingsCommandSQL})

	code, out, errText := runCommand(t, "config", "show", "--target", "prod")
	if code != 0 || !strings.Contains(out, "# The file with target prod merged in (targets: dev, prod).") ||
		!strings.Contains(out, `storage: "`+filepath.Join(dir, "_prod")+`"`) || !strings.Contains(out, "saved_settings: refuse") ||
		!strings.Contains(out, "    trigger: manual") || !regexp.MustCompile(`large:\n    parallelism: 16`).MatchString(out) {
		t.Fatalf("config show --target prod: exit %d\n%s%s", code, out, errText)
	}
	if code, out, _ := runCommand(t, "config", "show"); code != 0 || !strings.Contains(out, "# The file with no target") ||
		!strings.Contains(out, "trigger: { every: 50ms }") {
		t.Errorf("config show: exit %d\n%s", code, out)
	}
	t.Setenv(config.TargetEnv, "dev")
	if code, out, _ := runCommand(t, "config", "show"); code != 0 || !strings.Contains(out, filepath.Join(dir, "_dev")) {
		t.Errorf("config show with STREAM_TARGET: exit %d\n%s", code, out)
	}
	if code, out, _ := runCommand(t, "config", "targets"); code != 0 || out != "* dev\n  prod\n" {
		t.Errorf("config targets: exit %d\n%q", code, out)
	}
	if code, out, _ := runCommand(t, "config", "show", "--target", ""); code != 0 || !strings.Contains(out, "# The file with no target") {
		t.Errorf("--target \"\" must win over STREAM_TARGET: exit %d\n%s", code, out)
	}
	t.Setenv(config.TargetEnv, "")
	if code, _, errText := runCommand(t, "config", "show", "--target", "staging"); code != 1 || !strings.Contains(errText, `unknown target "staging" (targets: dev, prod)`) {
		t.Errorf("an unknown target: exit %d\n%s", code, errText)
	}
	if code, out, errText := runCommand(t, "validate", ".", "--target", "prod"); code != 0 {
		t.Errorf("validate --target prod: exit %d\n%s%s", code, out, errText)
	}
	folder := t.TempDir()
	write(t, filepath.Join(folder, "shop", "shop.sql"), settingsCommandSQL)
	if code, _, errText := runCommand(t, "validate", folder, "--target", "prod"); code != 1 || !strings.Contains(errText, "has no stream.yaml, so it has no targets") {
		t.Errorf("a target for a folder with no stream.yaml: exit %d\n%s", code, errText)
	}
}

// TestTargetOnEveryProjectCommand checks that check, diff, tag and
// contract take --target, as the other commands that load a project do:
// an unknown target is the error, not the flag.
func TestTargetOnEveryProjectCommand(t *testing.T) {
	isolateServerEnv(t)
	t.Setenv(config.TargetEnv, "")
	settingsProject(t, targetsCommandYAML, map[string]string{"shop": settingsCommandSQL})
	for _, command := range [][]string{
		{"check", "."},
		{"diff", "orders", ".", "--from", "1"},
		{"tag", "list", "orders", "."},
		{"contract", "diff", "."},
		{"contract", "quality", "."},
	} {
		code, out, errText := runCommand(t, append(command, "--target", "staging")...)
		if code != 1 || !strings.Contains(errText+out, `unknown target "staging" (targets: dev, prod)`) {
			t.Errorf("%s --target staging: exit %d\n%s%s", strings.Join(command, " "), code, out, errText)
		}
	}
	if code, out, errText := runCommand(t, "contract", "diff", ".", "--target", "prod"); code != 0 {
		t.Errorf("contract diff --target prod: exit %d\n%s%s", code, out, errText)
	}
}

// TestTargetSettingsFromFiles checks drift and export without a server:
// each target reads the saved settings under its own checkpoints, and a
// target that refuses them lists them as not applied.
func TestTargetSettingsFromFiles(t *testing.T) {
	isolateServerEnv(t)
	t.Setenv(config.TargetEnv, "")
	dir := settingsProject(t, targetsCommandYAML, map[string]string{"shop": settingsCommandSQL})
	if code, out, _ := runCommand(t, "settings", "drift", "--target", "dev"); code != 0 || !strings.Contains(out, "no drift") {
		t.Fatalf("drift with nothing saved: exit %d\n%s", code, out)
	}
	devFile := filepath.Join(dir, "_dev", "_checkpoints", config.SettingsDir, "shop.json")
	write(t, devFile, `{"version":1,"pipeline":"shop","updated_at":"2026-12-19T10:00:00Z","overrides":{"compute":"large","parameters":{"min_amount":"20"}}}`)
	code, out, _ := runCommand(t, "settings", "drift", "--target", "dev")
	if code != 1 || !strings.Contains(out, "from stream.yaml (target dev)") || !regexp.MustCompile(`shop\s+compute\s+small\s+large`).MatchString(out) {
		t.Errorf("drift --target dev: exit %d\n%s", code, out)
	}
	if code, out, _ := runCommand(t, "settings", "drift"); code != 0 {
		t.Errorf("the file with no target keeps its saved settings under _lake: exit %d\n%s", code, out)
	}
	code, out, _ = runCommand(t, "settings", "export", "shop", "--target", "dev")
	if code != 0 || !strings.Contains(out, "targets:\n  dev:\n    pipelines:\n      shop:\n        compute: \"large\"\n        parameters:\n          min_amount: { type: int, default: \"20\" }\n") {
		t.Errorf("export --target dev: exit %d\n%s", code, out)
	}

	prodFile := filepath.Join(dir, "_prod", "_checkpoints", config.SettingsDir, "shop.json")
	write(t, prodFile, `{"version":1,"pipeline":"shop","updated_at":"2026-12-19T10:00:00Z","overrides":{"trigger":{"kind":"every","every":"1m"}}}`)
	code, out, _ = runCommand(t, "settings", "drift", "--target", "prod", "--json")
	var answer driftAnswer
	if code != 1 || json.Unmarshal([]byte(out), &answer) != nil || answer.Drifted != 1 || answer.Pipelines[0].Applied ||
		answer.SavedSettings != config.SavedSettingsRefuse || answer.Pipelines[0].Changed[0].File != "manual" {
		t.Errorf("drift --target prod --json: exit %d\n%s", code, out)
	}
	if code, out, _ := runCommand(t, "settings", "show", "shop", "--target", "prod"); code != 0 || !strings.Contains(out, "no saved settings: stream.yaml applies") {
		t.Errorf("show --target prod: a refused layer must not apply: exit %d\n%s", code, out)
	}
}
