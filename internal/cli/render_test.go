package cli

import (
	"bytes"
	"encoding/json"
	"path/filepath"
	"strings"
	"testing"
)

const renderQuery = "-- keeps rows over {{smallest}}\n" +
	"CREATE STREAMING TABLE picked AS SELECT *, '{{pipeline.name}}' AS source, {{token}} AS token FROM STREAM read_files('landing/', format => 'json')\n" +
	"WHERE id > {{smallest}} AND region = {{region}} AND who <> {{secret:render_key}};\n"

// render prints each file with its parameters bound to literals of their
// types from stream.yaml, the saved settings and --param, last one
// winning, masks secrets, and leaves comments alone.
func TestRender(t *testing.T) {
	t.Setenv("STREAM_SECRET_RENDER_KEY", "render-key-value")
	dir := settingsProject(t, "defaults: { parameters: { region: \"O'Neil\", token: \"{{secret:unset_here}}\" } }\n"+
		"pipelines: [{ name: picked, sql: picked, parameters: { smallest: { type: int, default: 10 } } }]\n",
		map[string]string{"picked": renderQuery})

	out := runCLI(t, "render", dir)
	for _, want := range []string{
		"-- pipeline picked: picked/picked.sql (pipeline.name='picked', region='O''Neil', smallest=10, token=<secret:unset_here>)",
		"-- keeps rows over {{smallest}}",
		"'picked' AS source, <secret:unset_here> AS token",
		"WHERE id > 10 AND region = 'O''Neil' AND who <> <secret:render_key>;",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("render output lacks %q:\n%s", want, out)
		}
	}

	// A saved setting wins over stream.yaml, and --param over both.
	write(t, filepath.Join(dir, "_lake", "_checkpoints", "_settings", "picked.json"),
		`{"version":1,"pipeline":"picked","updated_at":"2026-12-18T00:00:00Z","overrides":{"parameters":{"smallest":"20"}}}`)
	if out := runCLI(t, "render", dir); !strings.Contains(out, "WHERE id > 20 AND") {
		t.Errorf("render with a saved value:\n%s", out)
	}
	var files []renderedFile
	if err := json.Unmarshal([]byte(runCLI(t, "render", dir, "--param", "smallest=30", "--json")), &files); err != nil {
		t.Fatal(err)
	}
	if len(files) != 1 || files[0].Parameters["smallest"] != "30" || !strings.Contains(files[0].SQL, "WHERE id > 30 AND") {
		t.Errorf("render --json --param smallest=30: %+v", files)
	}
	if strings.Contains(out, "render-key-value") {
		t.Errorf("render shows a secret:\n%s", out)
	}
	var stdout, stderr bytes.Buffer
	if code := Main(t.Context(), []string{"render", dir, "--param", "smallest=ten"}, &stdout, &stderr); code != 1 ||
		!strings.Contains(stderr.String(), `"ten" is not an int`) {
		t.Errorf("render with a value that is not an int exited %d, stderr:\n%s", code, &stderr)
	}
}

func TestRenderErrors(t *testing.T) {
	dir := settingsProject(t, "pipelines: [{ name: picked, sql: picked }]\n", map[string]string{"picked": renderQuery})
	var stdout, stderr bytes.Buffer
	if code := Main(t.Context(), []string{"render", dir}, &stdout, &stderr); code != 1 ||
		!strings.Contains(stderr.String(), "{{smallest}} is not set") {
		t.Errorf("render with unset parameters exited %d, stderr:\n%s", code, &stderr)
	}
	stderr.Reset()
	if code := Main(t.Context(), []string{"render", dir, "--param", "smallest=1", "--param", "region=eu", "--param", "token=t", "--pipeline", "other"},
		&stdout, &stderr); code != 2 || !strings.Contains(stderr.String(), `no pipeline is named "other"`) {
		t.Errorf("render of an unknown pipeline exited %d, stderr:\n%s", code, &stderr)
	}
}
