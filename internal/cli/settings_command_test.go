package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/uhstray-io/stream/config"
	"github.com/uhstray-io/stream/observe"
)

// The tests of `stream settings`, and of the check of saved settings in
// `stream validate`.

const settingsCommandYAML = `compute:
  small: { parallelism: 2 }
  large: { parallelism: 4 }
pipelines:
  - name: shop
    sql: shop
    compute: small
    trigger: { every: 50ms }
    parameters: { min_amount: { type: int, default: 10 }, region: us }
`

const settingsCommandSQL = "CREATE STREAMING TABLE orders AS SELECT * FROM STREAM read_files('landing/', format => 'json') WHERE amount > {{min_amount}};\n"

// runCommand runs the stream command and returns its exit code, stdout and
// stderr.
func runCommand(t *testing.T, args ...string) (int, string, string) {
	t.Helper()
	var stdout, stderr bytes.Buffer
	code := Main(t.Context(), args, &stdout, &stderr)
	return code, stdout.String(), stderr.String()
}

// saveSettings writes a saved settings file as `stream serve` does.
func saveSettings(t *testing.T, dir, pipeline, overrides string) string {
	t.Helper()
	path := filepath.Join(dir, "_lake", "_checkpoints", config.SettingsDir, pipeline+".json")
	write(t, path, `{"version":1,"pipeline":"`+pipeline+`","updated_at":"2026-12-18T23:19:24Z","overrides":`+overrides+`}`)
	return path
}

func isolateServerEnv(t *testing.T) {
	t.Setenv(ServerEnv, "")
	t.Setenv(config.AuthTokenEnv, "")
}

// Without a server, show, diff and export read stream.yaml and the saved
// file, and say where each setting comes from.
func TestSettingsFromFiles(t *testing.T) {
	isolateServerEnv(t)
	dir := settingsProject(t, settingsCommandYAML, map[string]string{"shop": settingsCommandSQL})

	code, out, errText := runCommand(t, "settings", "show", "shop")
	if code != 0 || !strings.Contains(out, "no saved settings: stream.yaml applies") {
		t.Fatalf("show with nothing saved: exit %d\n%s%s", code, out, errText)
	}
	if code, out, _ := runCommand(t, "settings", "diff", "shop", "--exit-code"); code != 0 || !strings.Contains(out, "no saved settings") {
		t.Errorf("diff with nothing saved: exit %d\n%s", code, out)
	}

	saveSettings(t, dir, "shop", `{"trigger":{"kind":"every","every":"30s"},"compute":"large","parameters":{"min_amount":"100"},"ingestion":{"mode":"permissive"}}`)
	code, out, errText = runCommand(t, "settings", "show", "shop", dir)
	if code != 0 {
		t.Fatalf("show: exit %d\n%s%s", code, out, errText)
	}
	for _, want := range []*regexp.Regexp{
		regexp.MustCompile(`trigger\s+every 30s\s+saved\s+every 50ms`),
		regexp.MustCompile(`compute\s+large\s+saved\s+small`),
		regexp.MustCompile(`parallelism\s+4\s+compute\s+2`),
		regexp.MustCompile(`ingestion.mode\s+permissive\s+saved`),
		regexp.MustCompile(`parameters.min_amount \(int\)\s+100\s+saved\s+10`),
		regexp.MustCompile(`parameters.region \(string\) \(unused\)\s+us\s+stream.yaml`),
	} {
		if !want.MatchString(out) {
			t.Errorf("show has no line like %s:\n%s", want, out)
		}
	}

	code, out, _ = runCommand(t, "settings", "diff", "shop", "--exit-code")
	if code != 1 || !strings.Contains(out, "the saved settings change 4 settings of stream.yaml") ||
		!regexp.MustCompile(`parameters.min_amount\s+10\s+100`).MatchString(out) || strings.Contains(out, "region") {
		t.Errorf("diff --exit-code: exit %d, want 1 and the four changed settings:\n%s", code, out)
	}
	code, out, _ = runCommand(t, "settings", "diff", "shop", "--json")
	var diff struct {
		Changed []settingsDiff `json:"changed"`
	}
	if code != 0 || json.Unmarshal([]byte(out), &diff) != nil || len(diff.Changed) != 4 || diff.Changed[0].Setting != "trigger" {
		t.Errorf("diff --json: exit %d\n%s", code, out)
	}

	code, out, _ = runCommand(t, "settings", "show", "shop", "--json")
	var document settingsDocument
	if code != 0 || json.Unmarshal([]byte(out), &document) != nil || document.Saved.Compute == nil || *document.Saved.Compute != "large" {
		t.Errorf("show --json: exit %d\n%s", code, out)
	}

	// set and reset need a server.
	if code, _, errText := runCommand(t, "settings", "set", "shop", "--param", "min_amount=5"); code != 2 || !strings.Contains(errText, "needs a running server") {
		t.Errorf("set without a server: exit %d\n%s", code, errText)
	}
	if code, _, errText := runCommand(t, "settings", "show", "shop", "--param", "min_amount=5"); code != 2 || !strings.Contains(errText, "only set takes") {
		t.Errorf("show with a change: exit %d\n%s", code, errText)
	}
	if code, _, _ := runCommand(t, "settings", "show", "nope"); code != 1 {
		t.Errorf("show of an unknown pipeline: exit %d, want 1", code)
	}
}

// The YAML that export prints, put in the pipeline's entry, gives the
// pipeline the settings the saved layer gave it.
func TestSettingsExportRoundTrip(t *testing.T) {
	isolateServerEnv(t)
	dir := settingsProject(t, settingsCommandYAML, map[string]string{"shop": settingsCommandSQL})
	saveSettings(t, dir, "shop", `{"trigger":{"kind":"cron","cron":"0 6 * * *","timezone":"Europe/Paris"},"compute":"large",`+
		`"parallelism":3,"refresh_policy":"new_data_only","schema_evolution":"rescue","on_violation":"drop","lineage_capture":true,`+
		`"ingestion":{"mode":"permissive","skip_mode":"file","chunk_retries":5,"schema_policy":"evolve","memory_bound":"256MiB"},`+
		`"parameters":{"min_amount":"25","region":"it's \"${odd}\""}}`)
	code, out, errText := runCommand(t, "settings", "export", "shop", "--json")
	var patch patchAnswer
	if code != 0 || json.Unmarshal([]byte(out), &patch) != nil || !patch.Applied {
		t.Fatalf("export: exit %d\n%s%s", code, out, errText)
	}
	exported := patch.Keys
	if code, text, _ := runCommand(t, "settings", "export", "shop"); code != 0 || !strings.Contains(text, "pipelines:\n  - name: shop\n    trigger: ") {
		t.Fatalf("export as YAML: exit %d\n%s", code, text)
	}
	want, err := localSettings(t.Context(), dir, "shop", "", targetFlag{})
	if err != nil {
		t.Fatal(err)
	}

	// The entry with the exported keys in place of its own.
	var entry strings.Builder
	entry.WriteString("compute:\n  small: { parallelism: 2 }\n  large: { parallelism: 4 }\npipelines:\n  - name: shop\n    sql: shop\n")
	for line := range strings.SplitSeq(strings.TrimRight(exported, "\n"), "\n") {
		if !strings.HasPrefix(line, "#") {
			entry.WriteString("    " + line + "\n")
		}
	}
	other := t.TempDir()
	write(t, filepath.Join(other, "stream.yaml"), entry.String())
	write(t, filepath.Join(other, "shop", "shop.sql"), settingsCommandSQL)
	got, err := localSettings(t.Context(), other, "shop", "", targetFlag{})
	if err != nil {
		t.Fatalf("the exported YAML does not load: %v\n%s", err, entry.String())
	}
	wantValues, gotValues := flatSettings(want.Effective), flatSettings(got.File)
	for field, value := range wantValues {
		if gotValues[field] != value {
			t.Errorf("%s: stream.yaml with the export gives %q, the saved settings %q\n%s", field, gotValues[field], value, entry.String())
		}
	}
	if len(gotValues) != len(wantValues) {
		t.Errorf("the export gives %v, want %v", gotValues, wantValues)
	}

	if code, out, _ := runCommand(t, "settings", "export", "shop", other); code != 0 || !strings.Contains(out, "nothing to promote") {
		t.Errorf("export with nothing saved: exit %d\n%s", code, out)
	}
}

// validate fails on saved settings that name a pool that is gone, and
// warns about a saved parameter that no SQL file uses.
func TestValidateChecksSavedSettings(t *testing.T) {
	isolateServerEnv(t)
	dir := settingsProject(t, settingsCommandYAML, map[string]string{"shop": settingsCommandSQL})
	path := saveSettings(t, dir, "shop", `{"parameters":{"min_amount":"100","typo":"1"}}`)
	code, out, errText := runCommand(t, "validate", dir)
	if code != 0 || !strings.Contains(out, "warning: pipeline shop: the saved parameter typo is used by no SQL file") {
		t.Errorf("validate with an unused saved parameter: exit %d, want 0 and a warning\n%s%s", code, out, errText)
	}
	saveSettings(t, dir, "shop", `{"compute":"gone"}`)
	code, out, _ = runCommand(t, "validate", dir, "--json")
	var rep report
	if err := json.Unmarshal([]byte(out), &rep); err != nil {
		t.Fatal(err)
	}
	if code != 1 || rep.OK || len(rep.Errors) != 1 || !strings.Contains(rep.Errors[0], `unknown compute pool "gone"`) ||
		!strings.Contains(rep.Errors[0], path) {
		t.Errorf("validate with a pool that is gone: exit %d, errors %q", code, rep.Errors)
	}
	write(t, path, `{"version":99}`)
	if code, out, _ := runCommand(t, "validate", dir); code != 1 || !strings.Contains(out, "version 99") {
		t.Errorf("validate with a saved file of another version: exit %d\n%s", code, out)
	}
}

// startServe runs `stream serve` on a free port of 127.0.0.1 until the
// test ends, and returns its URL once the pipeline has completed an
// update.
func startServe(t *testing.T, dir, pipeline string) string {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	stdout, stderr := &syncBuffer{}, &syncBuffer{}
	code := make(chan int, 1)
	go func() { code <- Main(ctx, []string{"serve", dir, "--addr", "127.0.0.1:0"}, stdout, stderr) }()
	t.Cleanup(func() {
		cancel()
		select {
		case <-code:
		case <-time.After(30 * time.Second):
			t.Errorf("serve did not stop\n%s", stderr)
		}
	})
	address := regexp.MustCompile(`dashboard\s+(http://127\.0\.0\.1:\d+)/`)
	var base string
	waitUntil(t, pipeline+" completes an update", 20*time.Second, func() bool {
		select {
		case exit := <-code:
			t.Fatalf("serve exited with %d\n%s\n%s", exit, stdout, stderr)
		default:
		}
		found := address.FindStringSubmatch(stdout.String())
		if found == nil {
			return false
		}
		base = found[1]
		request, _ := http.NewRequest(http.MethodGet, base+"/api/pipelines/"+pipeline, nil)
		request.Header.Set("Authorization", "Bearer settings-test-token")
		response, err := http.DefaultClient.Do(request)
		if err != nil {
			return false
		}
		defer response.Body.Close()
		var detail observe.PipelineDetail
		return response.StatusCode == http.StatusOK && json.NewDecoder(response.Body).Decode(&detail) == nil &&
			detail.LastUpdate != nil && detail.LastUpdate.State == "completed"
	})
	return base
}

// waitIdle waits until the pipeline has no update running or queued.
func waitIdle(t *testing.T, base, pipeline string) {
	t.Helper()
	waitUntil(t, pipeline+" is idle", 20*time.Second, func() bool {
		request, _ := http.NewRequest(http.MethodGet, base+"/api/pipelines/"+pipeline, nil)
		request.Header.Set("Authorization", "Bearer settings-test-token")
		response, err := http.DefaultClient.Do(request)
		if err != nil {
			return false
		}
		defer response.Body.Close()
		var detail observe.PipelineDetail
		return json.NewDecoder(response.Body).Decode(&detail) == nil && detail.CurrentUpdate == nil && detail.Queued == nil &&
			detail.State != "running" && detail.State != "queued"
	})
}

// Against a running server: show and diff ask it, set merges a change
// into the saved layer and shows each table's decision, a dry run saves
// nothing, and reset forgets the saved layer.
func TestSettingsAgainstServer(t *testing.T) {
	isolateServerEnv(t)
	dir := settingsProject(t, settingsCommandYAML+"server: { auth_token: settings-test-token }\n", map[string]string{"shop": settingsCommandSQL})
	land(t, dir, "1.json", `{"id":1,"amount":5}`, `{"id":2,"amount":50}`, `{"id":3,"amount":500}`)
	base := startServe(t, dir, "shop")
	savedFile := filepath.Join(dir, "_lake", "_checkpoints", config.SettingsDir, "shop.json")
	remote := []string{"--server", strings.TrimPrefix(base, "http://"), "--token", "settings-test-token"}
	// A definition change needs the pipeline idle, and its trigger looks
	// at the source every 50ms: try again while the server says busy.
	settings := func(args ...string) (int, string, string) {
		t.Helper()
		for attempt := 0; ; attempt++ {
			code, out, errText := runCommand(t, append(append([]string{"settings"}, args...), remote...)...)
			if code != 1 || !strings.Contains(errText, "pipeline busy") || attempt == 200 {
				return code, out, errText
			}
			time.Sleep(25 * time.Millisecond)
		}
	}

	if code, _, errText := runCommand(t, "settings", "show", "shop", "--server", base); code != 1 || !strings.Contains(errText, "401") ||
		!strings.Contains(errText, "STREAM_TOKEN") {
		t.Errorf("show without the token: exit %d\n%s", code, errText)
	}
	code, out, errText := settings("show", "shop")
	if code != 0 || !regexp.MustCompile(`compute\s+small\s+stream.yaml`).MatchString(out) || strings.Contains(out, "read from the files") {
		t.Fatalf("show: exit %d\n%s%s", code, out, errText)
	}

	code, out, errText = settings("set", "shop", "--param", "min_amount=100", "--dry-run")
	if code != 0 || !strings.Contains(out, "dry run of set for pipeline shop: nothing saved") ||
		!regexp.MustCompile(`definition changes\s+yes`).MatchString(out) || !regexp.MustCompile(`orders\s+recompute`).MatchString(out) {
		t.Fatalf("set --dry-run: exit %d\n%s%s", code, out, errText)
	}
	if _, err := os.Stat(savedFile); !os.IsNotExist(err) {
		t.Fatalf("a dry run saved a file: %v", err)
	}

	code, out, errText = settings("set", "shop", "--param", "min_amount=100", "--trigger", "every", "--every", "1h")
	if code != 0 || !strings.Contains(out, "pipeline shop: saved") || !regexp.MustCompile(`trigger changes\s+yes`).MatchString(out) {
		t.Fatalf("set: exit %d\n%s%s", code, out, errText)
	}
	// A second set keeps what the first one saved. A definition change
	// needs the pipeline idle, so wait for the update the first one queued.
	waitIdle(t, base, "shop")
	code, out, errText = settings("set", "shop", "--compute", "large", "--json")
	var result settingsResult
	if code != 0 || json.Unmarshal([]byte(out), &result) != nil || !result.DefinitionChanged {
		t.Fatalf("set --compute --json: exit %d\n%s%s", code, out, errText)
	}
	data, err := os.ReadFile(savedFile)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{`"min_amount":"100"`, `"every":"1h"`, `"compute":"large"`} {
		if !strings.Contains(string(data), want) {
			t.Errorf("the saved file has no %s:\n%s", want, data)
		}
	}

	code, out, _ = settings("diff", "shop")
	if code != 0 || !strings.Contains(out, "change 3 settings") || !regexp.MustCompile(`compute\s+small\s+large`).MatchString(out) {
		t.Errorf("diff: exit %d\n%s", code, out)
	}
	code, out, _ = settings("export", "shop")
	if code != 0 || !strings.Contains(out, "trigger: { every: 1h }") || !strings.Contains(out, `min_amount: { type: int, default: "100" }`) {
		t.Errorf("export: exit %d\n%s", code, out)
	}
	// The files tell the same story as the server.
	if code, local, _ := runCommand(t, "settings", "diff", "shop", dir); code != 0 || !strings.Contains(local, "change 3 settings") {
		t.Errorf("diff from the files: exit %d\n%s", code, local)
	}
	// drift fails while the saved settings differ from stream.yaml, from
	// the server and from the files.
	if code, out, _ := settings("drift"); code != 1 || !strings.Contains(out, "1 pipeline drifts with saved settings from stream.yaml") ||
		!regexp.MustCompile(`shop\s+compute\s+small\s+large`).MatchString(out) {
		t.Errorf("drift: exit %d\n%s", code, out)
	}
	if code, local, _ := runCommand(t, "settings", "drift", dir); code != 1 || !strings.Contains(local, "1 pipeline drifts") {
		t.Errorf("drift from the files: exit %d\n%s", code, local)
	}
	if code, _, errText := settings("drift", "--target", "prod"); code != 1 || !strings.Contains(errText, "the server runs no target") {
		t.Errorf("drift for another target: exit %d\n%s", code, errText)
	}

	// A typo in a parameter name is refused by the server.
	if code, _, errText := settings("set", "shop", "--param", "min_amout=1"); code != 1 || !strings.Contains(errText, "400") ||
		!strings.Contains(errText, "min_amout") {
		t.Errorf("set of an unused parameter: exit %d\n%s", code, errText)
	}

	waitIdle(t, base, "shop")
	code, out, errText = settings("set", "shop", "--unset", "trigger", "--unset", "parameters.min_amount")
	if code != 0 {
		t.Fatalf("set --unset: exit %d\n%s%s", code, out, errText)
	}
	if data, _ := os.ReadFile(savedFile); strings.Contains(string(data), "trigger") || strings.Contains(string(data), "min_amount") ||
		!strings.Contains(string(data), "large") {
		t.Errorf("after --unset the saved file is:\n%s", data)
	}

	if code, out, _ := settings("reset", "shop", "--dry-run"); code != 0 || !strings.Contains(out, "dry run of reset") {
		t.Errorf("reset --dry-run: exit %d\n%s", code, out)
	}
	if _, err := os.Stat(savedFile); err != nil {
		t.Errorf("reset --dry-run removed the file: %v", err)
	}
	waitIdle(t, base, "shop")
	if code, out, errText := settings("reset", "shop"); code != 0 {
		t.Fatalf("reset: exit %d\n%s%s", code, out, errText)
	}
	if _, err := os.Stat(savedFile); !os.IsNotExist(err) {
		t.Errorf("reset kept the saved file: %v", err)
	}
	if code, out, _ := settings("diff", "shop", "--exit-code"); code != 0 || !strings.Contains(out, "no saved settings") {
		t.Errorf("diff after reset: exit %d\n%s", code, out)
	}
}

// A change that is refused because a table would need a full refresh
// prints what each table would do, and exits 1.
func TestSettingsSetPrintsARefusedChange(t *testing.T) {
	isolateServerEnv(t)
	fake := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		writer.Header().Set("Content-Type", "application/json")
		if request.Method == http.MethodGet {
			writer.Write([]byte(`{"pipeline":"shop","saved":{"compute":"large"},"file":{},"effective":{},"parameters":[],"missing":[]}`))
			return
		}
		var body config.Overrides
		if err := json.NewDecoder(request.Body).Decode(&body); err != nil || body.Compute == nil || *body.Compute != "large" ||
			body.RefreshPolicy == nil || request.URL.Query().Get("full_refresh") != "" {
			http.Error(writer, `{"error":"the command did not merge the change"}`, http.StatusBadRequest)
			return
		}
		writer.WriteHeader(http.StatusConflict)
		writer.Write([]byte(`{"pipeline":"shop","dry_run":false,"definition_changed":true,"compute_changed":false,` +
			`"changes":[{"table":"orders","decision":"breaking","reason":"column amount changed type from Int to String"}],` +
			`"needs_full_refresh":true,"message":"a table's change is breaking: save with full_refresh=true to rebuild the pipeline's tables"}`))
	}))
	defer fake.Close()
	code, out, errText := runCommand(t, "settings", "set", "shop", "--refresh-policy", "new_data_only", "--server", fake.URL)
	if code != 1 || !strings.Contains(out, "refused:") || !strings.Contains(out, "full refresh needed") ||
		!strings.Contains(out, "--full-refresh") {
		t.Errorf("a refused set: exit %d\n%s%s", code, out, errText)
	}
}

func TestSettingsUnset(t *testing.T) {
	retries, mode := 3, "strict"
	saved := config.Overrides{Ingestion: &config.IngestionOverrides{ChunkRetries: &retries, Mode: &mode},
		Parameters: map[string]string{"one": "1", "two": "2"}}
	for _, field := range []string{"ingestion.mode", "ingestion.chunk_retries", "parameters.one"} {
		if err := unsetSetting(&saved, field); err != nil {
			t.Fatal(err)
		}
	}
	if saved.Ingestion != nil || len(saved.Parameters) != 1 || saved.Parameters["two"] != "2" {
		t.Errorf("after unset: %+v", saved)
	}
	if err := unsetSetting(&saved, "colour"); err == nil {
		t.Error("unset of an unknown field: no error")
	}
}
