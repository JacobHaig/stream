package server_test

import (
	"bytes"
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/uhstray-io/stream/config"
	"github.com/uhstray-io/stream/observe"
	"github.com/uhstray-io/stream/server"
)

// settingsProject writes the files of a SQL project into a new folder, changes to
// it (the SQL names its landing folder with a relative path) and returns
// it.
func settingsProject(t *testing.T, files map[string]string) string {
	t.Helper()
	dir := t.TempDir()
	for path, text := range files {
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

// serveProject starts a server for the project in dir.
func serveProject(t *testing.T, dir string, opts ...server.Option) (*server.Server, string, func()) {
	t.Helper()
	cfg, err := config.Load(filepath.Join(dir, "stream.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	return serveDeploy(t, cfg, opts...)
}

// shopProject is the project of TestPipelineSettingsAPI: one pipeline,
// shop, that keeps the ids over {{smallest}}.
func shopProject(t *testing.T) string {
	return settingsProject(t, map[string]string{"stream.yaml": settingsYAML, "shop/shop.sql": settingsSQL,
		"landing/1.json": "{\"id\":1}\n{\"id\":200}\n{\"id\":300}\n"})
}

// savedFile is where the saved settings of shop live.
func savedFile(dir string) string {
	return filepath.Join(dir, "_lake", "_checkpoints", config.SettingsDir, "shop.json")
}

// sendWith is sendJSON with request headers, and the response headers
// back.
func sendWith(t *testing.T, method, url string, header map[string]string, body, out any) (int, http.Header) {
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
	for key, value := range header {
		request.Header.Set(key, value)
	}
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
	return response.StatusCode, response.Header
}

type versionReply struct {
	Version      string
	SettingsHash string `json:"settings_hash"`
	Saved        config.Overrides
	Pending      *struct{ Overrides config.Overrides }
	Effective    struct{ Parameters map[string]string }
	Error        string
}

func readSettings(t *testing.T, base string) versionReply {
	t.Helper()
	var reply versionReply
	status, header := sendWith(t, http.MethodGet, base+"/api/pipelines/shop/settings", nil, nil, &reply)
	if status != http.StatusOK || header.Get("ETag") != strconv.Quote(reply.Version) || reply.Version == "" {
		t.Fatalf("get settings: %d, ETag %s, %+v", status, header.Get("ETag"), reply)
	}
	return reply
}

// A write names the version it read in If-Match. A stale one is refused
// with 412, so two editors cannot overwrite each other unseen (S5).
func TestSettingsVersionGuardsWrites(t *testing.T) {
	dir := shopProject(t)
	_, base, _ := serveProject(t, dir)
	settingsURL := base + "/api/pipelines/shop/settings"
	first := readSettings(t, base)

	var stale map[string]string
	if status, header := sendWith(t, http.MethodPut, settingsURL, map[string]string{"If-Match": `"0123456789abcdef"`},
		map[string]any{"trigger": map[string]string{"kind": "every", "every": "1h"}}, &stale); status != http.StatusPreconditionFailed ||
		stale["version"] != first.Version || header.Get("ETag") != strconv.Quote(first.Version) || !strings.Contains(stale["error"], "load them again") {
		t.Fatalf("a stale write: %d %v", status, stale)
	}

	// Two writes from the same version at once: one wins, the other is
	// told that the settings changed.
	var wait sync.WaitGroup
	statuses := make([]int, 2)
	for i, every := range []string{"1h", "2h"} {
		wait.Go(func() {
			statuses[i], _ = sendWith(t, http.MethodPut, settingsURL, map[string]string{"If-Match": strconv.Quote(first.Version)},
				map[string]any{"trigger": map[string]string{"kind": "every", "every": every}}, nil)
		})
	}
	wait.Wait()
	if !(statuses[0] == http.StatusOK && statuses[1] == http.StatusPreconditionFailed ||
		statuses[1] == http.StatusOK && statuses[0] == http.StatusPreconditionFailed) {
		t.Fatalf("two writes from one version: %v, want one 200 and one 412", statuses)
	}
	second := readSettings(t, base)
	if second.Version == first.Version || second.Saved.Trigger == nil {
		t.Fatalf("after the write: %+v", second)
	}
	// A reset from the first version is stale too; from the current one
	// it goes through, and the version is the first one again.
	if status, _ := sendWith(t, http.MethodDelete, settingsURL, map[string]string{"If-Match": strconv.Quote(first.Version)}, nil, nil); status != http.StatusPreconditionFailed {
		t.Fatalf("a stale reset: %d", status)
	}
	if status, header := sendWith(t, http.MethodDelete, settingsURL, map[string]string{"If-Match": strconv.Quote(second.Version)}, nil, nil); status != http.StatusOK ||
		header.Get("ETag") != strconv.Quote(first.Version) {
		t.Fatalf("a reset: %d, ETag %s", status, header.Get("ETag"))
	}
}

// A change of definition on a busy pipeline is not refused: it is saved
// when the pipeline is idle, and the API says it is pending (S3). A newer
// change replaces a pending one.
func TestSettingsChangeWaitsWhenBusy(t *testing.T) {
	dir := shopProject(t)
	srv, base, _ := serveProject(t, dir, server.SettingsWait(100*time.Millisecond))
	settingsURL := base + "/api/pipelines/shop/settings"
	start := readSettings(t, base)

	// Hold the first change between its reservation and its commit, as a
	// long update would hold the pipeline.
	held, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	server.SettingsFault(srv, func(step string) error {
		if step == "commit" {
			once.Do(func() {
				close(held)
				<-release
			})
		}
		return nil
	})
	var pending changeReply
	if status, header := sendWith(t, http.MethodPut, settingsURL, map[string]string{"If-Match": strconv.Quote(start.Version)},
		map[string]any{"parameters": map[string]string{"smallest": "100"}}, &pending); status != http.StatusAccepted || !pending.Pending ||
		pending.Version == start.Version || header.Get("ETag") != strconv.Quote(pending.Version) || !strings.Contains(pending.Message, "pending") {
		t.Fatalf("a change on a busy pipeline: %d %+v", status, pending)
	}
	<-held
	view := readSettings(t, base)
	if view.Pending == nil || view.Pending.Overrides.Parameters["smallest"] != "100" || view.Version != pending.Version || view.Saved.Parameters != nil {
		t.Fatalf("settings while the change is pending: %+v", view)
	}
	if status, _ := sendWith(t, http.MethodPut, settingsURL, map[string]string{"If-Match": strconv.Quote(start.Version)},
		map[string]any{"parameters": map[string]string{"smallest": "7"}}, nil); status != http.StatusPreconditionFailed {
		t.Fatalf("a write from before the pending change: %d, want 412", status)
	}
	// A newer change from the pending version replaces it.
	var newer changeReply
	if status, _ := sendWith(t, http.MethodPut, settingsURL, map[string]string{"If-Match": strconv.Quote(pending.Version)},
		map[string]any{"parameters": map[string]string{"smallest": "250"}}, &newer); status != http.StatusAccepted || !newer.Pending {
		t.Fatalf("a change that replaces a pending one: %d %+v", status, newer)
	}
	close(release)
	var applied versionReply
	waitFor(t, "the newer change to apply", func() bool {
		applied = readSettings(t, base)
		return applied.Pending == nil && applied.Saved.Parameters["smallest"] == "250"
	})
	if applied.Version != newer.Version || applied.SettingsHash != newer.SettingsHash {
		t.Fatalf("after the change: %+v, want version %s and settings %s", applied, newer.Version, newer.SettingsHash)
	}
	update := waitUpdate(t, srv, func(update observe.Update) bool { return update.Reason == "settings changed" && update.Ended != nil })
	if update.State != observe.UpdateCompleted || update.SettingsHash != newer.SettingsHash || rowsOf(t, dir, "picked") != 1 {
		t.Fatalf("the change's update: %+v; %d rows", update.Summary(), rowsOf(t, dir, "picked"))
	}
	for _, event := range srv.Recorder().Events(observe.EventFilter{Pipeline: "shop", Type: "settings_failed"}) {
		t.Errorf("a replaced change is not a failure: %+v", event)
	}
}

// waitUpdate waits for an update of shop that cond accepts.
func waitUpdate(t *testing.T, srv *server.Server, cond func(observe.Update) bool) observe.Update {
	t.Helper()
	var found observe.Update
	waitFor(t, "an update of shop", func() bool {
		for _, update := range srv.Recorder().Updates("shop", 0, 50) {
			if cond(update) {
				found = update
				return true
			}
		}
		return false
	})
	return found
}

// A pipeline whose input never stops still takes a change of definition:
// its running update ends at an epoch boundary for it, and the answer is
// 200, not 409 (S3).
func TestSettingsChangeOnAContinuousPipeline(t *testing.T) {
	dir := settingsProject(t, map[string]string{
		"stream.yaml":    strings.Replace(settingsYAML, "trigger: manual", "trigger: continuous", 1),
		"shop/shop.sql":  settingsSQL,
		"landing/0.json": "{\"id\":1}\n",
	})
	srv, base, _ := serveProject(t, dir, server.SettingsWait(10*time.Second))
	stop, done := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		for file := 1; ; file++ {
			select {
			case <-stop:
				return
			case <-time.After(5 * time.Millisecond):
			}
			dropFile(t, filepath.Join(dir, "landing", strconv.Itoa(file)+".json"), "{\"id\":"+strconv.Itoa(file*10)+"}\n")
		}
	}()
	defer func() { close(stop); <-done }()
	waitUpdate(t, srv, func(update observe.Update) bool {
		return update.State == observe.UpdateCompleted || update.State == observe.UpdateRunning
	})
	for value := range 3 {
		var reply changeReply
		status := sendJSON(t, http.MethodPut, base+"/api/pipelines/shop/settings",
			map[string]any{"parameters": map[string]string{"smallest": strconv.Itoa(value + 1)}}, &reply)
		if status != http.StatusOK || reply.UpdateID == "" {
			t.Fatalf("change %d on a continuous pipeline: %d %+v", value, status, reply)
		}
	}
}

// A change that cannot be saved changes nothing: not the running
// definition, not the trigger, and no update is queued (S1).
func TestSettingsFaultInjection(t *testing.T) {
	dir := shopProject(t)
	srv, base, stop := serveProject(t, dir)
	settingsURL := base + "/api/pipelines/shop/settings"
	runAndWait(t, srv, base, nil)
	own, _ := srv.Service().Pipeline("shop")
	updates := len(srv.Recorder().Updates("shop", 0, 50))
	for _, step := range []string{"commit", "record", "history", "file"} {
		server.SettingsFault(srv, func(at string) error {
			if at == step {
				return errors.New("injected at " + step)
			}
			return nil
		})
		var reply changeReply
		if status := sendJSON(t, http.MethodPut, settingsURL, map[string]any{"parameters": map[string]string{"smallest": "100"},
			"trigger": map[string]string{"kind": "every", "every": "1h"}}, &reply); status != http.StatusInternalServerError ||
			!strings.Contains(reply.Error, "injected at "+step) {
			t.Fatalf("a change that fails at %s: %d %+v", step, status, reply)
		}
		current, _ := srv.Service().Pipeline("shop")
		trigger, _ := srv.Service().Trigger("shop")
		if current != own || trigger.String() != "manual" || len(srv.Recorder().Updates("shop", 0, 50)) != updates {
			t.Fatalf("a change that failed at %s changed the pipeline: trigger %s, own definition %v", step, trigger, current == own)
		}
		if view := readSettings(t, base); view.Saved.Parameters != nil || view.Pending != nil {
			t.Fatalf("a change that failed at %s is saved: %+v", step, view)
		}
		if _, err := os.Stat(savedFile(dir)); !os.IsNotExist(err) {
			t.Fatalf("a change that failed at %s left the file: %v", step, err)
		}
		if history := readHistory(t, base, nil); len(history.Versions) != 0 {
			t.Fatalf("a change that failed at %s is in the history: %+v", step, history)
		}
	}
	// The trigger alone, which needs no update, fails the same way.
	server.SettingsFault(srv, func(at string) error {
		if at == "file" {
			return errors.New("injected at file")
		}
		return nil
	})
	if status := sendJSON(t, http.MethodPut, settingsURL, map[string]any{"trigger": map[string]string{"kind": "every", "every": "1h"}}, nil); status != http.StatusInternalServerError {
		t.Fatalf("a trigger change that cannot be saved: %d", status)
	}
	if trigger, _ := srv.Service().Trigger("shop"); trigger.String() != "manual" {
		t.Fatalf("a trigger change that was not saved applied: %s", trigger)
	}
	stop()

	// After a restart the old settings are still the ones in effect.
	_, base, _ = serveProject(t, dir)
	if view := readSettings(t, base); view.Effective.Parameters["smallest"] != "0" {
		t.Fatalf("settings after a restart: %+v", view)
	}
}

// A saved change whose full refresh had not completed when the service
// stopped (a crash after the file was written) refreshes at the next
// start, and the flag is cleared once the refresh completes (S1).
func TestSettingsRestartRunsThePendingRefresh(t *testing.T) {
	dir := shopProject(t)
	srv, base, stop := serveProject(t, dir)
	runAndWait(t, srv, base, nil)
	stop()
	if got := rowsOf(t, dir, "picked"); got != 3 {
		t.Fatalf("picked has %d rows", got)
	}
	if err := os.MkdirAll(filepath.Dir(savedFile(dir)), 0o755); err != nil {
		t.Fatal(err)
	}
	file := `{"version":1,"pipeline":"shop","updated_at":"2026-12-19T10:00:00Z","overrides":{"parameters":{"smallest":"250"}},"refresh_pending":true}`
	if err := os.WriteFile(savedFile(dir), []byte(file), 0o644); err != nil {
		t.Fatal(err)
	}
	srv, _, _ = serveProject(t, dir)
	update := waitUpdate(t, srv, func(update observe.Update) bool { return update.Ended != nil && update.FullRefresh })
	if update.State != observe.UpdateCompleted || update.Cause != observe.CauseFullRefresh || rowsOf(t, dir, "picked") != 1 {
		t.Fatalf("the refresh at start: %+v; %d rows", update.Summary(), rowsOf(t, dir, "picked"))
	}
	waitFor(t, "the pending refresh to be cleared", func() bool {
		data, err := os.ReadFile(savedFile(dir))
		return err == nil && !strings.Contains(string(data), "refresh_pending") && strings.Contains(string(data), `"smallest":"250"`)
	})
}

// One saved file that cannot be used stops only its pipeline: the others
// run, an error event names the file, the settings API says why, and a
// reset deletes the file (S1).
func TestSettingsBadSavedFileSkipsOnlyItsPipeline(t *testing.T) {
	for _, testCase := range []struct{ name, overrides, want string }{
		{"a removed pool", `{"compute":"gone"}`, `unknown compute pool "gone"`},
		{"a value that is not an int", `{"parameters":{"smallest":"1 AND"}}`, `parameters.smallest: "1 AND" is not an int`},
		{"a broken file", `{"compute":`, "fix the file or delete it"},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			yaml := settingsYAML + "  - name: other\n    sql: other\n"
			dir := settingsProject(t, map[string]string{"stream.yaml": yaml, "shop/shop.sql": settingsSQL,
				"other/other.sql": "CREATE STREAMING TABLE copied AS SELECT * FROM STREAM read_files('landing/', format => 'json');\n",
				"landing/1.json":  "{\"id\":1}\n"})
			if err := os.MkdirAll(filepath.Dir(savedFile(dir)), 0o755); err != nil {
				t.Fatal(err)
			}
			file := `{"version":1,"pipeline":"shop","updated_at":"2026-12-19T10:00:00Z","overrides":` + testCase.overrides + `}`
			if err := os.WriteFile(savedFile(dir), []byte(file), 0o644); err != nil {
				t.Fatal(err)
			}
			srv, base, _ := serveProject(t, dir)
			if _, running := srv.Service().Snapshot("shop"); running {
				t.Fatal("shop runs with saved settings that cannot be used")
			}
			if _, running := srv.Service().Snapshot("other"); !running {
				t.Fatal("other does not run")
			}
			var refused map[string]string
			if status := sendJSON(t, http.MethodGet, base+"/api/pipelines/shop/settings", nil, &refused); status != http.StatusConflict ||
				!strings.Contains(refused["error"], "_settings/shop.json") || !strings.Contains(refused["error"], testCase.want) {
				t.Fatalf("settings of the skipped pipeline: %d %v", status, refused)
			}
			waitFor(t, "the error event", func() bool {
				return len(srv.Recorder().Events(observe.EventFilter{Pipeline: "shop", Type: "settings_invalid"})) == 1
			})
			if status := sendJSON(t, http.MethodDelete, base+"/api/pipelines/shop/settings", nil, nil); status != http.StatusOK {
				t.Fatalf("reset of the skipped pipeline: %d", status)
			}
			if _, err := os.Stat(savedFile(dir)); !os.IsNotExist(err) {
				t.Fatalf("the reset left the file: %v", err)
			}
		})
	}
}

// Every update records the hash of the settings it ran with, and the
// record of each hash can be read back (roadmap rule 1).
func TestSettingsRecords(t *testing.T) {
	dir := shopProject(t)
	srv, base, _ := serveProject(t, dir)
	own := readSettings(t, base)
	if len(own.SettingsHash) != 64 {
		t.Fatalf("settings hash %q", own.SettingsHash)
	}
	reply := runAndWait(t, srv, base, nil)
	update, _ := srv.Recorder().Update("shop", mustInt(t, reply.UpdateID))
	if update.SettingsHash != own.SettingsHash {
		t.Fatalf("the update ran with settings %q, want %q", update.SettingsHash, own.SettingsHash)
	}
	run := runAndWait(t, srv, base, map[string]any{"parameters": map[string]string{"smallest": "250"}})
	update, _ = srv.Recorder().Update("shop", mustInt(t, run.UpdateID))
	if run.SettingsHash == own.SettingsHash || update.SettingsHash != run.SettingsHash {
		t.Fatalf("a run with its own settings recorded %q (run %q, own %q)", update.SettingsHash, run.SettingsHash, own.SettingsHash)
	}
	for hash, want := range map[string]string{own.SettingsHash: "0", run.SettingsHash: "250"} {
		var record struct {
			Hash, Pipeline string
			Settings       struct{ Parameters map[string]string }
		}
		if status := sendJSON(t, http.MethodGet, base+"/api/pipelines/shop/settings/records/"+hash, nil, &record); status != http.StatusOK ||
			record.Hash != hash || record.Pipeline != "shop" || record.Settings.Parameters["smallest"] != want {
			t.Fatalf("record %s: %d %+v", hash, status, record)
		}
	}
	if status := sendJSON(t, http.MethodGet, base+"/api/pipelines/shop/settings/records/"+strings.Repeat("0", 64), nil, nil); status != http.StatusNotFound {
		t.Fatalf("an unknown record: %d", status)
	}
	if status := sendJSON(t, http.MethodGet, base+"/api/pipelines/shop/settings/records/nothex", nil, nil); status != http.StatusBadRequest {
		t.Fatalf("a bad hash: %d", status)
	}
}

// A run whose way back is breaking is refused with 409, even with a full
// refresh: the saved settings could not come back after it.
func TestRunWithBreakingWayBackIsRefused(t *testing.T) {
	dir := settingsProject(t, map[string]string{
		"stream.yaml": strings.Replace(settingsYAML, `parameters: { smallest: { type: int, default: 0 } }`, `parameters: { factor: { type: decimal, default: "2" } }`, 1),
		"shop/shop.sql": "CREATE STREAMING TABLE picked AS SELECT id, id * {{factor}} AS scaled " +
			"FROM STREAM read_files('landing/', format => 'json');\n",
		"landing/1.json": "{\"id\":1}\n{\"id\":2}\n",
	})
	srv, base, _ := serveProject(t, dir)
	runAndWait(t, srv, base, nil)
	body := map[string]any{"parameters": map[string]string{"factor": "1.5"}}
	var planned changeReply
	if status := sendJSON(t, http.MethodPost, base+"/api/pipelines/shop/run?dry_run=true", body, &planned); status != http.StatusOK ||
		!breaking(planned.RevertChanges) || !strings.Contains(planned.Message, "could not be put back") {
		t.Fatalf("a dry run with a breaking way back: %d %+v", status, planned)
	}
	for _, query := range []string{"", "?full_refresh=true"} {
		var refused changeReply
		if status := sendJSON(t, http.MethodPost, base+"/api/pipelines/shop/run"+query, body, &refused); status != http.StatusConflict ||
			!breaking(refused.RevertChanges) {
			t.Fatalf("a run with a breaking way back%s: %d %+v", query, status, refused)
		}
	}
	if snapshot, _ := srv.Service().Snapshot("shop"); snapshot.Queued != nil || snapshot.RunOverride != nil {
		t.Fatalf("a refused run was queued: %+v", snapshot)
	}
}

func breaking(changes []struct{ Table, Decision string }) bool {
	for _, change := range changes {
		if change.Decision == "breaking" {
			return true
		}
	}
	return false
}
