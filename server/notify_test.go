package server_test

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/uhstray-io/stream/config"
	"github.com/uhstray-io/stream/notify"
	"github.com/uhstray-io/stream/server"
)

// TestSettingsChangeNotifies: stream.yaml's notifications reach a webhook
// whose URL comes from an environment variable. A saved settings change
// posts settings_changed with the fields that changed (not their values),
// and a target that refuses the notice makes an event and a metric.
func TestSettingsChangeNotifies(t *testing.T) {
	var guard sync.Mutex
	var got []notify.Payload
	receiver := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		var payload notify.Payload
		if err := json.NewDecoder(request.Body).Decode(&payload); err != nil {
			t.Errorf("body: %v", err)
		}
		guard.Lock()
		got = append(got, payload)
		guard.Unlock()
	}))
	defer receiver.Close()
	refusing := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		writer.WriteHeader(http.StatusForbidden)
	}))
	defer refusing.Close()
	t.Setenv("STREAM_SECRET_OPS_WEBHOOK", receiver.URL) // a secret reference, {{secret:ops_webhook}}
	t.Setenv("BROKEN_WEBHOOK", refusing.URL)

	dir := t.TempDir()
	yaml := settingsYAML + `notifications:
  targets:
    ops: { url: "{{secret:ops_webhook}}" }
    broken: { url: "${BROKEN_WEBHOOK}", retries: 0 }
  rules:
    - on: [settings_changed]
      targets: [ops, broken]
      pipelines: [shop]
`
	for path, text := range map[string]string{"stream.yaml": yaml, "shop/shop.sql": settingsSQL, "landing/1.json": "{\"id\":1}\n"} {
		if err := os.MkdirAll(filepath.Dir(filepath.Join(dir, path)), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, path), []byte(text), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	t.Chdir(dir)
	_, base, _ := settingsServer(t, dir)

	var reply struct{ Error string }
	if status := sendJSON(t, http.MethodPut, base+"/api/pipelines/shop/settings",
		map[string]any{"priority": 3, "parameters": map[string]string{"smallest": "424242"}}, &reply); status != http.StatusOK {
		t.Fatalf("put: %d %+v", status, reply)
	}
	waitFor(t, "the notice", func() bool {
		guard.Lock()
		defer guard.Unlock()
		return len(got) == 1
	})
	notice := got[0]
	fields, _ := notice.Details["fields"].([]any)
	if notice.Event != notify.SettingsChanged || notice.Pipeline != "shop" || notice.Service == "" ||
		!slices.Equal(fields, []any{"parameters.smallest", "priority"}) || notice.Details["settings_hash"] == "" ||
		notice.Details["history_version"] != float64(1) || notice.Details["action"] != "set" || notice.Details["actor"] == nil {
		t.Fatalf("notice %+v", notice)
	}
	if body, _ := json.Marshal(notice); strings.Contains(string(body), "424242") {
		t.Fatalf("the notice shows a parameter value: %s", body)
	}

	waitFor(t, "the failed delivery's metric", func() bool {
		response, err := http.Get(base + "/metrics")
		if err != nil {
			return false
		}
		defer response.Body.Close()
		text, _ := io.ReadAll(response.Body)
		return strings.Contains(string(text), `stream_notifications_total{target="broken",event="settings_changed",outcome="failed"} 1`) &&
			strings.Contains(string(text), `stream_notifications_total{target="ops",event="settings_changed",outcome="delivered"} 1`)
	})
}

// TestNotificationsNamePipelinesThatRun: a rule for a pipeline the config
// does not run is refused at start, not silently idle.
func TestNotificationsNamePipelinesThatRun(t *testing.T) {
	dir := t.TempDir()
	yaml := settingsYAML + `notifications:
  targets: { ops: { url: "http://127.0.0.1:9/hook" } }
  rules: [ { on: [update_failed], targets: [ops], pipelines: [shopp] } ]
`
	for path, text := range map[string]string{"stream.yaml": yaml, "shop/shop.sql": settingsSQL} {
		if err := os.MkdirAll(filepath.Dir(filepath.Join(dir, path)), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, path), []byte(text), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	cfg, err := config.Load(filepath.Join(dir, "stream.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := server.FromConfig(cfg, server.NoSignals(), server.Logger(quiet())); err == nil || !strings.Contains(err.Error(), `unknown pipeline "shopp"`) {
		t.Fatalf("FromConfig = %v, want the unknown pipeline", err)
	}
}

// TestAWebhookSecretThatIsNotSetStopsTheStart: a target whose URL is a
// secret reference with no value is refused at start, and says how to set
// it.
func TestAWebhookSecretThatIsNotSetStopsTheStart(t *testing.T) {
	dir := t.TempDir()
	yaml := settingsYAML + `notifications:
  targets: { ops: { url: "{{secret:absent_webhook}}" } }
  rules: [ { on: [update_failed], targets: [ops] } ]
`
	writeProject(t, dir, map[string]string{"stream.yaml": yaml, "shop/shop.sql": settingsSQL})
	cfg, err := config.Load(filepath.Join(dir, "stream.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := server.FromConfig(cfg, server.NoSignals(), server.Logger(quiet())); err == nil ||
		!strings.Contains(err.Error(), "notifications.targets.ops.url") || !strings.Contains(err.Error(), "STREAM_SECRET_ABSENT_WEBHOOK") {
		t.Fatalf("FromConfig = %v, want the secret that is not set", err)
	}
}
