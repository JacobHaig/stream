package server_test

import (
	"bytes"
	"io"
	"io/fs"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/uhstray-io/stream/observe"
	"github.com/uhstray-io/stream/server"
)

// lockedBuffer is a log sink that several goroutines may write.
type lockedBuffer struct {
	lock sync.Mutex
	text bytes.Buffer
}

func (buffer *lockedBuffer) Write(data []byte) (int, error) {
	buffer.lock.Lock()
	defer buffer.lock.Unlock()
	return buffer.text.Write(data)
}

func (buffer *lockedBuffer) String() string {
	buffer.lock.Lock()
	defer buffer.lock.Unlock()
	return buffer.text.String()
}

const secretValue = "tok-3f9a'c2\\e81b"

// secretYAML runs two pipelines that use the secret api_token: shop keeps
// it in a column, and broken compares it with a number, so the error that
// fails its update quotes it.
const secretYAML = `log: { level: debug }
defaults: { trigger: manual }
pipelines:
  - name: shop
    sql: shop
    parameters:
      customer: { type: string, default: "O'Brien" }
      token: "{{secret:api_token}}"
  - name: broken
    sql: broken
`

// TestSecretsNeverLeave runs pipelines that use a secret, then reads every
// read endpoint of the API and the whole log, and checks that the value
// is in none of them.
func TestSecretsNeverLeave(t *testing.T) {
	t.Setenv("STREAM_SECRET_API_TOKEN", secretValue)
	dir := settingsProject(t, map[string]string{
		"stream.yaml": secretYAML,
		"shop/shop.sql": "CREATE STREAMING TABLE picked AS SELECT id, who, {{token}} AS token, '{{secret:api_token}}' AS again " +
			"FROM STREAM read_files('landing/', format => 'json') WHERE who = {{customer}};\n",
		"broken/broken.sql": "CREATE STREAMING TABLE cast_token AS SELECT * " +
			"FROM STREAM read_files('landing/', format => 'json') WHERE id > {{secret:api_token}};\n",
		"landing/1.json": "{\"id\":1,\"who\":\"O'Brien\"}\n{\"id\":2,\"who\":\"Smith\"}\n",
	})
	var logs lockedBuffer
	logger := slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	srv, base, _ := serveProject(t, dir, server.Logger(logger))
	runAndWait(t, srv, base, nil)
	if got := rowsOf(t, dir, "picked"); got != 1 {
		t.Fatalf("picked has %d rows, want the one row of O'Brien", got)
	}
	var started struct {
		UpdateID string `json:"update_id"`
	}
	if status := sendJSON(t, http.MethodPost, base+"/api/pipelines/broken/run", nil, &started); status != http.StatusAccepted {
		t.Fatalf("run broken: %d", status)
	}
	waitFor(t, "broken to fail", func() bool {
		updates := srv.Recorder().Updates("broken", 0, 1)
		return len(updates) == 1 && updates[0].Ended != nil
	})

	var settings struct {
		SettingsHash string `json:"settings_hash"`
		Parameters   []struct{ Name, Type, Value, Secret string }
	}
	sendJSON(t, http.MethodGet, base+"/api/pipelines/shop/settings", nil, &settings)
	found := map[string]string{}
	for _, parameter := range settings.Parameters {
		found[parameter.Name] = parameter.Type + " " + parameter.Secret
	}
	if found["token"] != "string api_token" || found["customer"] != "string " {
		t.Errorf("parameters: %+v", settings.Parameters)
	}

	paths := []string{"/api/info", "/api/compute", "/api/pipelines", "/api/pipelines/shop", "/api/pipelines/broken",
		"/api/pipelines/shop/updates", "/api/pipelines/broken/updates", "/api/pipelines/shop/updates/1",
		"/api/pipelines/broken/updates/1", "/api/pipelines/shop/settings", "/api/pipelines/broken/settings",
		"/api/pipelines/shop/settings/records/" + settings.SettingsHash, "/api/tables/shop/picked",
		"/api/tables/shop/picked/preview", "/api/tables/broken/cast_token", "/api/catalog", "/api/lineage",
		"/api/lineage/shop/picked", "/api/workloads", "/api/log?limit=2000", "/api/metrics", "/metrics",
		"/api/schema/stream.yaml", "/api/schema/settings"}
	for _, path := range paths {
		response, err := http.Get(base + path)
		if err != nil {
			t.Fatal(err)
		}
		body, _ := io.ReadAll(response.Body)
		response.Body.Close()
		if response.StatusCode != http.StatusOK {
			t.Errorf("GET %s: %d %s", path, response.StatusCode, body)
		}
		for _, form := range []string{secretValue, "tok-3f9a"} {
			if strings.Contains(string(body), form) {
				t.Errorf("GET %s holds the secret: %s", path, body)
			}
		}
	}
	update, _ := srv.Recorder().Update("broken", 1)
	if update.State != observe.UpdateFailed || !strings.Contains(update.Error, "<secret:api_token>") {
		t.Errorf("broken: %s %q", update.State, update.Error)
	}
	if strings.Contains(logs.String(), "tok-3f9a") || logs.String() == "" {
		t.Errorf("the log holds the secret:\n%s", logs.String())
	}

	// The saved layer takes a reference, and refuses the value as text.
	var refused struct{ Error string }
	if status := sendJSON(t, http.MethodPut, base+"/api/pipelines/shop/settings",
		map[string]any{"parameters": map[string]string{"token": secretValue}}, &refused); status != http.StatusBadRequest ||
		!strings.Contains(refused.Error, "{{secret:api_token}}") || strings.Contains(refused.Error, "tok-3f9a") {
		t.Errorf("a plain secret value: %d %q", status, refused.Error)
	}
	if status := sendJSON(t, http.MethodPost, base+"/api/pipelines/shop/run",
		map[string]any{"parameters": map[string]string{"token": secretValue}}, &refused); status != http.StatusBadRequest {
		t.Errorf("a plain secret value for one run: %d %q", status, refused.Error)
	}
	if status := sendJSON(t, http.MethodPut, base+"/api/pipelines/shop/settings?dry_run=true",
		map[string]any{"parameters": map[string]string{"token": "{{secret:api_token}}"}}, nil); status != http.StatusOK {
		t.Errorf("a secret reference: %d", status)
	}
	settingsHistoryHidesSecrets(t, base, dir)
}

// settingsHistoryHidesSecrets saves, resets and rolls back the settings of
// shop with reasons that quote the secret, then checks the history, a
// diff and the files under _settings: each shows <secret:api_token>.
func settingsHistoryHidesSecrets(t *testing.T, base, dir string) {
	t.Helper()
	settingsURL := base + "/api/pipelines/shop/settings"
	reason := "?reason=" + url.QueryEscape("rotated "+secretValue)
	change := func(method, address string, body any) {
		waitFor(t, method+" "+address, func() bool {
			var reply struct{ Error string }
			status := sendJSON(t, method, address, body, &reply)
			if status == http.StatusConflict && strings.Contains(reply.Error, "busy") {
				return false
			}
			if status != http.StatusOK || strings.Contains(reply.Error, "tok-3f9a") {
				t.Fatalf("%s %s: %d %q", method, address, status, reply.Error)
			}
			return true
		})
	}
	change(http.MethodPut, settingsURL+reason, map[string]any{"parameters": map[string]string{"token": "{{secret:api_token}}"}})
	change(http.MethodDelete, settingsURL+reason, nil)
	change(http.MethodPost, settingsURL+"/rollback", map[string]any{"version": 1, "reason": "back to " + secretValue})
	for _, path := range []string{"/history", "/history/1", "/history/3", "/diff?from=1&to=2", "/diff?from=2&to=3"} {
		response, err := http.Get(settingsURL + path)
		if err != nil {
			t.Fatal(err)
		}
		body, _ := io.ReadAll(response.Body)
		response.Body.Close()
		if response.StatusCode != http.StatusOK || strings.Contains(string(body), "tok-3f9a") {
			t.Errorf("GET settings%s: %d %s", path, response.StatusCode, body)
		}
	}
	files := 0
	err := filepath.WalkDir(dir, func(path string, entry fs.DirEntry, err error) error {
		if err != nil || entry.IsDir() || !strings.Contains(filepath.ToSlash(path), "/_settings/") {
			return err
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		files++
		if strings.Contains(string(data), "tok-3f9a") {
			t.Errorf("%s holds the secret:\n%s", path, data)
		}
		if strings.Contains(filepath.ToSlash(path), "/history/") && !strings.Contains(string(data), "rotated <secret:api_token>") {
			t.Errorf("%s does not hold the masked reason:\n%s", path, data)
		}
		return nil
	})
	if err != nil || files == 0 {
		t.Errorf("the files under _settings: %d, %v", files, err)
	}
}

// TestTypedParametersAPI checks that the settings API refuses a value that
// does not fit its type, and names the types it knows.
func TestTypedParametersAPI(t *testing.T) {
	dir := shopProject(t)
	_, base, _ := serveProject(t, dir)
	var refused struct{ Error string }
	if status := sendJSON(t, http.MethodPut, base+"/api/pipelines/shop/settings",
		map[string]any{"parameters": map[string]string{"smallest": "1 OR 1=1"}}, &refused); status != http.StatusBadRequest ||
		!strings.Contains(refused.Error, `parameters.smallest: "1 OR 1=1" is not an int`) {
		t.Errorf("a value that is not an int: %d %q", status, refused.Error)
	}
	var view struct {
		Parameters []struct{ Name, Type, Value string }
		Choices    map[string][]string
	}
	sendJSON(t, http.MethodGet, base+"/api/pipelines/shop/settings", nil, &view)
	if len(view.Parameters) != 1 || view.Parameters[0].Type != "int" || view.Parameters[0].Value != "0" ||
		len(view.Choices["parameter_type"]) != 8 {
		t.Errorf("settings: %+v", view)
	}
	if status := sendJSON(t, http.MethodPut, base+"/api/pipelines/shop/settings?dry_run=true",
		map[string]any{"parameters": map[string]string{"smallest": strconv.Itoa(-5)}}, nil); status != http.StatusOK {
		t.Errorf("a negative int: %d", status)
	}
}
