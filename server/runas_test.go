package server_test

import (
	"encoding/json"
	"io/fs"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/uhstray-io/stream/config"
	"github.com/uhstray-io/stream/observe"
	"github.com/uhstray-io/stream/server"
)

// runAsYAML runs shop as the identity reader, which may read the secrets
// api_* and no storage outside the project's tables. loader may read
// every secret and the landing folder.
const runAsYAML = `log: { level: error }
identities:
  reader:
    description: reads one secret and no storage
    secrets: [api_*]
  loader:
    secrets: ["*"]
    storage: [./landing]
defaults: { trigger: manual, run_as: reader }
pipelines:
  - name: shop
    sql: shop
    parameters:
      token: "{{secret:api_token}}"
`

const runAsSQL = "CREATE STREAMING TABLE picked AS SELECT id FROM STREAM read_files('landing/', format => 'json') WHERE {{token}} <> 'x';\n"

// TestRunAsIdentity is the end-to-end test of run-as identities
// (ADR-0039): a pipeline cannot read a secret or a storage location
// outside its identity's scope, whoever asks; each update records the
// actor and the identity; only an admin changes the identity.
func TestRunAsIdentity(t *testing.T) {
	const allowed, refused = "api-value-1234", "admin-value-5678"
	t.Setenv("STREAM_SECRET_API_TOKEN", allowed)
	t.Setenv("STREAM_SECRET_ADMIN_TOKEN", refused)
	dir := settingsProject(t, map[string]string{"stream.yaml": runAsYAML, "shop/shop.sql": runAsSQL,
		"landing/1.json": "{\"id\":1}\n"})
	srv, base, _ := serveProject(t, dir,
		server.RoleToken("vera", "viewer-token", config.RoleViewer),
		server.RoleToken("eddie", "editor-token", config.RoleEditor),
		server.NamedToken("ada", "admin-token"))
	shop := base + "/api/pipelines/shop"
	send := func(method, url, token string, body any) (int, map[string]any) {
		t.Helper()
		var reply map[string]any
		status, _ := sendWith(t, method, url, bearer(token), body, &reply)
		for _, value := range []string{allowed, refused} {
			if strings.Contains(fmtReply(reply), value) {
				t.Errorf("%s %s answers with a secret value: %v", method, url, reply)
			}
		}
		return status, reply
	}

	// A viewer lists the identities, with who runs as each.
	var listed struct {
		Identities []struct {
			Name      string
			Open      bool
			Secrets   []string
			Storage   []string
			Pipelines []string
		}
	}
	if status, _ := sendWith(t, http.MethodGet, base+"/api/identities", bearer("viewer-token"), nil, &listed); status != http.StatusOK {
		t.Fatalf("GET /api/identities: %d", status)
	}
	if len(listed.Identities) != 3 || listed.Identities[0].Name != config.DefaultIdentity || !listed.Identities[0].Open ||
		listed.Identities[1].Name != "reader" || !slices.Equal(listed.Identities[1].Pipelines, []string{"shop"}) ||
		listed.Identities[2].Storage[0] != filepath.Join(dir, "landing") {
		t.Fatalf("identities: %+v", listed.Identities)
	}

	// reader may not open the landing folder: the update fails, and
	// records who asked for it and the identity it ran as.
	update := runAs(t, srv, shop, "editor-token")
	if update.State != observe.UpdateFailed || !strings.Contains(update.Error, "identity reader") ||
		!strings.Contains(update.Error, "identities.reader.storage") {
		t.Fatalf("an update outside the identity's storage: %s %q", update.State, update.Error)
	}
	if update.Actor != "eddie" || update.RunAs != "reader" {
		t.Fatalf("the update records actor %q and identity %q, want eddie and reader", update.Actor, update.RunAs)
	}

	// No one gives the pipeline a secret outside its identity's scope:
	// not a settings change, not a run of its own.
	scope := map[string]any{"parameters": map[string]string{"token": "{{secret:admin_token}}"}}
	for _, token := range []string{"editor-token", "admin-token"} {
		if status, reply := send(http.MethodPut, shop+"/settings", token, scope); status != http.StatusBadRequest ||
			!strings.Contains(fmtReply(reply), "identity reader") {
			t.Errorf("a secret out of scope in the settings by %s: %d %v", token, status, reply)
		}
		if status, reply := send(http.MethodPost, shop+"/run", token, scope); status != http.StatusBadRequest ||
			!strings.Contains(fmtReply(reply), "identity reader") {
			t.Errorf("a secret out of scope for one run by %s: %d %v", token, status, reply)
		}
	}
	if status, _ := send(http.MethodPost, shop+"/run", "admin-token", map[string]any{"run_as": "loader"}); status != http.StatusBadRequest {
		t.Errorf("a run with its own identity: %d", status)
	}

	// Only an admin changes the identity, by any route.
	for _, change := range []struct {
		method, url string
		body        any
	}{{http.MethodPut, shop + "/run-as", map[string]any{"run_as": "loader"}},
		{http.MethodPut, shop + "/settings?dry_run=true", map[string]any{"run_as": "loader"}}} {
		status, reply := send(change.method, change.url, "editor-token", change.body)
		if status != http.StatusForbidden || reply["needs_role"] != "admin" {
			t.Errorf("%s %s by an editor: %d %v", change.method, change.url, status, reply)
		}
	}
	if status, _ := send(http.MethodPut, shop+"/settings?dry_run=true", "editor-token", map[string]any{"run_as": "reader"}); status != http.StatusOK {
		t.Errorf("a settings change that keeps the identity, by an editor: %d", status)
	}
	if status, reply := send(http.MethodPut, shop+"/run-as", "admin-token", map[string]any{"run_as": "nobody"}); status != http.StatusBadRequest ||
		!strings.Contains(fmtReply(reply), `unknown identity "nobody"`) {
		t.Errorf("an unknown identity: %d %v", status, reply)
	}
	waitFor(t, "the admin's change", func() bool {
		status, reply := send(http.MethodPut, shop+"/run-as?reason=reads+landing", "admin-token", map[string]any{"run_as": "loader"})
		if status == http.StatusConflict {
			return false
		}
		if status != http.StatusOK || reply["run_as"] != "loader" || reply["run_as_changed"] != true {
			t.Fatalf("PUT run-as by an admin: %d %v", status, reply)
		}
		return true
	})
	update = runAs(t, srv, shop, "editor-token")
	if update.State != observe.UpdateCompleted || update.RunAs != "loader" || update.Actor != "eddie" || rowsOf(t, dir, "picked") != 1 {
		t.Fatalf("the update as loader: %s %q, actor %q, identity %q", update.State, update.Error, update.Actor, update.RunAs)
	}
	var settings struct {
		Effective struct {
			RunAs string `json:"run_as"`
		}
		Sources map[string]string
	}
	sendWith(t, http.MethodGet, shop+"/settings", bearer("viewer-token"), nil, &settings)
	if settings.Effective.RunAs != "loader" || settings.Sources["run_as"] != "saved" {
		t.Errorf("settings: %+v", settings)
	}
	// null puts stream.yaml's identity back.
	waitFor(t, "the admin's reset", func() bool {
		status, reply := send(http.MethodPut, shop+"/run-as", "admin-token", map[string]any{"run_as": nil})
		if status == http.StatusConflict {
			return false
		}
		if status != http.StatusOK || reply["run_as"] != "reader" {
			t.Fatalf("PUT run-as null: %d %v", status, reply)
		}
		return true
	})
}

// runAs runs shop with token and waits for its update to end.
func runAs(t *testing.T, srv *server.Server, shop, token string) observe.Update {
	t.Helper()
	before := int64(0)
	if updates := srv.Recorder().Updates("shop", 0, 1); len(updates) == 1 {
		before = updates[0].ID
	}
	waitFor(t, "a run to be taken", func() bool {
		var reply struct{ Error string }
		status, _ := sendWith(t, http.MethodPost, shop+"/run", bearer(token), nil, &reply)
		if status == http.StatusConflict {
			return false
		}
		if status != http.StatusAccepted {
			t.Fatalf("run: %d %s", status, reply.Error)
		}
		return true
	})
	var update observe.Update
	waitFor(t, "the update to end", func() bool {
		updates := srv.Recorder().Updates("shop", 0, 1)
		if len(updates) == 0 || updates[0].ID <= before || updates[0].Ended == nil {
			return false
		}
		update, _ = srv.Recorder().Update("shop", updates[0].ID)
		return true
	})
	return update
}

// fmtReply is a reply as one text, to search.
func fmtReply(reply map[string]any) string {
	var text strings.Builder
	for key, value := range reply {
		text.WriteString(key + "=")
		switch typed := value.(type) {
		case string:
			text.WriteString(typed)
		case bool:
			text.WriteString(strconv.FormatBool(typed))
		}
		text.WriteString(" ")
	}
	return text.String()
}

// TestSecretsNeverReachDisk runs pipelines whose failures quote a secret
// value: a comparison of the secret with a number, and an expectation
// that fails on a row that holds it. Then it reads every file under the
// project (tables, checkpoints, the engine's event log, the update
// history, the saved settings) and checks that none holds the value.
func TestSecretsNeverReachDisk(t *testing.T) {
	t.Setenv("STREAM_SECRET_API_TOKEN", secretValue)
	dir := settingsProject(t, map[string]string{
		"stream.yaml": "log: { level: error }\ndefaults: { trigger: manual }\npipelines:\n  - name: broken\n    sql: broken\n  - name: checked\n    sql: checked\n",
		"broken/broken.sql": "CREATE STREAMING TABLE cast_token AS SELECT * " +
			"FROM STREAM read_files('landing/', format => 'json') WHERE id > {{secret:api_token}};\n",
		"checked/checked.sql": "CREATE STREAMING TABLE kept (CONSTRAINT never EXPECT (id < 0) ON VIOLATION FAIL UPDATE) AS " +
			"SELECT id, {{secret:api_token}} AS token FROM STREAM read_files('landing/', format => 'json');\n",
		"landing/1.json": "{\"id\":1}\n",
	})
	srv, base, stop := serveProject(t, dir)
	for _, name := range []string{"broken", "checked"} {
		if status := sendJSON(t, http.MethodPost, base+"/api/pipelines/"+name+"/run", nil, nil); status != http.StatusAccepted {
			t.Fatalf("run %s: %d", name, status)
		}
		waitFor(t, name+" to fail", func() bool {
			updates := srv.Recorder().Updates(name, 0, 1)
			return len(updates) == 1 && updates[0].Ended != nil
		})
		update, _ := srv.Recorder().Update(name, 1)
		if update.State != observe.UpdateFailed || !strings.Contains(update.Error, "<secret:api_token>") {
			t.Fatalf("%s: %s %q", name, update.State, update.Error)
		}
	}
	stop() // the event log is flushed when the service stops
	events, checked := 0, 0
	err := filepath.WalkDir(dir, func(path string, entry fs.DirEntry, err error) error {
		if err != nil || entry.IsDir() {
			return err
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		checked++
		if strings.Contains(string(data), "tok-3f9a") {
			t.Errorf("%s holds the secret value:\n%s", path, data)
		}
		if strings.Contains(filepath.ToSlash(path), "/events/") && strings.Contains(string(data), "secret:api_token") {
			events++
		}
		return nil
	})
	if err != nil || checked == 0 {
		t.Fatalf("read the project: %d files, %v", checked, err)
	}
	if events == 0 {
		t.Error("no event log file holds the masked error")
	}
}

// TestEditorBindsSecretReferences opens, validates, compares and deploys
// a pipeline whose SQL uses a secret reference. The editor shows the
// reference and never the value; the server binds the value, with only
// the secrets the pipeline's identity may read; the saved file keeps the
// reference.
func TestEditorBindsSecretReferences(t *testing.T) {
	const allowed, refused = "api-value-1234", "admin-value-5678"
	t.Setenv("STREAM_SECRET_API_TOKEN", allowed)
	t.Setenv("STREAM_SECRET_ADMIN_TOKEN", refused)
	const sql = "CREATE MATERIALIZED VIEW big_orders AS SELECT id, amount FROM read_files('landing/', format => 'json') " +
		"WHERE {{secret:api_token}} <> 'x' AND amount > 500;\n"
	dir := settingsProject(t, map[string]string{
		"stream.yaml": "log: { level: error }\nidentities:\n  reader: { secrets: [api_*], storage: [./landing] }\n" +
			"defaults: { trigger: manual, run_as: reader }\npipelines:\n  - name: shop\n    sql: shop\n",
		"shop/shop.sql":  sql,
		"landing/1.json": "{\"id\":1,\"amount\":900}\n{\"id\":2,\"amount\":100}\n",
	})
	srv, base, _ := serveProject(t, dir)
	if err := srv.Service().RunNow("shop"); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "the first update", func() bool {
		updates := srv.Recorder().Updates("shop", 0, 1)
		return len(updates) == 1 && updates[0].Ended != nil
	})

	status, body := (&client{t: t, base: base}).do("GET", "/api/editor/document/shop", nil)
	if status != http.StatusOK || !strings.Contains(string(body), "{{secret:api_token}}") || strings.Contains(string(body), allowed) {
		t.Fatalf("open: %d %s", status, body)
	}
	document, steps := openEditorDocument(t, base, "shop")
	revision := document["revision"].(string)
	delete(document, "revision")
	delete(document, "path")
	statement := slices.IndexFunc(steps, func(step editorStep) bool { return strings.Contains(step.Fields["statement"], "{{secret:api_token}}") })
	if statement < 0 {
		t.Fatalf("no step holds the reference: %+v", steps)
	}
	fields := document["nodes"].([]any)[statement].(map[string]any)["fields"].(map[string]any)

	post := func(path string, out any) int {
		t.Helper()
		response := postEditor(t, base, path, map[string]any{"base_revision": revision, "document": document})
		defer response.Body.Close()
		var raw json.RawMessage
		if err := json.NewDecoder(response.Body).Decode(&raw); err != nil {
			t.Fatal(err)
		}
		if strings.Contains(string(raw), allowed) || strings.Contains(string(raw), refused) {
			t.Errorf("%s answers with a secret value: %s", path, raw)
		}
		if out != nil {
			if err := json.Unmarshal(raw, out); err != nil {
				t.Fatal(err)
			}
		}
		return response.StatusCode
	}
	var validated struct {
		Problems []struct{ Severity, Message string }
	}
	if status := post("/api/editor/validate", &validated); status != http.StatusOK || slices.ContainsFunc(validated.Problems,
		func(problem struct{ Severity, Message string }) bool { return problem.Severity == "error" }) {
		t.Fatalf("validate: %d %+v", status, validated.Problems)
	}
	// The draft as it runs is the deployed pipeline: the masked
	// definitions match, so no table changes.
	var compared struct {
		Changes []struct{ Table, Decision string }
	}
	if status := post("/api/editor/changes", &compared); status != http.StatusOK || len(compared.Changes) != 1 || compared.Changes[0].Decision != "unchanged" {
		t.Fatalf("changes: %d %+v", status, compared.Changes)
	}

	// A secret outside the identity's scope is refused, and its value
	// never shows.
	fields["statement"] = strings.Replace(fields["statement"].(string), "{{secret:api_token}}", "{{secret:admin_token}}", 1)
	validated.Problems = nil
	post("/api/editor/validate", &validated)
	if !slices.ContainsFunc(validated.Problems, func(problem struct{ Severity, Message string }) bool {
		return strings.Contains(problem.Message, "identity reader")
	}) {
		t.Errorf("validate a secret out of scope: %+v", validated.Problems)
	}
	var failed deployment
	if status := post("/api/editor/deploy", &failed); status == http.StatusOK || !strings.Contains(failed.Error, "identity reader") {
		t.Errorf("deploy a secret out of scope: %d %+v", status, failed)
	}

	// Deploy a change: the server binds the value, the file keeps the
	// reference.
	fields["statement"] = strings.Replace(strings.Replace(fields["statement"].(string), "{{secret:admin_token}}", "{{secret:api_token}}", 1),
		"amount > 500", "amount > 50", 1)
	result := deployDraft(t, base, revision, document, http.StatusOK)
	update := deployedUpdateOf(t, srv.Recorder(), "shop", result)
	if update.State != observe.UpdateCompleted || update.RunAs != "reader" {
		t.Fatalf("deployed update: %+v", update)
	}
	written, err := os.ReadFile(filepath.Join(dir, "shop", "shop.sql"))
	if err != nil || !strings.Contains(string(written), "{{secret:api_token}}") || strings.Contains(string(written), allowed) ||
		!strings.Contains(string(written), "amount > 50") {
		t.Fatalf("the saved SQL:\n%s\n%v", written, err)
	}
	if rows := rowsOf(t, dir, "big_orders"); rows != 2 {
		t.Fatalf("big_orders has %d rows, want 2", rows)
	}
}
