package server_test

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"

	stream "github.com/uhstray-io/stream"
	"github.com/uhstray-io/stream/config"
	"github.com/uhstray-io/stream/inspect"
	"github.com/uhstray-io/stream/schedule"
	"github.com/uhstray-io/stream/server"
)

// editorServer serves the editor endpoints over a project folder that
// holds a landing folder of orders and nothing else, which is where a
// person starts.
func editorServer(t *testing.T) (*httptest.Server, string) {
	t.Helper()
	project := t.TempDir()
	orders := filepath.Join(project, "landing", "orders")
	if err := os.MkdirAll(orders, 0o755); err != nil {
		t.Fatal(err)
	}
	rows := `{"id":1,"country":"Norway","amount":900,"rate":0.11}
{"id":2,"country":"Sweden","amount":100,"rate":0.09}
{"id":3,"country":"Norway","amount":700,"rate":0.11}
`
	if err := os.WriteFile(filepath.Join(orders, "day.json"), []byte(rows), 0o644); err != nil {
		t.Fatal(err)
	}
	srv := server.New(
		server.Checkpoints(filepath.Join(project, "_lake", "_checkpoints")),
		server.Storage(filepath.Join(project, "_lake")),
		server.Project(project),
		server.Dashboard(), server.NoSignals(), server.Logger(quiet()),
	)
	testServer := httptest.NewServer(srv.Handler())
	t.Cleanup(testServer.Close)
	return testServer, project
}

// editorDocument is the walkthrough's pipeline, as the browser sends it.
func editorDocument(folder string) map[string]any {
	return map[string]any{
		"schema_version": 1,
		"pipeline":       "shop",
		"nodes": []map[string]any{
			{"id": "n_read", "kind": "read_files", "position": map[string]any{"x": 40, "y": 40},
				"fields": map[string]string{"folder": filepath.ToSlash(folder), "format": "json"}},
			{"id": "n_filt", "kind": "filter", "position": map[string]any{"x": 300, "y": 40},
				"fields": map[string]string{"condition": "amount > 500"}},
			{"id": "n_sink", "kind": "materialized_view", "position": map[string]any{"x": 560, "y": 40},
				"fields": map[string]string{"name": "big_orders"}},
		},
		"edges": []map[string]any{
			{"from": "n_read", "from_port": "rows", "to": "n_filt", "to_port": "rows"},
			{"from": "n_filt", "from_port": "rows", "to": "n_sink", "to_port": "rows"},
		},
	}
}

func postEditor(t *testing.T, base, path string, body any) *http.Response {
	t.Helper()
	encoded, err := json.Marshal(body)
	if err != nil {
		t.Fatal(err)
	}
	request, err := http.NewRequest(http.MethodPost, base+path, bytes.NewReader(encoded))
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("Content-Type", "application/json")
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { response.Body.Close() })
	return response
}

func decodeEditor[T any](t *testing.T, response *http.Response) T {
	t.Helper()
	var out T
	if err := json.NewDecoder(response.Body).Decode(&out); err != nil {
		t.Fatalf("decoding %s: %v", response.Request.URL.Path, err)
	}
	return out
}

// The catalog is what the browser builds every form from, so a list it
// serves as null instead of empty is a page that throws on load.
func TestEditorCatalogHasNoNullLists(t *testing.T) {
	testServer, _ := editorServer(t)
	response, err := http.Get(testServer.URL + "/api/editor/catalog")
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		t.Fatalf("GET /api/editor/catalog = %s", response.Status)
	}
	body, err := decodeBody(response)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(body, ":null") {
		t.Errorf("the catalog serves a null list, which the browser cannot read:\n%s", body)
	}
	var catalog struct {
		Kinds []struct {
			Name    string `json:"name"`
			Inputs  []any  `json:"inputs"`
			Outputs []any  `json:"outputs"`
			Fields  []struct {
				Name string `json:"name"`
			} `json:"fields"`
		} `json:"kinds"`
		Functions []struct {
			Name string `json:"name"`
		} `json:"functions"`
		Editable bool `json:"editable"`
	}
	if err := json.Unmarshal([]byte(body), &catalog); err != nil {
		t.Fatal(err)
	}
	if !catalog.Editable {
		t.Error("a server with a project folder should serve an editor that can save")
	}
	if len(catalog.Functions) == 0 {
		t.Error("the catalog offers no functions, so no expression field can complete one")
	}
	for _, kind := range catalog.Kinds {
		if kind.Inputs == nil || kind.Outputs == nil || kind.Fields == nil {
			t.Errorf("kind %s has a nil list: inputs=%v outputs=%v fields=%v",
				kind.Name, kind.Inputs, kind.Outputs, kind.Fields)
		}
	}
}

func decodeBody(response *http.Response) (string, error) {
	raw, err := io.ReadAll(response.Body)
	return string(raw), err
}

// Validating is the editor's whole loop: the document the browser holds
// goes out, and every step's columns and every problem come back.
func TestEditorValidateAnswersWithColumnsAndSQL(t *testing.T) {
	testServer, project := editorServer(t)
	document := editorDocument(filepath.Join(project, "landing", "orders"))

	response := postEditor(t, testServer.URL, "/api/editor/validate", map[string]any{"document": document})
	if response.StatusCode != http.StatusOK {
		t.Fatalf("POST /api/editor/validate = %s", response.Status)
	}
	type nodeResult struct {
		State   string `json:"state"`
		Columns []struct {
			Name string `json:"name"`
			Type string `json:"type"`
		} `json:"columns"`
		InputColumns []struct {
			Name string `json:"name"`
		} `json:"input_columns"`
	}
	result := decodeEditor[struct {
		Nodes    map[string]nodeResult `json:"nodes"`
		Problems []struct {
			Node    string `json:"node"`
			Message string `json:"message"`
		} `json:"problems"`
		SQL        string  `json:"sql"`
		Generation int     `json:"generation"`
		TookMs     float64 `json:"took_ms"`
	}](t, response)

	if len(result.Problems) != 0 {
		t.Fatalf("a pipeline that compiles reported problems: %+v", result.Problems)
	}
	for _, nodeID := range []string{"n_read", "n_filt", "n_sink"} {
		found, known := result.Nodes[nodeID]
		if !known {
			t.Fatalf("no result for %s", nodeID)
		}
		if found.State != "ok" {
			t.Errorf("%s is %s, want ok", nodeID, found.State)
		}
		if len(found.Columns) != 4 {
			t.Errorf("%s has %d columns, want 4", nodeID, len(found.Columns))
		}
	}
	if len(result.Nodes["n_filt"].InputColumns) != 4 {
		t.Error("the filter should be told the columns that reach it")
	}
	if !strings.Contains(result.SQL, "CREATE MATERIALIZED VIEW big_orders") {
		t.Errorf("the SQL does not declare the output table:\n%s", result.SQL)
	}
	if result.Generation == 0 {
		t.Error("every answer should carry a generation, so a late one can be dropped")
	}
}

// A mistake comes back at the node, the field and the characters it is
// about, and the steps after it are blocked rather than wrong.
func TestEditorValidatePlacesAMistake(t *testing.T) {
	testServer, project := editorServer(t)
	document := editorDocument(filepath.Join(project, "landing", "orders"))
	document["nodes"].([]map[string]any)[1]["fields"] = map[string]string{"condition": "amuont > 500"}

	response := postEditor(t, testServer.URL, "/api/editor/validate", map[string]any{"document": document})
	result := decodeEditor[struct {
		Nodes map[string]struct {
			State     string `json:"state"`
			BlockedBy string `json:"blocked_by"`
		} `json:"nodes"`
		Problems []struct {
			Node       string `json:"node"`
			Field      string `json:"field"`
			Span       []int  `json:"span"`
			Message    string `json:"message"`
			Suggestion string `json:"suggestion"`
		} `json:"problems"`
	}](t, response)

	if len(result.Problems) != 1 {
		t.Fatalf("want one problem, got %+v", result.Problems)
	}
	problem := result.Problems[0]
	if problem.Node != "n_filt" || problem.Field != "condition" {
		t.Errorf("the problem is at %s.%s, want n_filt.condition", problem.Node, problem.Field)
	}
	if len(problem.Span) != 2 || problem.Span[0] != 0 || problem.Span[1] != 6 {
		t.Errorf("the span is %v, want the six characters of amuont", problem.Span)
	}
	if problem.Suggestion != "amount" {
		t.Errorf("the suggestion is %q, want amount", problem.Suggestion)
	}
	if state := result.Nodes["n_sink"].State; state != "blocked" {
		t.Errorf("the step after the mistake is %s, want blocked", state)
	}
	if blamed := result.Nodes["n_sink"].BlockedBy; blamed != "n_filt" {
		t.Errorf("the blocked step blames %q, want n_filt", blamed)
	}
}

// Preview reads rows through the real engine and writes nothing.
func TestEditorPreviewReadsRowsAndWritesNothing(t *testing.T) {
	testServer, project := editorServer(t)
	document := editorDocument(filepath.Join(project, "landing", "orders"))

	response := postEditor(t, testServer.URL, "/api/editor/preview",
		map[string]any{"document": document, "node": "n_filt"})
	if response.StatusCode != http.StatusOK {
		t.Fatalf("POST /api/editor/preview = %s", response.Status)
	}
	preview := decodeEditor[inspect.Rows](t, response)
	// The editor's preview answers in the inspector's shape: the same
	// weights, the same provenance, and the same promise that looking
	// wrote nothing. The node id that comes back is the document's own.
	if preview.Node != "n_filt" {
		t.Errorf("the preview is of %q, want n_filt", preview.Node)
	}
	if preview.Source != inspect.FromPreview {
		t.Errorf("the preview says its source is %q", preview.Source)
	}
	if len(preview.Rows) != 2 {
		t.Errorf("the filter keeps 2 of 3 rows, got %d: %v", len(preview.Rows), preview.Rows)
	}
	if len(preview.Weights) != len(preview.Rows) {
		t.Errorf("%d rows came with %d weights", len(preview.Rows), len(preview.Weights))
	}
	for index, weight := range preview.Weights {
		if weight != 1 {
			t.Errorf("row %d of a first read has weight %d, want 1", index, weight)
		}
	}
	if preview.Provenance.WroteAnything {
		t.Error("a preview says it wrote something")
	}
	if preview.Provenance.Sampled != 2 || preview.Provenance.Total != 2 {
		t.Errorf("the preview counted %d of %d rows, want 2 of 2", preview.Provenance.Sampled, preview.Provenance.Total)
	}

	// The same endpoint answers with the comparison and the profiles, so
	// the editor's panel is the dashboard's panel.
	response = postEditor(t, testServer.URL, "/api/editor/preview",
		map[string]any{"document": document, "node": "n_filt", "view": "compare"})
	compare := decodeEditor[inspect.Comparison](t, response)
	if compare.RowsIn != 3 || compare.RowsOut != 2 || compare.Dropped != 1 {
		t.Errorf("compare = %d in, %d out, %d dropped; want 3/2/1", compare.RowsIn, compare.RowsOut, compare.Dropped)
	}
	if compare.Align != inspect.AlignKeep {
		t.Errorf("a filter aligns as %q, want keep", compare.Align)
	}
	if len(compare.Output.Dropped) != 1 || compare.Output.Dropped[0].Why == "" {
		t.Errorf("the dropped row does not name what dropped it: %+v", compare.Output.Dropped)
	}
	response = postEditor(t, testServer.URL, "/api/editor/preview",
		map[string]any{"document": document, "node": "n_filt", "view": "profile"})
	profiles := decodeEditor[inspect.ProfileSet](t, response)
	if len(profiles.Profiles) == 0 {
		t.Error("the profile view of a step with rows has no profiles")
	}
	if entries, _ := os.ReadDir(filepath.Join(project, "_lake")); len(entries) != 0 {
		t.Errorf("a preview wrote into the lake: %v", entries)
	}
}

// Saving writes the SQL where sqlproject.LoadDir looks for it, and
// refuses a document that does not compile.
func TestEditorSaveWritesSQLAndRefusesABrokenOne(t *testing.T) {
	testServer, project := editorServer(t)
	document := editorDocument(filepath.Join(project, "landing", "orders"))

	response := postEditor(t, testServer.URL, "/api/editor/save", map[string]any{"document": document})
	if response.StatusCode != http.StatusOK {
		t.Fatalf("POST /api/editor/save = %s", response.Status)
	}
	saved := decodeEditor[struct {
		Path string `json:"path"`
		SQL  string `json:"sql"`
	}](t, response)
	// The path is said from the project folder, the way a person finds
	// the file, not from the root of the drive.
	if saved.Path != "shop/shop.sql" {
		t.Errorf("the save answered with path %q, want %q", saved.Path, "shop/shop.sql")
	}
	written, err := os.ReadFile(filepath.Join(project, "shop", "shop.sql"))
	if err != nil {
		t.Fatalf("the editor saved to %s but nothing is there: %v", saved.Path, err)
	}
	if !strings.Contains(string(written), "CREATE MATERIALIZED VIEW big_orders") {
		t.Errorf("the saved SQL does not declare the table:\n%s", written)
	}

	// The same document, now loadable back onto a canvas.
	back, err := http.Get(testServer.URL + "/api/editor/document/shop")
	if err != nil {
		t.Fatal(err)
	}
	defer back.Body.Close()
	loaded := decodeEditor[struct {
		Nodes []struct {
			Kind     string `json:"kind"`
			Position struct {
				Left float64 `json:"x"`
			} `json:"position"`
		} `json:"nodes"`
	}](t, back)
	if len(loaded.Nodes) != 3 {
		t.Fatalf("the saved SQL came back as %d steps, want 3", len(loaded.Nodes))
	}

	// A document that does not compile is refused, with the problems.
	document["nodes"].([]map[string]any)[1]["fields"] = map[string]string{"condition": "amuont > 500"}
	refused := postEditor(t, testServer.URL, "/api/editor/save", map[string]any{"document": document})
	if refused.StatusCode != http.StatusConflict {
		t.Fatalf("saving a broken pipeline = %s, want 409", refused.Status)
	}
	unchanged, err := os.ReadFile(filepath.Join(project, "shop", "shop.sql"))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(written, unchanged) {
		t.Error("a refused save changed the file on disk")
	}
}

// A server with no project folder still draws and still checks, but it
// says it cannot save, so the page can grey the button out.
func TestEditorWithoutAProjectCannotSave(t *testing.T) {
	srv := server.New(
		server.Checkpoints(t.TempDir()),
		server.Dashboard(), server.NoSignals(), server.Logger(quiet()),
	)
	testServer := httptest.NewServer(srv.Handler())
	defer testServer.Close()

	response, err := http.Get(testServer.URL + "/api/editor/catalog")
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	catalog := decodeEditor[struct {
		Editable bool `json:"editable"`
	}](t, response)
	if catalog.Editable {
		t.Error("a server with no project folder should not claim it can save")
	}
}

// The folder browser opens the project's folders, counts the files a
// source could read in each, and never opens anything above the project.
func TestEditorFoldersStayInsideTheProject(t *testing.T) {
	testServer, project := editorServer(t)
	type listing struct {
		Path    string `json:"path"`
		Parent  string `json:"parent"`
		Top     bool   `json:"top"`
		Folders []struct {
			Name      string `json:"name"`
			Path      string `json:"path"`
			Full      string `json:"full"`
			DataFiles int    `json:"data_files"`
		} `json:"folders"`
		DataFiles int `json:"data_files"`
	}
	open := func(inside string) (*http.Response, error) {
		return http.Get(testServer.URL + "/api/editor/folders?path=" + url.QueryEscape(inside))
	}

	response, err := open("")
	if err != nil {
		t.Fatal(err)
	}
	top := decodeEditor[listing](t, response)
	if !top.Top || len(top.Folders) != 1 || top.Folders[0].Name != "landing" {
		t.Fatalf("the project's top folder lists %+v, want only landing (the engine's _lake is not a place files land)", top.Folders)
	}

	response, err = open("landing")
	if err != nil {
		t.Fatal(err)
	}
	landing := decodeEditor[listing](t, response)
	if landing.Parent != "" || len(landing.Folders) != 1 {
		t.Fatalf("landing lists %+v with parent %q", landing.Folders, landing.Parent)
	}
	orders := landing.Folders[0]
	if orders.Path != "landing/orders" || orders.DataFiles != 1 {
		t.Errorf("landing/orders is %+v, want path landing/orders with 1 data file", orders)
	}
	if orders.Full != filepath.ToSlash(filepath.Join(project, "landing", "orders")) {
		t.Errorf("landing/orders has full path %q", orders.Full)
	}

	for _, outside := range []string{"..", "../..", "landing/../..", "/"} {
		response, err := open(outside)
		if err != nil {
			t.Fatal(err)
		}
		response.Body.Close()
		if outside == "/" {
			// A leading slash is read inside the project: it is the top.
			if response.StatusCode != http.StatusOK {
				t.Errorf("folders?path=%q = %s, want the project's top", outside, response.Status)
			}
			continue
		}
		if response.StatusCode != http.StatusNotFound {
			t.Errorf("folders?path=%q = %s, want 404: the browser must not leave the project", outside, response.Status)
		}
	}
}

func TestEditorRejectsStaleSaves(t *testing.T) {
	app, root := editorServer(t)
	document := editorDocument(filepath.Join(root, "landing", "orders"))
	save := func(base string, status int) string {
		t.Helper()
		response := postEditor(t, app.URL, "/api/editor/save", map[string]any{"document": document, "base_revision": base})
		if response.StatusCode != status {
			t.Fatalf("save %s, want %d", response.Status, status)
		}
		return decodeEditor[struct {
			Revision string `json:"revision"`
		}](t, response).Revision
	}
	first := save("", 200)
	if first == "" || save("", 200) != first {
		t.Fatal("retry changed the revision")
	}
	nodes := document["nodes"].([]map[string]any)
	nodes[0]["position"] = map[string]any{"x": 712, "y": 37}
	second := save(first, 200)
	if second == first {
		t.Fatal("moving a step did not change the revision")
	}
	nodes[1]["fields"] = map[string]string{"condition": "amount > 1"}
	save(first, 412)
	save("", 412)
	back, err := http.Get(app.URL + "/api/editor/document/shop")
	if err != nil {
		t.Fatal(err)
	}
	defer back.Body.Close()
	loaded := decodeEditor[struct {
		Revision string `json:"revision"`
		Nodes    []struct {
			NodeID   string             `json:"id"`
			Position map[string]float64 `json:"position"`
			Fields   map[string]string  `json:"fields"`
		} `json:"nodes"`
	}](t, back)
	if loaded.Revision != second || len(loaded.Nodes) != 3 || loaded.Nodes[0].NodeID != "n_read" || loaded.Nodes[0].Position["x"] != 712 || loaded.Nodes[1].Fields["condition"] != "amount > 500" {
		t.Fatalf("unexpected saved document: %+v", loaded)
	}
	path := filepath.Join(root, "shop", "shop.sql")
	if err := os.WriteFile(path, []byte("broken SQL"), 0644); err != nil {
		t.Fatal(err)
	}
	save(second, 412)
	broken, err := http.Get(app.URL + "/api/editor/document/shop")
	if err != nil {
		t.Fatal(err)
	}
	defer broken.Body.Close()
	if broken.StatusCode != 422 {
		t.Fatalf("invalid SQL returned %s, want 422", broken.Status)
	}
	if data, err := os.ReadFile(path); err != nil || string(data) != "broken SQL" {
		t.Fatalf("external edit overwritten: %q, %v", data, err)
	}
}

func TestEditorRejectsUnknownAndDuplicateMembers(t *testing.T) {
	app, root := editorServer(t)
	document := editorDocument(filepath.Join(root, "landing", "orders"))
	body, err := json.Marshal(map[string]any{"document": document})
	if err != nil {
		t.Fatal(err)
	}
	for _, bad := range []string{
		strings.Replace(string(body), `"document":`, `"document":null,"document":`, 1),
		strings.Replace(string(body), `"kind":`, `"options":{},"kind":`, 1),
		strings.Replace(string(body), `"schema_version":1`, `"schema_version":2`, 1),
		strings.Replace(string(body), `"format":`, `"format":"csv","format":`, 1),
		string(body) + "{}",
	} {
		response, err := http.Post(app.URL+"/api/editor/save", "application/json", strings.NewReader(bad))
		if err != nil {
			t.Fatal(err)
		}
		response.Body.Close()
		if response.StatusCode != http.StatusBadRequest {
			t.Errorf("accepted %s: %s", bad, response.Status)
		}
	}
	if _, err := os.Stat(filepath.Join(root, "shop", "shop.sql")); !os.IsNotExist(err) {
		t.Fatalf("unexpected SQL file: %v", err)
	}
}

func TestEditorPreservesOriginalSQLThroughRequests(t *testing.T) {
	app, root := editorServer(t)
	path := filepath.Join(root, "shop", "shop.sql")
	if err := os.MkdirAll(filepath.Dir(path), 0755); err != nil {
		t.Fatal(err)
	}
	const original = "-- header\r\nCREATE OR REFRESH STREAMING TABLE orders AS select * from STREAM read_files('landing/orders', format => 'json') WHERE amount /* payment */ > 500;\r\n" +
		"/* second */ CREATE MATERIALIZED VIEW gold AS SELECT amount FROM orders; -- tail"
	if err := os.WriteFile(path, []byte(original), 0644); err != nil {
		t.Fatal(err)
	}
	response, err := http.Get(app.URL + "/api/editor/document/shop")
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	doc := decodeEditor[map[string]any](t, response)
	revision := doc["revision"]
	if doc["path"] != "shop/shop.sql" {
		t.Fatalf("the document's file is %v", doc["path"])
	}
	delete(doc, "revision")
	delete(doc, "path")
	for _, item := range doc["nodes"].([]any) {
		node := item.(map[string]any)
		if node["kind"] == "filter" {
			node["fields"].(map[string]any)["condition"] = "amount > 800"
		}
	}
	want := strings.Replace(original, "500", "800", 1)
	for _, action := range []string{"validate", "save"} {
		reply := postEditor(t, app.URL, "/api/editor/"+action, map[string]any{"document": doc, "base_revision": revision})
		got := decodeEditor[map[string]any](t, reply)
		if reply.StatusCode != http.StatusOK || got["sql"] != want {
			t.Fatalf("%s: %s %+v", action, reply.Status, got)
		}
	}
	if data, err := os.ReadFile(path); err != nil || string(data) != want {
		t.Fatalf("disk SQL %s, %v", data, err)
	}
}

func TestEditorAutoPreviewCapsInputAndDisplay(t *testing.T) {
	live, root := editorServer(t)
	folder := filepath.Join(root, "sample")
	if err := os.Mkdir(folder, 0755); err != nil {
		t.Fatal(err)
	}
	var input strings.Builder
	for index := range 150 {
		fmt.Fprintf(&input, "{\"amount\":%d}\n", index)
	}
	if err := os.WriteFile(filepath.Join(folder, "input.jsonl"), []byte(input.String()), 0644); err != nil {
		t.Fatal(err)
	}
	for _, automatic := range []bool{true, false} {
		response := postEditor(t, live.URL, "/api/editor/preview", map[string]any{"auto": automatic, "document": editorDocument(folder), "node": "n_read", "limit": 5})
		preview := decodeEditor[inspect.Rows](t, response)
		want := 150
		if automatic {
			want = 100
		}
		if response.StatusCode != 200 || len(preview.Rows) != 5 || int(preview.Provenance.Total) != want || preview.Provenance.WroteAnything {
			t.Fatalf("auto %v: %s, %d rows, %+v", automatic, response.Status, len(preview.Rows), preview.Provenance)
		}
	}
}

func TestEditorSelectedStepSQL(t *testing.T) {
	live, root := editorServer(t)
	draft := editorDocument(filepath.Join(root, "landing", "orders"))
	for _, node := range []string{"n_read", "n_filt", "n_sink"} {
		response := postEditor(t, live.URL, "/api/editor/preview", map[string]any{"document": draft, "node": node, "auto": true, "view": "report"})
		result := decodeEditor[struct {
			StepSQL string `json:"step_sql"`
			Steps   []any  `json:"steps"`
		}](t, response)
		if len(result.Steps) == 0 || !strings.Contains(result.StepSQL, "read_files") || strings.Contains(result.StepSQL, "WHERE amount > 500") != (node != "n_read") || strings.Contains(result.StepSQL, "CREATE") {
			t.Fatalf("%s: %#v", node, result)
		}
	}
}

// editorListing is one pipeline of GET /api/editor/pipelines.
type editorListing struct {
	Name     string `json:"name"`
	Path     string `json:"path"`
	Editable bool   `json:"editable"`
	Reason   string `json:"reason"`
	Deployed bool   `json:"deployed"`
	Changed  bool   `json:"changed"`
	Saved    string `json:"saved"`
}

// manyPipelinesServer serves a copy of examples/sql-many-pipelines, whose
// pipelines are in pipelines/<name>/ and not directly under the project,
// with a Go pipeline next to them.
func manyPipelinesServer(t *testing.T) (*httptest.Server, string) {
	t.Helper()
	project := t.TempDir()
	example := filepath.Join("..", "examples", "sql-many-pipelines")
	for _, folder := range []string{"pipelines", "landing"} {
		if err := os.CopyFS(filepath.Join(project, folder), os.DirFS(filepath.Join(example, folder))); err != nil {
			t.Fatal(err)
		}
	}
	t.Chdir(project)
	cfg, err := config.Discover(project)
	if err != nil {
		t.Fatal(err)
	}
	golang := stream.NewPipeline("golang", stream.Storage(cfg.Storage))
	golang.SQLFile("golang.sql", "CREATE MATERIALIZED VIEW go_orders AS SELECT * FROM read_files('landing/orders', format => 'json');")
	srv, err := server.FromConfig(cfg, server.NoSignals(), server.Logger(quiet()), server.Token(""),
		server.Pipeline(golang, schedule.Manual()))
	if err != nil {
		t.Fatal(err)
	}
	testServer := httptest.NewServer(srv.Handler())
	t.Cleanup(testServer.Close)
	return testServer, project
}

// The editor lists every pipeline the service runs, wherever its SQL is,
// and says why it cannot open the ones it cannot. It once looked only at
// the folders directly under the project and said "No saved pipelines"
// while three ran.
func TestEditorListsEveryRunningPipeline(t *testing.T) {
	testServer, _ := manyPipelinesServer(t)
	browser := client{t: t, base: testServer.URL}
	var found struct {
		Pipelines []editorListing `json:"pipelines"`
	}
	browser.get("/api/editor/pipelines", &found)
	byName := map[string]editorListing{}
	for _, item := range found.Pipelines {
		byName[item.Name] = item
	}
	if len(found.Pipelines) != 4 {
		t.Fatalf("listed %+v, want audit, golang, ingest and reports", found.Pipelines)
	}
	for _, name := range []string{"audit", "ingest", "reports"} {
		item := byName[name]
		if !item.Deployed || item.Path != "pipelines/"+name+"/"+name+".sql" {
			t.Errorf("%s: %+v", name, item)
		}
		if item.Editable == (item.Reason != "") {
			t.Errorf("%s: editable %v with reason %q", name, item.Editable, item.Reason)
		}
		if item.Editable && (item.Changed || item.Saved == "") {
			t.Errorf("%s: %+v", name, item)
		}
	}
	golang := byName["golang"]
	if golang.Editable || !golang.Deployed || !strings.Contains(golang.Reason, "built in Go") {
		t.Errorf("golang: %+v", golang)
	}
}

// Opening a running pipeline loads its real file, or says why it cannot.
// It never opens an empty canvas with the name of a running pipeline,
// because a save from there would make a second copy of it.
func TestEditorOpensRunningPipelinesWhereTheyRun(t *testing.T) {
	testServer, project := manyPipelinesServer(t)
	browser := client{t: t, base: testServer.URL}
	var found struct {
		Pipelines []editorListing `json:"pipelines"`
	}
	browser.get("/api/editor/pipelines", &found)
	for _, item := range found.Pipelines {
		status, body := browser.do("GET", "/api/editor/document/"+item.Name, nil)
		if !item.Editable {
			if status != http.StatusUnprocessableEntity || !strings.Contains(string(body), item.Reason) {
				t.Errorf("open %s: %d %s, want 422 with %q", item.Name, status, body, item.Reason)
			}
			continue
		}
		var document struct {
			Pipeline string           `json:"pipeline"`
			Revision string           `json:"revision"`
			Path     string           `json:"path"`
			Nodes    []map[string]any `json:"nodes"`
		}
		if err := json.Unmarshal(body, &document); err != nil || status != http.StatusOK {
			t.Fatalf("open %s: %d %s", item.Name, status, body)
		}
		if document.Revision == "" || len(document.Nodes) == 0 || document.Path != item.Path {
			t.Errorf("open %s: an empty or wrong canvas: %s", item.Name, body)
		}
	}

	// A save under the name of the Go pipeline is refused and writes no
	// folder for it.
	draft := editorDocument("landing/orders")
	draft["pipeline"] = "golang"
	response := postEditor(t, testServer.URL, "/api/editor/save", map[string]any{"document": draft})
	failure := decodeEditor[map[string]string](t, response)
	if response.StatusCode != http.StatusConflict || !strings.Contains(failure["error"], "built in Go") {
		t.Fatalf("save golang: %s %v", response.Status, failure)
	}
	if _, err := os.Stat(filepath.Join(project, "golang")); !os.IsNotExist(err) {
		t.Fatalf("the refused save wrote a folder: %v", err)
	}
}
