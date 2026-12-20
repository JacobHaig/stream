package server_test

import (
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/uhstray-io/stream/config"
	"github.com/uhstray-io/stream/observe"
	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/table"
	"github.com/uhstray-io/stream/zset"
)

// editorStep is one step of a document the editor serves.
type editorStep struct {
	StepID string            `json:"id"`
	Kind   string            `json:"kind"`
	Fields map[string]string `json:"fields"`
}

// openEditorDocument loads a pipeline's document, with its revision.
func openEditorDocument(t *testing.T, base, name string) (map[string]any, []editorStep) {
	t.Helper()
	status, body := (&client{t: t, base: base}).do("GET", "/api/editor/document/"+name, nil)
	if status != http.StatusOK {
		t.Fatalf("open %s: %d %s", name, status, body)
	}
	var document map[string]any
	var steps struct {
		Nodes []editorStep `json:"nodes"`
	}
	if err := json.Unmarshal(body, &document); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(body, &steps); err != nil {
		t.Fatal(err)
	}
	return document, steps.Nodes
}

// The three pipelines of examples/sql-many-pipelines open in the editor:
// ingest has an expectation and an AUTO CDC flow, and reports joins two
// tables of ingest by their names. Saving each without a change keeps its
// file as it is, and validation finds the tables of ingest that reports
// reads.
func TestEditorOpensEveryExamplePipeline(t *testing.T) {
	testServer, project := manyPipelinesServer(t)
	browser := client{t: t, base: testServer.URL}
	// The tables of ingest as its first update writes them, so that the
	// columns reports names exist.
	cfg, err := config.Discover(project)
	if err != nil {
		t.Fatal(err)
	}
	for name, columns := range map[string][]row.Column{
		"orders":    {{Name: "order_id", Kind: row.KindInt}, {Name: "customer_id", Kind: row.KindInt}, {Name: "amount", Kind: row.KindInt}},
		"customers": {{Name: "id", Kind: row.KindInt}, {Name: "region", Kind: row.KindString}},
	} {
		writer, err := table.OpenWriter(t.Context(), filepath.Join(cfg.Storage, name), table.WriterID{Pipeline: "ingest", Table: name})
		if err != nil {
			t.Fatal(err)
		}
		if _, _, err := writer.CommitRows(t.Context(), 1, row.MustSchema(columns...), zset.Batch[row.Row]{}); err != nil {
			t.Fatal(err)
		}
	}
	var found struct {
		Pipelines []editorListing `json:"pipelines"`
	}
	browser.get("/api/editor/pipelines", &found)
	for _, item := range found.Pipelines {
		if item.Name != "golang" && !item.Editable {
			t.Errorf("%s cannot be opened: %s", item.Name, item.Reason)
		}
	}
	for name, want := range map[string]string{
		"audit":   "read_files filter streaming_table aggregate materialized_view",
		"ingest":  "read_files streaming_table sql_statement sql_statement",
		"reports": "read_table aggregate materialized_view read_table read_table join aggregate materialized_view",
	} {
		document, steps := openEditorDocument(t, testServer.URL, name)
		var kinds []string
		for _, step := range steps {
			kinds = append(kinds, step.Kind)
			switch {
			case step.Kind == "streaming_table" && name == "ingest" && !strings.Contains(step.Fields["expectations"], "amount_is_positive"):
				t.Errorf("ingest lost its expectation: %v", step.Fields)
			case step.Kind == "join" && (step.Fields["left_alias"] != "" || step.Fields["on"] != "customer_id = id"):
				t.Errorf("reports' join: %v", step.Fields)
			}
		}
		if got := strings.Join(kinds, " "); got != want {
			t.Errorf("%s: steps %s, want %s", name, got, want)
		}

		path := filepath.Join(project, "pipelines", name, name+".sql")
		before, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		revision := document["revision"]
		delete(document, "revision")
		delete(document, "path")
		validated := postEditor(t, testServer.URL, "/api/editor/validate", map[string]any{"document": document})
		var result struct {
			Problems []struct{ Severity, Message string }
		}
		if err := json.NewDecoder(validated.Body).Decode(&result); err != nil || validated.StatusCode != http.StatusOK {
			t.Fatalf("validate %s: %s %v", name, validated.Status, err)
		}
		for _, problem := range result.Problems {
			if problem.Severity == "error" {
				t.Errorf("validate %s: %s", name, problem.Message)
			}
		}
		saved := postEditor(t, testServer.URL, "/api/editor/save", map[string]any{"base_revision": revision, "document": document})
		if result := decodeEditor[deployment](t, saved); saved.StatusCode != http.StatusOK {
			t.Fatalf("save %s: %s %+v", name, saved.Status, result)
		}
		after, err := os.ReadFile(path)
		if err != nil || string(after) != string(before) {
			t.Errorf("saving %s without a change wrote\n%s", name, after)
		}
	}
}

// A pipeline that reads the tables of another pipeline by name deploys
// from the editor. The definition is loaded with the rest of the project,
// so it finds those tables as it did when the service started.
func TestEditorDeploysAPipelineThatReadsAnother(t *testing.T) {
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
	for _, pipeline := range cfg.Pipelines {
		pipeline.Trigger = config.Trigger{Kind: config.TriggerManual}
	}
	srv, address, _ := serveDeploy(t, cfg)
	if err := srv.Service().RunNow("ingest"); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "ingest to write its tables", func() bool {
		recent := srv.Recorder().Updates("ingest", 0, 1)
		return len(recent) > 0 && recent[0].Ended != nil
	})

	document, steps := openEditorDocument(t, address, "reports")
	revision := document["revision"].(string)
	delete(document, "revision")
	delete(document, "path")
	index := slices.IndexFunc(steps, func(step editorStep) bool { return step.Kind == "join" })
	document["nodes"].([]any)[index].(map[string]any)["fields"].(map[string]any)["kind"] = "left"
	result := deployDraft(t, address, revision, document, http.StatusOK)
	update := deployedUpdateOf(t, srv.Recorder(), "reports", result)
	if update.State != observe.UpdateCompleted {
		t.Fatalf("deployed update: %+v", update)
	}
	written, err := os.ReadFile(filepath.Join(project, "pipelines", "reports", "reports.sql"))
	if err != nil || !strings.Contains(string(written), "FROM orders LEFT JOIN customers ON customer_id = id") {
		t.Fatalf("deployed SQL:\n%s\n%v", written, err)
	}
}

// deployedUpdateOf waits for the update a deployment started.
func deployedUpdateOf(t *testing.T, recorder *observe.Recorder, name string, result deployment) observe.Update {
	t.Helper()
	var update observe.Update
	waitFor(t, "deployed update", func() bool {
		for _, candidate := range recorder.Updates(name, 0, 5) {
			if candidate.Reason == "deploy revision "+result.Revision && candidate.Ended != nil {
				update = candidate
				return true
			}
		}
		return false
	})
	return update
}
