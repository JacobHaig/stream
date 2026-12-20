package server_test

import (
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"

	stream "github.com/uhstray-io/stream"
	"github.com/uhstray-io/stream/config"
	"github.com/uhstray-io/stream/inspect"
	"github.com/uhstray-io/stream/internal/editor"
	"github.com/uhstray-io/stream/observe"
)

func lookupDraft(location string) map[string]any {
	document := tableDraft("report", location, "regional_orders")
	nodes := document["nodes"].([]map[string]any)
	nodes[1]["kind"] = "join"
	nodes[1]["fields"] = map[string]string{"kind": "inner", "on": "left_rows.country = right_rows.market", "left_alias": "left_rows", "right_alias": "right_rows"}
	document["nodes"] = append(nodes, map[string]any{"id": "n_lookup", "kind": "read_manual", "fields": map[string]string{"csv": "market,region\nNorway,North\nSweden,North\n"}})
	edges := document["edges"].([]map[string]any)
	edges[0]["to_port"] = "left"
	document["edges"] = append(edges, map[string]any{"from": "n_lookup", "from_port": "rows", "to": "n_filt", "to_port": "right"})
	return document
}

func TestEditorCatalogToNewTable(t *testing.T) {
	t.Run("filter", func(t *testing.T) { catalogFlow(t, false) })
	t.Run("lookup", func(t *testing.T) { catalogFlow(t, true) })
}

func catalogFlow(t *testing.T, lookup bool) {
	cfg, base := deployProject(t)
	srv, address, stop := serveDeploy(t, cfg)
	initial := deployDraft(t, address, base, editorDocument("landing/orders"), http.StatusOK)
	if update := deployUpdate(t, srv, initial); update.State != observe.UpdateCompleted {
		t.Fatalf("shop: %+v", update)
	}
	var sources pickerSources
	(&client{t: t, base: address}).get("/api/editor/sources?pipeline=report", &sources)
	if len(sources.Tables) != 1 {
		t.Fatalf("sources: %+v", sources)
	}
	location := sources.Tables[0].Location
	document := tableDraft("report", location, "regional_orders")
	expected, nodes := "Norway", 3
	if lookup {
		document = lookupDraft(location)
		expected, nodes = "North", 4
	}
	preview := postEditor(t, address, "/api/editor/preview", map[string]any{"document": document, "node": "n_filt"})
	if preview.StatusCode != http.StatusOK {
		message, _ := decodeBody(preview)
		t.Fatal(message)
	}
	rows := decodeEditor[inspect.Rows](t, preview)
	if len(rows.Rows) != 2 || rows.Provenance.WroteAnything {
		t.Fatalf("preview: %+v", rows)
	}
	response := postEditor(t, address, "/api/editor/save", map[string]any{"document": document})
	result := decodeEditor[deployment](t, response)
	if response.StatusCode != http.StatusOK || result.Revision == "" {
		t.Fatalf("save: %+v", result)
	}
	created := deployDraft(t, address, result.Revision, document, http.StatusOK)
	if update := deployedPipelineUpdate(t, srv, "report", created); update.State != observe.UpdateCompleted || update.RowsAdded != 2 {
		t.Fatalf("live catalog deployment: %+v", update)
	}
	stop()
	loaded, revision, err := (editor.Project{Root: cfg.Dir}).Load("report")
	if err != nil || revision != created.Revision || len(loaded.Nodes) != nodes {
		t.Fatalf("reload: %+v %s %v", loaded, revision, err)
	}
	fresh, err := config.Discover(cfg.Dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, pipeline := range fresh.Pipelines {
		pipeline.Trigger = config.Trigger{Kind: config.TriggerManual}
	}
	current, _, _ := serveDeploy(t, fresh)
	run := func(name string) {
		t.Helper()
		before := current.Recorder().Updates(name, 0, 1)
		if err := current.Service().RunNow(name); err != nil {
			t.Fatal(err)
		}
		waitFor(t, name+" update", func() bool {
			recent := current.Recorder().Updates(name, 0, 1)
			if len(recent) == 0 || (len(before) > 0 && recent[0].ID == before[0].ID) || recent[0].Ended == nil {
				return false
			}
			if recent[0].State != observe.UpdateCompleted {
				t.Fatalf("update: %+v", recent[0])
			}
			return true
		})
	}
	check := func(count int) {
		t.Helper()
		snapshot, err := stream.ReadSnapshot(t.Context(), filepath.Join(fresh.Storage, "regional_orders"))
		if err != nil {
			t.Fatal(err)
		}
		lines := snapshot.Lines()
		if len(lines) != count || !strings.Contains(strings.Join(lines, " "), expected) {
			t.Fatalf("joined rows: %v", lines)
		}
	}
	run("report")
	check(2)
	if err := os.WriteFile("landing/orders/next.json", []byte("{\"id\":4,\"country\":\"Sweden\",\"amount\":890,\"rate\":0.3}\n"), 0644); err != nil {
		t.Fatal(err)
	}
	run("shop")
	run("report")
	check(3)
	run("report")
	check(3)
}
