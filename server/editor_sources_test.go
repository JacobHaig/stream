package server_test

import (
	"net/http"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/uhstray-io/stream/internal/catalog"
	"github.com/uhstray-io/stream/observe"
)

type pickerSources struct {
	Profiles []string `json:"kafka_connections"`
	Tables   []struct {
		catalog.Entry
		SamePipeline bool `json:"same_pipeline"`
	}
	Connectors []struct {
		ConnectorID string `json:"id"`
		Available   bool
		Description string
	}
}

func TestEditorSourcesEmpty(t *testing.T) {
	t.Setenv("STREAM_KAFKA_INVENTORY_BROKERS", "broker.invalid:9093")
	live, _ := editorServer(t)
	var sources pickerSources
	(&client{t: t, base: live.URL}).get("/api/editor/sources", &sources)
	if sources.Tables == nil || len(sources.Tables) != 0 {
		t.Fatalf("empty catalog: %+v", sources.Tables)
	}
	if !slices.Contains(sources.Profiles, "inventory") || strings.Contains(strings.Join(sources.Profiles, ","), "broker.invalid") {
		t.Fatalf("invalid Kafka profiles: %q", sources.Profiles)
	}
	available := map[string]bool{}
	for _, connector := range sources.Connectors {
		if connector.Description == "" {
			t.Fatalf("missing description for %s", connector.ConnectorID)
		}
		available[connector.ConnectorID] = connector.Available
	}
	for _, name := range []string{"catalog", "manual", "local", "s3", "adls", "kafka", "delta"} {
		if !available[name] {
			t.Errorf("missing connector %s", name)
		}
	}
}

func tableDraft(pipeline, location, output string) map[string]any {
	document := editorDocument("")
	document["pipeline"] = pipeline
	nodes := document["nodes"].([]map[string]any)
	nodes[0]["kind"] = "read_table"
	nodes[0]["fields"] = map[string]string{"location": location}
	nodes[2]["fields"] = map[string]string{"name": output}
	return document
}

func TestEditorSourcesInventoryAndGuards(t *testing.T) {
	cfg, base := deployProject(t)
	srv, address, _ := serveDeploy(t, cfg)
	initial := deployDraft(t, address, base, editorDocument("landing/orders"), http.StatusOK)
	if update := deployUpdate(t, srv, initial); update.State != observe.UpdateCompleted {
		t.Fatalf("shop: %+v", update)
	}
	api := &client{t: t, base: address}
	var location string
	for _, name := range []string{"shop", "report"} {
		var sources pickerSources
		api.get("/api/editor/sources?pipeline="+name, &sources)
		if len(sources.Tables) != 1 {
			t.Fatalf("tables: %+v", sources.Tables)
		}
		item := sources.Tables[0]
		if item.Catalog != "main" || item.Schema != "shop" || item.Name != "big_orders" || item.Location == "" || item.SamePipeline != (name == "shop") || len(item.Columns) < 3 {
			t.Fatalf("source available to %s: %+v", name, item)
		}
		location = item.Location
	}
	for _, testCase := range []struct{ pipeline, source, output, message string }{
		{"shop", location, "other", "existing"},
		{"report", location, "big_orders", "different output"},
		{"report", filepath.Join(t.TempDir(), "unknown"), "other", "source catalog"},
	} {
		document := tableDraft(testCase.pipeline, testCase.source, testCase.output)
		for _, action := range []string{"preview", "validate", "changes", "save", "deploy"} {
			resp := postEditor(t, address, "/api/editor/"+action, map[string]any{"document": document})
			result := decodeEditor[deployment](t, resp)
			if resp.StatusCode != http.StatusBadRequest || !strings.Contains(result.Error, testCase.message) {
				t.Fatalf("%s %s: %d %+v", action, testCase.pipeline, resp.StatusCode, result)
			}
		}
	}
}
