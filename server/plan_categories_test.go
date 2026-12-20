package server_test

import (
	"net/http"
	"os"
	"path/filepath"
	"testing"
)

// categoriesYAML has one SQL pipeline whose parameter is used only by a
// check that reports.
const categoriesYAML = `log: { level: error }
defaults: { trigger: manual }
pipelines:
  - name: shop
    sql: shop
    parameters: { largest: { type: int, default: 1000 } }
`

const categoriesSQL = "CREATE STREAMING TABLE orders AS SELECT * FROM STREAM read_files('landing/', format => 'json');\n" +
	"CREATE MATERIALIZED VIEW checked (CONSTRAINT small EXPECT (amount < {{ largest }})) AS SELECT id, amount FROM orders;\n" +
	"CREATE MATERIALIZED VIEW total AS SELECT SUM(amount) AS amount FROM checked;\n"

// TestPlanCategoriesInTheAPI: a settings dry run and a run's dry run carry
// the action and category of each table, for the run and for the way back.
// A parameter used only by a check that reports is a check-only change,
// and the table below it is kept.
func TestPlanCategoriesInTheAPI(t *testing.T) {
	dir := t.TempDir()
	for path, text := range map[string]string{"stream.yaml": categoriesYAML, "shop/shop.sql": categoriesSQL,
		"landing/1.json": "{\"id\":1,\"amount\":5}\n{\"id\":2,\"amount\":7}\n"} {
		if err := os.MkdirAll(filepath.Dir(filepath.Join(dir, path)), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, path), []byte(text), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	t.Chdir(dir)
	srv, base, stop := settingsServer(t, dir)
	defer stop()
	runAndWait(t, srv, base, nil)

	want := map[string]tableChange{
		"orders":  {Table: "orders", Decision: "unchanged", Action: "keep"},
		"checked": {Table: "checked", Decision: "recompute", Action: "check_only", Category: "directly_non_breaking"},
		"total":   {Table: "total", Decision: "keep", Action: "keep", Category: "indirectly_non_breaking"},
	}
	same := func(what string, changes []tableChange) {
		t.Helper()
		if len(changes) != len(want) {
			t.Fatalf("%s: %+v", what, changes)
		}
		for _, change := range changes {
			if change != want[change.Table] {
				t.Errorf("%s: %+v, want %+v", what, change, want[change.Table])
			}
		}
	}
	body := map[string]any{"parameters": map[string]string{"largest": "6"}}
	var dry changeReply
	if status := sendJSON(t, http.MethodPut, base+"/api/pipelines/shop/settings?dry_run=true", body, &dry); status != http.StatusOK || !dry.DefinitionChanged {
		t.Fatalf("settings dry run: %d %+v", status, dry)
	}
	same("settings dry run", dry.Changes)

	var planned changeReply
	if status := sendJSON(t, http.MethodPost, base+"/api/pipelines/shop/run?dry_run=true", body, &planned); status != http.StatusOK {
		t.Fatalf("run dry run: %d %+v", status, planned)
	}
	same("the run", planned.Changes)
	same("the way back", planned.RevertChanges)

	// The run keeps total: it is not computed again.
	override := runAndWait(t, srv, base, body)
	update, _ := srv.Recorder().Update("shop", mustInt(t, override.UpdateID))
	found := false
	for _, flow := range update.Flows {
		if flow.Table != "total" {
			continue
		}
		found = true
		if flow.Decision == nil || flow.Decision.Kind != "keep" || flow.Recomputed {
			t.Errorf("total in the run: %+v", flow)
		}
	}
	if !found {
		t.Errorf("the run has no flow for total: %+v", update.Flows)
	}
}
