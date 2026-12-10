package server_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/uhstray-io/stream/internal/catalog"
	"github.com/uhstray-io/stream/schedule"
	"github.com/uhstray-io/stream/server"
)

// The catalog API shows every table of a running service in
// catalog.schema.table form, with its columns, versions, lineage and
// rows, and the service writes what it knows into the lake.
func TestCatalogAPI(t *testing.T) {
	l := newLake(t)
	l.drop(t, 4)
	ingest, analytics := l.pipelines()
	srv := server.New(
		server.Pipeline(ingest, schedule.Every(30*time.Millisecond)),
		server.Pipeline(analytics, schedule.Every(50*time.Millisecond)),
		server.Checkpoints(l.checkpoints), server.Storage(l.storage),
		server.NoSignals(), server.Logger(quiet()), server.SampleEvery(50*time.Millisecond, 100),
	)
	ts := httptest.NewServer(srv.Handler())
	t.Cleanup(ts.Close)
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- srv.RunService(ctx) }()
	defer func() {
		cancel()
		if err := <-done; err != nil {
			t.Errorf("RunService = %v", err)
		}
	}()
	c := &client{t: t, base: ts.URL}

	// The tree holds one catalog with a schema per pipeline.
	var tree catalog.Tree
	waitFor(t, "both tables in the catalog, with rows", func() bool {
		tree = catalog.Tree{}
		c.get("/api/catalog", &tree)
		if len(tree.Catalogs) != 1 || len(tree.Catalogs[0].Schemas) != 2 {
			return false
		}
		for _, s := range tree.Catalogs[0].Schemas {
			for _, tb := range s.Tables {
				if tb.Stats.Rows == nil || *tb.Stats.Rows == 0 {
					return false
				}
			}
		}
		return true
	})
	cv := tree.Catalogs[0]
	if cv.Name != catalog.DefaultCatalog || cv.Tables != 2 {
		t.Fatalf("catalog = %+v, want %s with 2 tables", cv, catalog.DefaultCatalog)
	}
	schemas := []string{cv.Schemas[0].Name, cv.Schemas[1].Name}
	if !slices.Equal(schemas, []string{"analytics", "ingest"}) {
		t.Fatalf("schemas = %v, want the pipelines", schemas)
	}
	per := cv.Schemas[0].Tables[0]
	if per.Name != "per_page" || per.Type != catalog.TypeMaterializedView || per.Pipeline != "analytics" {
		t.Fatalf("per_page = %+v", per.Entry)
	}
	if !slices.Contains(per.Upstream, "main.ingest.views") {
		t.Fatalf("per_page upstream = %v, want main.ingest.views", per.Upstream)
	}

	// One schema, one table, and the table's detail.
	var sv catalog.SchemaView
	c.get("/api/catalog/main/ingest", &sv)
	if len(sv.Tables) != 1 || sv.Tables[0].Name != "views" || sv.Pipeline != "ingest" {
		t.Fatalf("schema ingest = %+v", sv)
	}
	var d catalog.Details
	c.get("/api/catalog/main/ingest/views", &d)
	if d.Type != catalog.TypeStreamingTable || d.Format != catalog.FormatStream || d.Location == "" {
		t.Fatalf("views = %+v", d.Entry)
	}
	if len(d.Columns) == 0 || len(d.Versions) == 0 || len(d.SchemaHistory) == 0 {
		t.Fatalf("views detail: %d columns, %d versions, %d schema versions", len(d.Columns), len(d.Versions), len(d.SchemaHistory))
	}
	if !slices.Contains(d.Upstream, "source:view_files") {
		t.Fatalf("views upstream = %v, want the files source", d.Upstream)
	}
	if !slices.Contains(d.Downstream, "main.analytics.per_page") {
		t.Fatalf("views downstream = %v, want main.analytics.per_page", d.Downstream)
	}
	if d.Stats.Rows == nil || *d.Stats.Rows != 4 {
		t.Fatalf("views rows = %v, want 4", d.Stats.Rows)
	}

	// A preview of the rows, with a limit.
	var p catalog.Preview
	c.get("/api/catalog/main/ingest/views/preview?limit=2", &p)
	if len(p.Rows) != 2 || p.Total != 4 || !p.Truncated || len(p.Columns) == 0 {
		t.Fatalf("preview = %+v", p)
	}

	// Names the catalog does not hold are 404, not 500.
	for _, path := range []string{"/api/catalog/nope", "/api/catalog/main/nope", "/api/catalog/main/ingest/nope",
		"/api/catalog/main/ingest/nope/preview"} {
		if code, body := c.do("GET", path, nil); code != http.StatusNotFound {
			t.Errorf("GET %s = %d %s, want 404", path, code, body)
		}
	}

	// The service registered the tables in the lake, as readable JSON.
	descriptor := filepath.Join(l.storage, "_catalog", "ingest", "views.json")
	waitFor(t, "the descriptor on disk", func() bool { _, err := os.Stat(descriptor); return err == nil })
	var stored catalog.Entry
	readFileJSON(t, descriptor, &stored)
	if stored.Schema != "ingest" || stored.Name != "views" || stored.Pipeline != "ingest" ||
		stored.Type != catalog.TypeStreamingTable || stored.Format != catalog.FormatStream {
		t.Fatalf("stored descriptor = %+v", stored)
	}
	var info catalog.Info
	readFileJSON(t, filepath.Join(l.storage, "_catalog", "_catalog.json"), &info)
	if info.Name != catalog.DefaultCatalog {
		t.Fatalf("catalog info = %+v", info)
	}

	// A table of the lake that no pipeline claims is still listed: the
	// catalog needs no registration to find it.
	if err := os.MkdirAll(filepath.Join(l.storage, "legacy", "_log"), 0o777); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(l.storage, "legacy", "_log", "00000000000000000001.json"),
		[]byte(`{"version":1,"tableId":"x","timestamp":"2026-12-10T00:00:00Z","txn":"t","adds":[],"removes":[],"dataChange":true}`), 0o666); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "the unclaimed table", func() bool {
		var tr catalog.Tree
		c.get("/api/catalog", &tr)
		for _, cc := range tr.Catalogs {
			for _, s := range cc.Schemas {
				if s.Name != catalog.DefaultSchema {
					continue
				}
				for _, tb := range s.Tables {
					if tb.Name == "legacy" {
						return true
					}
				}
			}
		}
		return false
	})
}

func readFileJSON(t *testing.T, path string, v any) {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(data, v); err != nil {
		t.Fatalf("%s: %v\n%s", path, err, data)
	}
}
