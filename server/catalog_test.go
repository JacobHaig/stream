package server_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/uhstray-io/stream/internal/catalog"
	"github.com/uhstray-io/stream/lineage"
	"github.com/uhstray-io/stream/schedule"
	"github.com/uhstray-io/stream/server"
)

// The catalog API shows every table of a running service in
// catalog.schema.table form, with its columns, versions, lineage and
// rows, and the service writes what it knows into the lake.
func TestCatalogAPI(t *testing.T) {
	testLake := newLake(t)
	testLake.drop(t, 4)
	ingest, analytics := testLake.pipelines()
	srv := server.New(
		server.Pipeline(ingest, schedule.Every(30*time.Millisecond)),
		server.Pipeline(analytics, schedule.Every(50*time.Millisecond)),
		server.Checkpoints(testLake.checkpoints), server.Storage(testLake.storage),
		server.NoSignals(), server.Logger(quiet()), server.SampleEvery(50*time.Millisecond, 100),
	)
	testServer := httptest.NewServer(srv.Handler())
	t.Cleanup(testServer.Close)
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- srv.RunService(ctx) }()
	defer func() {
		cancel()
		if err := <-done; err != nil {
			t.Errorf("RunService = %v", err)
		}
	}()
	apiClient := &client{t: t, base: testServer.URL}

	// The tree holds one catalog with a schema per pipeline.
	var tree catalog.Tree
	waitFor(t, "both tables in the catalog, with rows", func() bool {
		tree = catalog.Tree{}
		apiClient.get("/api/catalog", &tree)
		if len(tree.Catalogs) != 1 || len(tree.Catalogs[0].Schemas) != 2 {
			return false
		}
		for _, schema := range tree.Catalogs[0].Schemas {
			for _, table := range schema.Tables {
				if table.Stats.Rows == nil || *table.Stats.Rows == 0 {
					return false
				}
			}
		}
		return true
	})
	catalogView := tree.Catalogs[0]
	if catalogView.Name != catalog.DefaultCatalog || catalogView.Tables != 2 {
		t.Fatalf("catalog = %+v, want %s with 2 tables", catalogView, catalog.DefaultCatalog)
	}
	schemas := []string{catalogView.Schemas[0].Name, catalogView.Schemas[1].Name}
	if !slices.Equal(schemas, []string{"analytics", "ingest"}) {
		t.Fatalf("schemas = %v, want the pipelines", schemas)
	}
	per := catalogView.Schemas[0].Tables[0]
	if per.Name != "per_page" || per.Type != catalog.TypeMaterializedView || per.Pipeline != "analytics" {
		t.Fatalf("per_page = %+v", per.Entry)
	}
	if !slices.Contains(per.Upstream, "main.ingest.views") {
		t.Fatalf("per_page upstream = %v, want main.ingest.views", per.Upstream)
	}

	// One schema, one table, and the table's detail.
	var schemaView catalog.SchemaView
	apiClient.get("/api/catalog/main/ingest", &schemaView)
	if len(schemaView.Tables) != 1 || schemaView.Tables[0].Name != "views" || schemaView.Pipeline != "ingest" {
		t.Fatalf("schema ingest = %+v", schemaView)
	}
	var details catalog.Details
	apiClient.get("/api/catalog/main/ingest/views", &details)
	if details.Type != catalog.TypeStreamingTable || details.Format != catalog.FormatStream || details.Location == "" {
		t.Fatalf("views = %+v", details.Entry)
	}
	if len(details.Columns) == 0 || len(details.Versions) == 0 || len(details.SchemaHistory) == 0 {
		t.Fatalf("views detail: %d columns, %d versions, %d schema versions", len(details.Columns), len(details.Versions), len(details.SchemaHistory))
	}
	if !slices.Contains(details.Upstream, "source:view_files") {
		t.Fatalf("views upstream = %v, want the files source", details.Upstream)
	}
	if !slices.Contains(details.Downstream, "main.analytics.per_page") {
		t.Fatalf("views downstream = %v, want main.analytics.per_page", details.Downstream)
	}
	if details.Stats.Rows == nil || *details.Stats.Rows != 4 {
		t.Fatalf("views rows = %v, want 4", details.Stats.Rows)
	}

	// A preview of the rows, with a limit.
	var preview catalog.Preview
	apiClient.get("/api/catalog/main/ingest/views/preview?limit=2", &preview)
	if len(preview.Rows) != 2 || preview.Total != 4 || !preview.Truncated || len(preview.Columns) == 0 {
		t.Fatalf("preview = %+v", preview)
	}

	// Names the catalog does not hold are 404, not 500.
	for _, path := range []string{"/api/catalog/nope", "/api/catalog/main/nope", "/api/catalog/main/ingest/nope",
		"/api/catalog/main/ingest/nope/preview"} {
		if code, body := apiClient.do("GET", path, nil); code != http.StatusNotFound {
			t.Errorf("GET %s = %d %s, want 404", path, code, body)
		}
	}

	// The service registered the tables in the lake, as readable JSON.
	descriptor := filepath.Join(testLake.storage, "_catalog", "ingest", "views.json")
	waitFor(t, "the descriptor on disk", func() bool { _, err := os.Stat(descriptor); return err == nil })
	var stored catalog.Entry
	readFileJSON(t, descriptor, &stored)
	if stored.Schema != "ingest" || stored.Name != "views" || stored.Pipeline != "ingest" ||
		stored.Type != catalog.TypeStreamingTable || stored.Format != catalog.FormatStream {
		t.Fatalf("stored descriptor = %+v", stored)
	}
	var info catalog.Info
	readFileJSON(t, filepath.Join(testLake.storage, "_catalog", "_catalog.json"), &info)
	if info.Name != catalog.DefaultCatalog {
		t.Fatalf("catalog info = %+v", info)
	}

	// A table of the lake that no pipeline claims is still listed: the
	// catalog needs no registration to find it.
	if err := os.MkdirAll(filepath.Join(testLake.storage, "legacy", "_log"), 0o777); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(testLake.storage, "legacy", "_log", "00000000000000000001.json"),
		[]byte(`{"version":1,"tableId":"x","timestamp":"2026-12-10T00:00:00Z","txn":"t","adds":[],"removes":[],"dataChange":true}`), 0o666); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "the unclaimed table", func() bool {
		var latestTree catalog.Tree
		apiClient.get("/api/catalog", &latestTree)
		for _, lakeCatalog := range latestTree.Catalogs {
			for _, schema := range lakeCatalog.Schemas {
				if schema.Name != catalog.DefaultSchema {
					continue
				}
				for _, table := range schema.Tables {
					if table.Name == "legacy" {
						return true
					}
				}
			}
		}
		return false
	})
}

func readFileJSON(t *testing.T, path string, target any) {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(data, target); err != nil {
		t.Fatalf("%s: %v\n%s", path, err, data)
	}
}

// The service registers a lineage snapshot per table beside the catalog,
// and the catalog's upstream and downstream lists are that same graph seen
// from one table. One graph, two views of it: a lineage edge the catalog
// does not show would be a bug in either.
func TestCatalogLineageIsTheCatalogGraph(t *testing.T) {
	testLake := newLake(t)
	testLake.drop(t, 2)
	ingest, analytics := testLake.pipelines()
	srv := server.New(
		server.Pipeline(ingest, schedule.Every(30*time.Millisecond)),
		server.Pipeline(analytics, schedule.Every(50*time.Millisecond)),
		server.Checkpoints(testLake.checkpoints), server.Storage(testLake.storage),
		server.NoSignals(), server.Logger(quiet()),
	)
	testServer := httptest.NewServer(srv.Handler())
	t.Cleanup(testServer.Close)
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- srv.RunService(ctx) }()
	defer func() {
		cancel()
		if err := <-done; err != nil {
			t.Errorf("RunService = %v", err)
		}
	}()
	apiClient := &client{t: t, base: testServer.URL}

	// The snapshot is a plain file under the lake: no service needed to
	// read it, which is what makes it an artifact and not an API.
	var graph *lineage.Graph
	waitFor(t, "a lineage snapshot per table on disk", func() bool {
		for _, name := range []string{"ingest/views", "analytics/per_page"} {
			parts := strings.Split(name, "/")
			current := filepath.Join(testLake.storage, "_catalog", "_lineage", parts[0], parts[1], "current.json")
			if _, err := os.Stat(current); err != nil {
				return false
			}
		}
		found, err := lineage.Open(testLake.storage).Graph(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		graph = found
		return len(graph.Tables) == 2
	})
	for _, table := range graph.Tables {
		var details catalog.Details
		apiClient.get("/api/catalog/main/"+table.Schema+"/"+table.Name, &details)
		// A table edge is named the same on both sides. A source edge
		// is a source of this pipeline, which the catalog shows either
		// as "source:<name>" or, when the source reads another
		// pipeline's table, as that table: either way it is one entry.
		tables, sources := 0, 0
		got := map[string]bool{}
		for _, reads := range details.Upstream {
			got[reads] = true
		}
		for _, edge := range table.TableEdges() {
			if edge.Kind == lineage.KindSource {
				sources++
				continue
			}
			tables++
			if name := catalog.DefaultCatalog + "." + edge.Schema + "." + edge.Name; !got[name] {
				t.Errorf("%s.%s reads %s in its lineage but the catalog does not show it: %v",
					table.Schema, table.Name, name, details.Upstream)
			}
		}
		if len(details.Upstream) != tables+sources {
			t.Errorf("%s.%s upstream = %v, but its lineage reads %d tables and %d sources",
				table.Schema, table.Name, details.Upstream, tables, sources)
		}
		// Every column of the table is accounted for: it names where it
		// comes from, or why it has no input.
		for _, column := range table.Columns {
			if !column.Accounted() {
				t.Errorf("%s.%s.%s has no edges and no origin", table.Schema, table.Name, column.Name)
			}
		}
	}
}
