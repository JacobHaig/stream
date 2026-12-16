package server_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	stream "github.com/uhstray-io/stream"
	"github.com/uhstray-io/stream/config"
	"github.com/uhstray-io/stream/lineage"
	"github.com/uhstray-io/stream/schedule"
	"github.com/uhstray-io/stream/server"
)

// startService runs srv until the test ends and returns a client of it.
func startService(t *testing.T, srv *server.Server) *client {
	t.Helper()
	testServer := httptest.NewServer(srv.Handler())
	t.Cleanup(testServer.Close)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- srv.RunService(ctx) }()
	t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil {
			t.Errorf("RunService = %v", err)
		}
	})
	return &client{t: t, base: testServer.URL}
}

// The lineage routes answer for a running service: the graph, one table,
// a column traced to its source across pipelines, what depends on a column,
// and what one version was made from with the contract it was written under.
func TestLineageAPI(t *testing.T) {
	testLake := newLake(t)
	testLake.drop(t, 4)
	ingest := stream.NewPipeline("ingest", stream.Storage(testLake.storage), stream.CaptureLineage(true))
	ingest.StreamingTable("views", ingest.ReadFiles("view_files", testLake.landing+"/", stream.JSON),
		stream.Contract(stream.Column("user_id", stream.Int), stream.Column("page", stream.String)))
	_, analytics := testLake.pipelines()
	apiClient := startService(t, server.New(
		server.Pipeline(ingest, schedule.Every(30*time.Millisecond)),
		server.Pipeline(analytics, schedule.Every(50*time.Millisecond)),
		server.Checkpoints(testLake.checkpoints), server.Storage(testLake.storage),
		server.NoSignals(), server.Logger(quiet())))

	var graph server.LineageGraph
	waitFor(t, "both tables in the graph", func() bool {
		graph = server.LineageGraph{}
		apiClient.get("/api/lineage", &graph)
		return len(graph.Tables) == 2 && len(graph.Incomplete) == 0
	})
	views := lineage.TableRef("ingest", "views")
	if graph.Links["views_feed"] != views {
		t.Errorf("links = %v, want views_feed to read %s", graph.Links, views)
	}

	var table lineage.Table
	apiClient.get("/api/lineage/analytics/per_page", &table)
	if table.Ref() != lineage.TableRef("analytics", "per_page") || table.Column("n") == nil {
		t.Errorf("per_page = %+v", table)
	}

	var trace server.LineageTrace
	apiClient.get("/api/lineage/analytics/per_page/trace?column=page", &trace)
	if !slices.ContainsFunc(trace.Steps, func(step lineage.Step) bool {
		return step.Terminal && step.Ref == lineage.SourceRef("view_files") && step.Column == "page"
	}) {
		t.Errorf("per_page.page does not reach the files: %+v", trace.Steps)
	}

	// The same answer from the table and from the source it reads.
	perPage := lineage.ColumnRef{Ref: lineage.TableRef("analytics", "per_page"), Column: "page"}
	var impact server.LineageImpact
	apiClient.get("/api/lineage/ingest/views/impact?column=page", &impact)
	if impact.Ref != views || !slices.Contains(impact.Columns, perPage) {
		t.Errorf("impact of views.page = %+v, want %s in it", impact, perPage)
	}
	impact = server.LineageImpact{}
	apiClient.get("/api/lineage/ingest/view_files/impact?column=page", &impact)
	if !slices.Contains(impact.Columns, perPage) || !slices.Contains(impact.Columns, lineage.ColumnRef{Ref: views, Column: "page"}) {
		t.Errorf("impact of the source column = %+v, want views and per_page", impact)
	}

	var version lineage.Version
	waitFor(t, "version 1 of views", func() bool {
		code, _ := apiClient.do("GET", "/api/lineage/ingest/views/versions/1", nil)
		return code == http.StatusOK
	})
	apiClient.get("/api/lineage/ingest/views/versions/1", &version)
	files := version.Files()
	if len(files) != 1 || len(files[0].Files) != 1 || filepath.Base(files[0].Files[0].Key) != "part-001.json" {
		t.Errorf("version 1 read %+v, want part-001.json", files)
	}
	if version.Contract == nil || version.Contract.Version != "1.0" {
		t.Errorf("version 1 is under contract %+v, want 1.0", version.Contract)
	}

	for path, want := range map[string]int{
		"/api/lineage/nope/views":                            http.StatusNotFound,
		"/api/lineage/ingest/nope":                           http.StatusNotFound,
		"/api/lineage/ingest/views/trace":                    http.StatusBadRequest,
		"/api/lineage/ingest/views/trace?column=nope":        http.StatusNotFound,
		"/api/lineage/ingest/views/impact":                   http.StatusBadRequest,
		"/api/lineage/ingest/views/impact?column=nope":       http.StatusNotFound,
		"/api/lineage/ingest/nope/impact?column=page":        http.StatusNotFound,
		"/api/lineage/ingest/views/versions/zero":            http.StatusBadRequest,
		"/api/lineage/ingest/views/versions/999":             http.StatusNotFound,
		"/api/lineage/ingest/view_files/impact?column=never": http.StatusOK,
	} {
		if code, body := apiClient.do("GET", path, nil); code != want {
			t.Errorf("GET %s = %d %s, want %d", path, code, body, want)
		}
	}
	if code, _ := apiClient.do("POST", "/api/lineage/ingest/views", nil); code < 400 {
		t.Errorf("POST to a read-only route = %d, want an error", code)
	}
}

// A table whose input is not there has no lineage yet. The service says so
// instead of giving a graph that looks whole.
func TestLineageAPISaysWhatIsMissing(t *testing.T) {
	testLake := newLake(t) // no files: nothing compiles
	_, analytics := testLake.pipelines()
	srv := server.New(server.Pipeline(analytics, schedule.Manual()),
		server.Checkpoints(testLake.checkpoints), server.Storage(testLake.storage),
		server.NoSignals(), server.Logger(quiet()))
	testServer := httptest.NewServer(srv.Handler())
	t.Cleanup(testServer.Close)
	apiClient := &client{t: t, base: testServer.URL}
	var graph server.LineageGraph
	apiClient.get("/api/lineage", &graph)
	if !slices.Equal(graph.Incomplete, []string{"analytics.per_page"}) {
		t.Errorf("incomplete = %v, want analytics.per_page", graph.Incomplete)
	}
	if code, body := apiClient.do("GET", "/api/lineage/analytics/per_page", nil); code != http.StatusConflict {
		t.Errorf("a table with no lineage = %d %s, want 409", code, body)
	}
}

// The routes are behind the token like every other API route.
func TestLineageAPINeedsTheToken(t *testing.T) {
	testLake := newLake(t)
	ingest, _ := testLake.pipelines()
	srv := server.New(server.Pipeline(ingest, schedule.Manual()), server.Token("s3cret"),
		server.Checkpoints(testLake.checkpoints), server.Storage(testLake.storage),
		server.NoSignals(), server.Logger(quiet()))
	testServer := httptest.NewServer(srv.Handler())
	t.Cleanup(testServer.Close)
	apiClient := &client{t: t, base: testServer.URL}
	if code, _ := apiClient.do("GET", "/api/lineage", nil); code != http.StatusUnauthorized {
		t.Errorf("GET /api/lineage without the token = %d, want 401", code)
	}
}

// lineage.capture in stream.yaml reaches the engine of a service, and a
// pipeline that turns it off records nothing.
func TestLineageCaptureFromConfig(t *testing.T) {
	dir := project(t, `log: { level: error }
defaults:
  trigger: { every: 50ms }
  lineage: { capture: true }
pipelines:
  - name: ingest
    sql: pipelines/ingest
  - name: copy
    sql: pipelines/copy
    lineage: { capture: false }
`)
	if err := os.MkdirAll(filepath.Join(dir, "pipelines", "copy"), 0o755); err != nil {
		t.Fatal(err)
	}
	for name, text := range map[string]string{
		"pipelines/copy/copy.sql": "CREATE OR REFRESH STREAMING TABLE copied AS SELECT * FROM STREAM read_files('landing/', format => 'json');",
		"landing/1.json":          `{"user_id": 1, "page": "a"}` + "\n",
	} {
		if err := os.WriteFile(filepath.Join(dir, filepath.FromSlash(name)), []byte(text), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	t.Chdir(dir)
	cfg, err := config.Load(filepath.Join(dir, "stream.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	srv, err := server.FromConfig(cfg, server.NoSignals())
	if err != nil {
		t.Fatal(err)
	}
	apiClient := startService(t, srv)
	for path, want := range map[string]bool{"ingest/views": true, "copy/copied": false} {
		var version lineage.Version
		waitFor(t, "version 1 of "+path, func() bool {
			code, _ := apiClient.do("GET", "/api/lineage/"+path+"/versions/1", nil)
			return code == http.StatusOK
		})
		apiClient.get("/api/lineage/"+path+"/versions/1", &version)
		if got := len(version.Epochs) > 0; got != want {
			t.Errorf("%s recorded its files: %v, want %v", path, got, want)
		}
	}
}
