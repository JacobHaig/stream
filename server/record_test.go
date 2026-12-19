package server_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	stream "github.com/uhstray-io/stream"
	"github.com/uhstray-io/stream/internal/scenario/pageviews"
	"github.com/uhstray-io/stream/observe"
	"github.com/uhstray-io/stream/schedule"
	"github.com/uhstray-io/stream/server"
)

// recordRoot replaces the temporary project folder in the recorded JSON, so
// the fixtures do not change from one recording to the next.
const recordRoot = "/srv/shop"

// TestRecordFixtures runs the SQL medallion pipeline ("medallion", the .sql
// files of internal/scenario/pageviews/sql) through server.New over the four
// days of internal/scenario/pageviews, with a small Go pipeline ("reports") that reads the silver table page_views_slim:
//
//   - day 1: the first files;
//   - day 2: the page view files gain a "seq" field (a schema change);
//   - day 3: silver.sql is edited to leave out "/health". The service is
//     restarted with the edited file, as `stream serve` would be, and the
//     startup update recomputes page_views and the gold tables;
//   - before day 1 there is no data, so both pipelines wait for input;
//   - day 4: a normal day (bob is deleted), then a manual run of reports
//     and a full refresh of medallion (reports follows);
//   - day 5: a page view file that is not JSON, so the last update fails.
//
// It then writes every API response under internal/ui/fixtures/api/recorded/,
// mirroring the API paths (/api/pipelines -> recorded/pipelines.json). It
// only runs with STREAM_RECORD_FIXTURES=1:
//
//	STREAM_RECORD_FIXTURES=1 go test ./server -run TestRecordFixtures
func TestRecordFixtures(t *testing.T) {
	if os.Getenv("STREAM_RECORD_FIXTURES") == "" {
		t.Skip("set STREAM_RECORD_FIXTURES=1 to record the dashboard fixtures")
	}
	out, err := filepath.Abs(filepath.Join("internal", "ui", "fixtures", "api", "recorded"))
	if err != nil {
		t.Fatal(err)
	}
	sqlDir, err := filepath.Abs(filepath.Join("..", "internal", "scenario", "pageviews", "sql"))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.RemoveAll(out); err != nil {
		t.Fatal(err)
	}
	root := t.TempDir()
	// The .sql files name the landing folders with relative paths.
	t.Chdir(root)
	layout := pageviews.Layout{Root: root}
	// Table locations are normalised with forward slashes, so on Windows
	// the folder appears in two spellings; both become recordRoot.
	paths := []string{root, recordRoot, filepath.ToSlash(root), recordRoot}
	if real, err := filepath.EvalSymlinks(root); err == nil && real != root {
		paths = append(paths, real, recordRoot, filepath.ToSlash(real), recordRoot)
	}
	clean := strings.NewReplacer(paths...)

	var svc *recordService
	day := func(d pageviews.Day) {
		t.Helper()
		if d.Number == 3 {
			svc.stop()
			svc = startRecord(t, layout, os.DirFS(sqlDir), true)
		}
		for _, f := range d.Files {
			dropFile(t, filepath.Join(layout.Landing(), filepath.FromSlash(f.Name)), f.Content)
		}
	}
	latest := func(p string) observe.Update {
		if u := svc.updates(p); len(u) > 0 {
			return u[0]
		}
		return observe.Update{}
	}

	// Before day 1 there is no data: both pipelines wait for their input.
	svc = startRecord(t, layout, os.DirFS(sqlDir), false)
	waitFor(t, "the pipelines to wait for input", func() bool {
		return latest("medallion").State == observe.UpdateWaiting && latest("reports").State == observe.UpdateWaiting
	})
	svc.idle()

	day(pageviews.Days[0])
	svc.waitRows("medallion", "users", 3)
	svc.waitRows("medallion", "views_per_country", 3)
	svc.waitRows("reports", "views_per_page", 3)
	svc.idle()

	day(pageviews.Days[1])
	svc.waitRows("medallion", "page_views_raw", 7)
	svc.waitRows("medallion", "views_per_day", 2)
	svc.waitRows("reports", "views_per_page", 4)
	svc.idle()

	day(pageviews.Days[2])
	svc.waitRows("medallion", "page_views", 4)
	svc.idle()

	day(pageviews.Days[3])
	svc.waitRows("medallion", "page_views_raw", 9)
	svc.waitRows("medallion", "users", 2)
	svc.idle()
	if code, body := svc.c.do("POST", "/api/pipelines/reports/run", nil); code != http.StatusAccepted {
		t.Fatalf("run: %d %s", code, body)
	}
	waitFor(t, "the manual run", func() bool {
		u := latest("reports")
		return u.Cause == observe.CauseManual && u.State.Done()
	})
	svc.idle()

	// A full refresh of medallion, which reports follows.
	if code, body := svc.c.do("POST", "/api/pipelines/medallion/full-refresh", nil); code != http.StatusAccepted {
		t.Fatalf("full refresh: %d %s", code, body)
	}
	waitFor(t, "the full refreshes", func() bool {
		m, r := latest("medallion"), latest("reports")
		return m.FullRefresh && m.State.Done() && r.FullRefresh && r.State.Done()
	})
	svc.idle()

	// Day 5: a page view file that is not JSON makes the update fail.
	dropFile(t, filepath.Join(layout.Landing(), "page_views", "day5.jsonl"), "{\"user_id\":1,\"page\":\"/home\",\"day\":\"2026-12-05\"}\nnot json\n")
	waitFor(t, "the failed update", func() bool { return latest("medallion").State == observe.UpdateFailed })
	svc.idle()
	time.Sleep(500 * time.Millisecond) // metric samples

	save := func(path string) {
		t.Helper()
		code, body := svc.c.do("GET", path, nil)
		if code != http.StatusOK {
			t.Fatalf("GET %s = %d %s", path, code, body)
		}
		var pretty bytes.Buffer
		if err := json.Indent(&pretty, []byte(clean.Replace(string(body))), "", " "); err != nil {
			t.Fatal(err)
		}
		name := strings.TrimPrefix(strings.SplitN(path, "?", 2)[0], "/api/")
		file := filepath.Join(out, filepath.FromSlash(name)+".json")
		if err := os.MkdirAll(filepath.Dir(file), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(file, pretty.Bytes(), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	save("/api/info")
	save("/api/pipelines")
	save("/api/workloads")
	save("/api/metrics")
	save("/api/log?limit=2000")
	for _, p := range []string{"medallion", "reports"} {
		save("/api/pipelines/" + p)
		save("/api/pipelines/" + p + "/updates")
		save("/api/pipelines/" + p + "/settings")
		for _, u := range svc.updates(p) {
			save(fmt.Sprintf("/api/pipelines/%s/updates/%d", p, u.ID))
		}
	}
	for _, tb := range [][2]string{
		{"medallion", "page_views_raw"}, {"medallion", "page_views"}, {"medallion", "page_views_slim"},
		{"medallion", "users"}, {"medallion", "views_per_day"}, {"medallion", "views_per_country"},
		{"reports", "views_per_page"},
	} {
		save("/api/tables/" + tb[0] + "/" + tb[1])
		save("/api/tables/" + tb[0] + "/" + tb[1] + "/preview")
	}

	// The catalog: the tree, each catalog and schema, and every table.
	save("/api/catalog")
	save("/api/catalog/main")
	for _, schemaTable := range [][2]string{
		{"medallion", "page_views_raw"}, {"medallion", "page_views"}, {"medallion", "page_views_slim"},
		{"medallion", "users"}, {"medallion", "views_per_day"}, {"medallion", "views_per_country"},
		{"reports", "views_per_page"},
	} {
		save("/api/catalog/main/" + schemaTable[0])
		save("/api/catalog/main/" + schemaTable[0] + "/" + schemaTable[1])
		save("/api/catalog/main/" + schemaTable[0] + "/" + schemaTable[1] + "/preview")
	}

	// The SSE stream as the browser gets it on reconnect. It holds the
	// events since the restart of day 3.
	sctx, scancel := context.WithTimeout(t.Context(), 500*time.Millisecond)
	defer scancel()
	req, _ := http.NewRequestWithContext(sctx, "GET", svc.ts.URL+"/api/events", nil)
	req.Header.Set("Last-Event-ID", "1")
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(res.Body)
	res.Body.Close()
	// The instance part of the ids changes in every process: fix it.
	sseIDs := regexp.MustCompile(`(?m)^id: [0-9a-f]+-`)
	body = sseIDs.ReplaceAll(body, []byte("id: 5e1f0c2a-"))
	if err := os.WriteFile(filepath.Join(out, "events.sse"), []byte(clean.Replace(string(body))), 0o644); err != nil {
		t.Fatal(err)
	}
	svc.stop()
	t.Logf("recorded fixtures in %s", out)
}

// recordService is one run of the service of TestRecordFixtures.
type recordService struct {
	t      *testing.T
	ts     *httptest.Server
	c      *client
	cancel context.CancelFunc
	done   chan error
}

func startRecord(t *testing.T, layout pageviews.Layout, files fs.FS, skipHealthChecks bool) *recordService {
	t.Helper()
	medallion, err := pageviews.SQLPipeline(layout, files, skipHealthChecks)
	if err != nil {
		t.Fatal(err)
	}
	reports := stream.NewPipeline("reports", stream.Storage(layout.Lake()))
	slim := reports.ReadTableFeed("page_views_slim_feed", layout.Table("page_views_slim"))
	reports.MaterializedView("views_per_page", slim.GroupBy("page").Agg(stream.Count().As("views")))

	srv := server.New(
		server.Pipeline(medallion, schedule.Every(50*time.Millisecond), schedule.Origin("sql", layout.Root)),
		server.Pipeline(reports, schedule.Every(time.Hour), schedule.Origin("go", "reports.go")),
		server.Checkpoints(layout.Checkpoints()), server.Storage(layout.Lake()), server.Name("shop"),
		server.Dashboard(), server.Metrics(),
		server.NoSignals(), server.Logger(quiet()), server.Token(""), server.SampleEvery(100*time.Millisecond, 600),
	)
	s := &recordService{t: t, ts: httptest.NewServer(srv.Handler()), done: make(chan error, 1)}
	s.c = &client{t: t, base: s.ts.URL}
	var ctx context.Context
	ctx, s.cancel = context.WithCancel(t.Context())
	go func() { s.done <- srv.RunService(ctx) }()
	return s
}

func (s *recordService) stop() {
	s.t.Helper()
	s.cancel()
	if err := <-s.done; err != nil {
		s.t.Fatal(err)
	}
	s.ts.CloseClientConnections()
	s.ts.Close()
}

func (s *recordService) updates(p string) []observe.Update {
	var list observe.UpdateList
	s.c.get("/api/pipelines/"+p+"/updates", &list)
	return list.Updates
}

// waitRows waits until the table has n rows.
func (s *recordService) waitRows(pipeline, table string, n int) {
	s.t.Helper()
	waitFor(s.t, fmt.Sprintf("%s.%s to have %d rows", pipeline, table, n), func() bool {
		code, body := s.c.do("GET", "/api/tables/"+pipeline+"/"+table+"/preview", nil)
		if code != http.StatusOK {
			return false
		}
		var pv observe.Preview
		return json.Unmarshal(body, &pv) == nil && pv.Total == int64(n)
	})
}

// idle waits until no update runs or is queued, twice in a row.
func (s *recordService) idle() {
	s.t.Helper()
	quiet := func() bool {
		var w observe.Workloads
		s.c.get("/api/workloads", &w)
		return len(w.Running) == 0 && len(w.Queued) == 0
	}
	for range 2 {
		waitFor(s.t, "the service to be idle", quiet)
		time.Sleep(300 * time.Millisecond)
	}
	waitFor(s.t, "the service to be idle", quiet)
}

// dropFile writes a landing file in one step: it writes a hidden temporary
// file next to it and renames it.
func dropFile(t *testing.T, path, text string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	tmp := filepath.Join(t.TempDir(), filepath.Base(path))
	if err := os.WriteFile(tmp, []byte(text), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(tmp, path); err != nil {
		t.Fatal(err)
	}
}
