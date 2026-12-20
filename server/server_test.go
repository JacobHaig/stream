package server_test

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	stream "github.com/uhstray-io/stream"
	"github.com/uhstray-io/stream/observe"
	"github.com/uhstray-io/stream/schedule"
	"github.com/uhstray-io/stream/server"
	"github.com/uhstray-io/stream/storage"
)

type lake struct {
	landing, storage, checkpoints string
	n                             int
}

func newLake(t *testing.T) *lake {
	dir := t.TempDir()
	l := &lake{landing: filepath.Join(dir, "landing"), storage: filepath.Join(dir, "lake"), checkpoints: filepath.Join(dir, "ckpt")}
	for _, d := range []string{l.landing, l.storage, l.checkpoints} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	return l
}

func (l *lake) drop(t *testing.T, rows int) {
	t.Helper()
	l.n++
	var b strings.Builder
	for i := range rows {
		fmt.Fprintf(&b, `{"user_id": %d, "page": "p%d"}`+"\n", i, i%2)
	}
	tmp := filepath.Join(l.landing, fmt.Sprintf(".tmp-%03d", l.n))
	if err := os.WriteFile(tmp, []byte(b.String()), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(tmp, filepath.Join(l.landing, fmt.Sprintf("part-%03d.json", l.n))); err != nil {
		t.Fatal(err)
	}
}

func (l *lake) pipelines() (*stream.Pipeline, *stream.Pipeline) {
	in := stream.NewPipeline("ingest", stream.Storage(l.storage))
	in.StreamingTable("views", in.ReadFiles("view_files", l.landing+"/", stream.JSON),
		stream.Expect("has_user", stream.Col("user_id").IsNotNull(), stream.Drop))
	an := stream.NewPipeline("analytics", stream.Storage(l.storage))
	feed := an.ReadTableFeed("views_feed", filepath.Join(l.storage, "views"))
	an.MaterializedView("per_page", feed.GroupBy("page").Agg(stream.Count().As("n")))
	return in, an
}

func quiet() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

type client struct {
	t     *testing.T
	base  string
	token string
}

func (c *client) do(method, path string, hdr map[string]string) (int, []byte) {
	c.t.Helper()
	req, err := http.NewRequest(method, c.base+path, nil)
	if err != nil {
		c.t.Fatal(err)
	}
	if c.token != "" {
		req.Header.Set("Authorization", "Bearer "+c.token)
	}
	for k, v := range hdr {
		if k == "Host" {
			req.Host = v
			continue
		}
		req.Header.Set(k, v)
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		c.t.Fatal(err)
	}
	defer res.Body.Close()
	body, _ := io.ReadAll(res.Body)
	return res.StatusCode, body
}

func (c *client) get(path string, v any) {
	c.t.Helper()
	code, body := c.do("GET", path, nil)
	if code != http.StatusOK {
		c.t.Fatalf("GET %s = %d %s", path, code, body)
	}
	if v != nil {
		if err := json.Unmarshal(body, v); err != nil {
			c.t.Fatalf("GET %s: %v\n%s", path, err, body)
		}
	}
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// sse collects the messages of /api/events.
type sse struct {
	msgs chan [2]string // event, data
}

func openSSE(t *testing.T, url string) *sse {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)
	req, _ := http.NewRequestWithContext(ctx, "GET", url, nil)
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	if res.StatusCode != 200 || !strings.HasPrefix(res.Header.Get("Content-Type"), "text/event-stream") {
		t.Fatalf("SSE: %d %s", res.StatusCode, res.Header.Get("Content-Type"))
	}
	s := &sse{msgs: make(chan [2]string, 10000)}
	go func() {
		defer res.Body.Close()
		sc := bufio.NewScanner(res.Body)
		sc.Buffer(nil, 1<<22)
		var ev string
		for sc.Scan() {
			line := sc.Text()
			switch {
			case strings.HasPrefix(line, "event: "):
				ev = strings.TrimPrefix(line, "event: ")
			case strings.HasPrefix(line, "data: "):
				s.msgs <- [2]string{ev, strings.TrimPrefix(line, "data: ")}
			}
		}
	}()
	return s
}

func (s *sse) waitFor(t *testing.T, what string, match func(event, data string) bool) {
	t.Helper()
	timeout := time.After(15 * time.Second)
	for {
		select {
		case m := <-s.msgs:
			if match(m[0], m[1]) {
				return
			}
		case <-timeout:
			t.Fatalf("SSE: timed out waiting for %s", what)
		}
	}
}

func TestEndToEnd(t *testing.T) {
	l := newLake(t)
	l.drop(t, 3)
	ingest, analytics := l.pipelines()
	srv := server.New(
		server.Pipeline(ingest, schedule.Every(30*time.Millisecond)),
		server.Pipeline(analytics, schedule.Every(time.Hour)),
		server.Checkpoints(l.checkpoints),
		server.Dashboard(), server.Metrics(), server.NoSignals(), server.Logger(quiet()),
		server.Token("s3cret"), server.SampleEvery(50*time.Millisecond, 100),
	)
	ts := httptest.NewServer(srv.Handler())
	t.Cleanup(ts.Close) // after the SSE stream's cleanup closes it
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- srv.RunService(ctx) }()
	defer func() {
		cancel()
		if err := <-done; err != nil {
			t.Errorf("RunService = %v", err)
		}
	}()
	c := &client{t: t, base: ts.URL, token: "s3cret"}
	events := openSSE(t, ts.URL+"/api/events?token=s3cret")

	// Auth: everything but the health checks needs the token.
	anon := &client{t: t, base: ts.URL}
	if code, _ := anon.do("GET", "/api/pipelines", nil); code != http.StatusUnauthorized {
		t.Errorf("no token: %d, want 401", code)
	}
	// The HTTP test server starts before the service goroutine runs.
	waitFor(t, "healthy", func() bool {
		code, _ := anon.do("GET", "/healthz", nil)
		return code == http.StatusOK
	})
	waitFor(t, "ready", func() bool { code, _ := anon.do("GET", "/readyz", nil); return code == http.StatusOK })

	// The first update shows over the API with its flow.
	var list observe.UpdateList
	waitFor(t, "first ingest update", func() bool {
		c.get("/api/pipelines/ingest/updates", &list)
		return len(list.Updates) > 0 && list.Updates[0].State == observe.UpdateCompleted
	})
	first := list.Updates[0]
	var u observe.Update
	c.get(fmt.Sprintf("/api/pipelines/ingest/updates/%d", first.ID), &u)
	if u.Rows != 3 || len(u.Flows) != 1 || u.Flows[0].Table != "views" || u.Flows[0].RowsAdded != 3 {
		t.Fatalf("update = %+v", u)
	}
	f := u.Flows[0]
	if len(f.Expectations) != 1 || f.Expectations[0].Passed != 3 || len(f.Operators) == 0 || f.Plan == "" || len(u.Spans) < 3 || len(u.Events) == 0 {
		t.Errorf("flow detail = %+v, spans %d, events %d", f, len(u.Spans), len(u.Events))
	}
	// Everything the engine measures per epoch reaches the API: what each
	// source read, what the table wrote in files and bytes, and what the
	// process was doing while it ran.
	if len(u.Sources) != 1 || u.Sources[0].Rows != 3 || u.Sources[0].Bytes <= 0 || u.Sources[0].RowsPerSec <= 0 {
		t.Errorf("update sources = %+v, want one source with 3 rows, some bytes and a rate", u.Sources)
	}
	if u.BytesRead != u.Sources[0].Bytes {
		t.Errorf("update bytes_read = %d, want the source's %d", u.BytesRead, u.Sources[0].Bytes)
	}
	if f.FilesAdded != 1 || f.BytesData <= 0 || f.BytesLog <= 0 || f.BytesData+f.BytesLog != f.Bytes || f.RowsTotal != 3 {
		t.Errorf("flow files/bytes = %d files, %d data, %d log, %d total, %d live rows",
			f.FilesAdded, f.BytesData, f.BytesLog, f.Bytes, f.RowsTotal)
	}
	if u.Process == nil || u.Process.HeapBytes <= 0 || u.Process.MappedBytes <= 0 || u.Process.Goroutines <= 0 {
		t.Errorf("update process = %+v, want a live heap, mapped memory and goroutines", u.Process)
	}
	// Spark's numInputRows and processedRowsPerSecond, over the API.
	if want := float64(u.Process.InputRows) / (float64(u.Process.EpochNS) / 1e9); u.Process.InputRows != 3 || u.Process.ProcessedRowsPerSec != want {
		t.Errorf("update process input = %d rows at %v rows/s, want 3 rows at %v", u.Process.InputRows, u.Process.ProcessedRowsPerSec, want)
	}
	events.waitFor(t, "a completed ingest update", func(ev, data string) bool {
		return ev == "update" && strings.Contains(data, `"pipeline":"ingest"`) && strings.Contains(data, `"state":"completed"`)
	})

	// A new file is picked up at the next check; analytics is woken.
	l.drop(t, 2)
	waitFor(t, "second ingest update", func() bool {
		c.get("/api/pipelines/ingest/updates", &list)
		return len(list.Updates) > 0 && list.Updates[0].Cause == observe.CauseNewData && list.Updates[0].State == observe.UpdateCompleted
	})
	if list.Updates[0].Rows != 2 {
		t.Errorf("second update rows = %d, want 2", list.Updates[0].Rows)
	}
	events.waitFor(t, "an epoch_committed event", func(ev, data string) bool {
		return ev == "event" && strings.Contains(data, `"type":"epoch_committed"`)
	})
	// analytics catches up (in its first update or in one woken by ingest).
	waitFor(t, "analytics to count every view", func() bool {
		var pv observe.Preview
		c.get("/api/tables/analytics/per_page/preview", &pv)
		var sum float64
		for _, r := range pv.Rows {
			for _, v := range r {
				if n, ok := v.(float64); ok {
					sum += n
				}
			}
		}
		return sum == 5
	})
	// The preview reads the table itself. The metrics and the updates
	// follow the event log, which the service reads a little later, so
	// wait until that shows the commit too.
	waitFor(t, "the analytics commit to reach the run model", func() bool {
		var counted observe.UpdateList
		c.get("/api/pipelines/analytics/updates", &counted)
		return slices.ContainsFunc(counted.Updates, func(update observe.Update) bool {
			return update.State == observe.UpdateCompleted && update.Rows > 0
		})
	})

	// Pipelines, links and the graph.
	var pl observe.PipelineList
	c.get("/api/pipelines", &pl)
	if len(pl.Pipelines) != 2 || len(pl.Links) != 1 || pl.Links[0].From != (observe.TableRef{Pipeline: "ingest", Table: "views"}) {
		t.Errorf("pipelines = %+v", pl)
	}
	var pd observe.PipelineDetail
	c.get("/api/pipelines/analytics", &pd)
	ids := map[string]string{}
	for _, n := range pd.Graph.Nodes {
		ids[n.ID] = n.Kind
	}
	if ids["ingest.views"] != observe.KindExternal || ids["per_page"] != observe.KindMaterializedView || len(pd.Graph.Edges) != 1 {
		t.Errorf("graph = %+v", pd.Graph)
	}
	// The summary counts tables by kind, so the pipelines graph can show
	// what each pipeline holds.
	for _, summary := range pl.Pipelines {
		if summary.Name == "analytics" && (len(summary.TableKinds) != 1 || summary.TableKinds[observe.KindMaterializedView] != 1) {
			t.Errorf("analytics table kinds = %v, want one materialized view", summary.TableKinds)
		}
	}
	if pd.TableKinds[observe.KindMaterializedView] != 1 {
		t.Errorf("detail table kinds = %v, want one materialized view", pd.TableKinds)
	}
	if len(pd.Sources) != 1 || pd.Sources[0].Kind != "table" {
		t.Errorf("sources = %+v", pd.Sources)
	}

	// Tables.
	var tb observe.Table
	c.get("/api/tables/ingest/views", &tb)
	if tb.Stats.Rows == nil || *tb.Stats.Rows != 5 || len(tb.Versions) < 2 || len(tb.SchemaHistory) == 0 || len(tb.History) < 2 || tb.Versions[0].UpdateID == 0 {
		t.Errorf("table = %+v", tb)
	}
	var pv observe.Preview
	c.get("/api/tables/ingest/views/preview?limit=4", &pv)
	if pv.Total != 5 || len(pv.Rows) != 4 || !pv.Truncated || len(pv.Columns) < 2 {
		t.Errorf("preview = %+v", pv)
	}
	if code, _ := c.do("GET", "/api/tables/ingest/nope", nil); code != http.StatusNotFound {
		t.Errorf("unknown table: %d", code)
	}

	// Workloads, metrics series, the event log.
	var wl observe.Workloads
	c.get("/api/workloads", &wl)
	if len(wl.Recent) == 0 || len(wl.Scheduled) == 0 {
		t.Errorf("workloads = %+v", wl)
	}
	// A window of finished updates: one at a time, then the ones before it.
	var newest, older, window observe.Workloads
	c.get("/api/workloads?limit=1", &newest)
	if len(newest.Recent) != 1 || newest.RecentMore != (len(wl.Recent) > 1) {
		t.Errorf("limit=1: %d updates, more %v", len(newest.Recent), newest.RecentMore)
	}
	if len(newest.Recent) == 1 && len(wl.Recent) > 1 {
		c.get("/api/workloads?before="+url.QueryEscape(newest.Recent[0].Ended.Format(time.RFC3339Nano)), &older)
		if len(older.Recent) == 0 {
			t.Error("before: no older updates")
		}
		for _, update := range older.Recent {
			if !update.Ended.Before(*newest.Recent[0].Ended) {
				t.Errorf("before: update %d ended at %s, not before %s", update.ID, update.Ended, newest.Recent[0].Ended)
			}
		}
	}
	c.get(fmt.Sprintf("/api/workloads?since=%d", time.Now().Add(time.Hour).UnixMilli()), &window)
	if len(window.Recent) != 0 || window.RecentMore {
		t.Errorf("since the future: %+v", window.Recent)
	}
	for _, bad := range []string{"since=yesterday", "before=soon", "limit=0", "limit=1001"} {
		if code, _ := c.do("GET", "/api/workloads?"+bad, nil); code != http.StatusBadRequest {
			t.Errorf("workloads?%s: %d, want 400", bad, code)
		}
	}
	var ms observe.MetricSeries
	waitFor(t, "metric samples", func() bool {
		c.get("/api/metrics", &ms)
		return len(ms.Runtime) > 1 && len(ms.Tables) > 0
	})
	var lg observe.Log
	c.get("/api/log?pipeline=ingest&type=epoch_committed", &lg)
	if len(lg.Events) < 2 {
		t.Errorf("log = %+v", lg)
	}

	// Prometheus.
	_, body := c.do("GET", "/metrics", nil)
	for _, name := range []string{"stream_update_duration_seconds_bucket", "stream_flow_rows_written_total{pipeline=\"ingest\",table=\"views\",sign=\"added\"} 5",
		"stream_expectation_failed_total", "stream_source_backlog", "stream_state_bytes", "stream_pipeline_state",
		"stream_table_rows", "process_cpu_seconds_total", "go_goroutines",
		"stream_source_rows_read_total{pipeline=\"ingest\",source=\"view_files\"} 5",
		"stream_source_bytes_read_total", "stream_source_read_seconds_bucket",
		"stream_state_rows", "stream_state_rows_updated_total",
		"stream_table_files_added_total{pipeline=\"ingest\",table=\"views\"} 2",
		"stream_expectation_dropped_total", "stream_epoch_alloc_bytes_total",
		"stream_epoch_cpu_seconds_total", "stream_epoch_heap_bytes",
		"stream_epoch_input_rows_per_second{pipeline=\"ingest\"}", "stream_epoch_processed_rows_per_second{pipeline=\"ingest\"}",
		"stream_epoch_stage_seconds_count{pipeline=\"ingest\",stage=\"offset_log\"}", "stream_state_commit_seconds_bucket"} {
		if !strings.Contains(string(body), name) {
			t.Errorf("/metrics lacks %s", name)
		}
	}

	// Control.
	post := func(path string, hdr map[string]string) (int, observe.ControlResult) {
		code, body := c.do("POST", path, hdr)
		var res observe.ControlResult
		json.Unmarshal(body, &res)
		return code, res
	}
	if code, _ := post("/api/pipelines/analytics/run", map[string]string{"Origin": "http://evil.example"}); code != http.StatusForbidden {
		t.Errorf("cross-origin control: %d, want 403", code)
	}
	if code, res := post("/api/pipelines/analytics/run", nil); code != http.StatusAccepted || !res.OK {
		t.Errorf("run: %d %+v", code, res)
	}
	waitFor(t, "a manual analytics update", func() bool {
		c.get("/api/pipelines/analytics/updates", &list)
		return len(list.Updates) > 0 && list.Updates[0].Cause == observe.CauseManual && list.Updates[0].State.Done()
	})
	if code, _ := post("/api/pipelines/analytics/pause", nil); code != http.StatusAccepted {
		t.Errorf("pause: %d", code)
	}
	if code, _ := post("/api/pipelines/analytics/resume", nil); code != http.StatusAccepted {
		t.Errorf("resume: %d", code)
	}
	if code, _ := post("/api/pipelines/analytics/explode", nil); code != http.StatusNotFound {
		t.Errorf("unknown action: %d", code)
	}

	// Dashboard, with client routes.
	for _, path := range []string{"/", "/pipelines/ingest"} {
		code, body := c.do("GET", path, nil)
		if code != http.StatusOK || !strings.Contains(strings.ToLower(string(body)), "<!doctype html") {
			t.Errorf("GET %s = %d", path, code)
		}
	}
	// DNS rebinding: a foreign Host is refused.
	if code, _ := c.do("GET", "/api/info", map[string]string{"Host": "evil.example"}); code != http.StatusForbidden {
		t.Errorf("foreign host: %d, want 403", code)
	}
}

func TestReadOnlyOffLoopback(t *testing.T) {
	l := newLake(t)
	ingest, _ := l.pipelines()
	srv := server.New(server.Pipelines(ingest), server.Checkpoints(l.checkpoints), server.Address("0.0.0.0:0"),
		server.NoSignals(), server.Logger(quiet()), server.Token(""))
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()
	c := &client{t: t, base: ts.URL}
	var info observe.ServerInfo
	c.get("/api/info", &info)
	if !info.ReadOnly || info.Auth {
		t.Errorf("info = %+v", info)
	}
	if code, _ := c.do("POST", "/api/pipelines/ingest/run", nil); code != http.StatusForbidden {
		t.Errorf("control on a read-only server: %d, want 403", code)
	}

	// AllowUnauthenticated opens the control actions.
	open := server.New(server.Pipelines(ingest), server.Checkpoints(l.checkpoints), server.Address("0.0.0.0:0"),
		server.NoSignals(), server.Logger(quiet()), server.Token(""), server.AllowUnauthenticated())
	ts2 := httptest.NewServer(open.Handler())
	defer ts2.Close()
	c2 := &client{t: t, base: ts2.URL}
	c2.get("/api/info", &info)
	if info.ReadOnly {
		t.Error("read-only with AllowUnauthenticated")
	}
	if code, _ := c2.do("POST", "/api/pipelines/ingest/pause", nil); code != http.StatusAccepted {
		t.Errorf("pause with AllowUnauthenticated: %d", code)
	}
}

func TestRunListensAndStops(t *testing.T) {
	l := newLake(t)
	l.drop(t, 1)
	ingest, _ := l.pipelines()
	srv := server.New(server.Pipeline(ingest, schedule.Continuous()), server.Checkpoints(l.checkpoints),
		server.Address("127.0.0.1:0"), server.NoSignals(), server.Logger(quiet()), server.Metrics(), server.Token(""))
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- srv.Run(ctx) }()
	waitFor(t, "listen", func() bool { return srv.Addr() != "" })
	c := &client{t: t, base: "http://" + srv.Addr()}
	waitFor(t, "an update", func() bool {
		var list observe.UpdateList
		c.get("/api/pipelines/ingest/updates", &list)
		return len(list.Updates) > 0 && list.Updates[0].State == observe.UpdateCompleted
	})
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Run = %v", err)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("Run did not stop")
	}
}

// The Opener option reaches every storage access: the engine's checkpoints,
// the tables, the update history and the table pages.
func TestOpenerReachesStorage(t *testing.T) {
	l := newLake(t)
	l.drop(t, 2)
	ingest, _ := l.pipelines()
	var mu sync.Mutex
	opened := map[string]bool{}
	open := func(ctx context.Context, url string) (storage.Bucket, error) {
		mu.Lock()
		opened[url] = true
		mu.Unlock()
		return storage.Open(storage.WithOpener(ctx, nil), url)
	}
	srv := server.New(server.Pipeline(ingest, schedule.Every(time.Hour)), server.Checkpoints(l.checkpoints),
		server.Opener(open), server.NoSignals(), server.Logger(quiet()), server.Token(""))
	ts := httptest.NewServer(srv.Handler())
	t.Cleanup(ts.Close)
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- srv.RunService(ctx) }()
	defer func() { cancel(); <-done }()
	c := &client{t: t, base: ts.URL}
	waitFor(t, "an update", func() bool {
		var list observe.UpdateList
		c.get("/api/pipelines/ingest/updates", &list)
		return len(list.Updates) > 0 && list.Updates[0].State == observe.UpdateCompleted
	})
	var pv observe.Preview
	c.get("/api/tables/ingest/views/preview", &pv)
	mu.Lock()
	defer mu.Unlock()
	var ckpt, lake bool
	for u := range opened {
		ckpt = ckpt || strings.Contains(u, filepath.Base(l.checkpoints))
		lake = lake || strings.Contains(u, filepath.Base(l.storage))
	}
	if !ckpt || !lake {
		t.Errorf("opened %v: want the checkpoints and the lake", opened)
	}
}
