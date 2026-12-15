package e2e

import (
	"bufio"
	"context"
	"fmt"
	"maps"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/uhstray-io/stream/internal/scenario/pageviews"
	"github.com/uhstray-io/stream/observe"
	"github.com/uhstray-io/stream/storage/s3/s3test"
)

// These tests run the real `stream serve` binary on a project folder made
// from internal/scenario/pageviews/sql, drop input files into its landing
// folder, and check what the HTTP API reports (plan
// 2026-12-07-server-observability-dashboard.md, §5 D5 and §6).

// TestServeMedallionDays runs the four days of internal/scenario/pageviews
// through one long-lived `stream serve`, on a local folder and on a fake S3
// server:
//
//   - day 1: the first files; an update with a flow for every table;
//   - day 2: the JSON gains "seq": a schema change on bronze, schema_grew
//     on bronze and on the "SELECT *" silver table, slim unchanged;
//   - day 3: the edited silver.sql, with a restart: a recompute by
//     difference that writes only the two rows that differ;
//   - day 4: a normal day.
//
// After each day every table, read through the preview API, must equal the
// hand-written rows of medallion_expected_test.go.
func TestServeMedallionDays(t *testing.T) {
	for _, b := range []struct {
		name  string
		extra func(t *testing.T) string
	}{
		{"local", func(*testing.T) string { return "" }},
		{"s3", func(t *testing.T) string {
			srv := s3test.NewServer(t)
			srv.SetEnv(t) // the credentials and region, for the child process
			srv.CreateBucket("lake")
			return "storage: s3://lake/shop\ns3:\n  endpoint: " + srv.Endpoint + "\n  path_style: true\n"
		}},
	} {
		t.Run(b.name, func(t *testing.T) {
			streamBinary(t)
			p := newProject(t, b.extra(t))
			s := startServe(t, p, "")
			day1ID := serveDay1(t, s, p)
			day2ID := serveDay2(t, s, p, day1ID)
			s = serveDay3(t, s, p, day2ID)

			p.dropDay(t, pageviews.Days[3])
			s.waitTables(t, "the tables after day 4", medallionAfterDay[3])
			s.stopClean(t)
		})
	}
}

// serveDay1 drops the day 1 files and checks the update and the tables. It
// returns the id of the last update of the day.
func serveDay1(t *testing.T, s *serveProc, p project) int64 {
	t.Helper()
	// With no files yet the pipeline waits; that is not a failure.
	s.waitFor(t, 30*time.Second, "the startup update to wait for input", func() (bool, string) {
		var d observe.PipelineDetail
		if err := s.tryGet("/api/pipelines/"+pipeline, &d); err != nil {
			return false, err.Error()
		}
		return d.State == "waiting" && d.LastUpdate != nil && d.LastUpdate.State == "waiting", string(d.State)
	})
	before := s.lastUpdateID(t)

	p.dropDay(t, pageviews.Days[0])
	s.waitTables(t, "the tables after day 1", medallionAfterDay[0])
	s.waitFor(t, 30*time.Second, "day 1 to settle", func() (bool, string) { return s.settled(t) })

	// The day's updates: each has a flow for every table, with stages.
	// Every table was decided "new", and the has_user expectation of
	// page_views dropped the view without a user.
	decisions := map[string]string{}
	var passed, failed int64
	var ran []int64
	for _, sum := range s.updates(t) {
		if sum.ID <= before || sum.State != "completed" || sum.Rows == 0 {
			continue
		}
		ran = append(ran, sum.ID)
		u := s.update(t, sum.ID)
		if u.Cause != "new_data" {
			t.Errorf("day 1 update %d: cause %q, want new_data", u.ID, u.Cause)
		}
		var tables []string
		for _, f := range u.Flows {
			tables = append(tables, f.Table)
			if f.State != "completed" || len(f.Stages) == 0 || len(f.Operators) == 0 || f.Plan == "" {
				t.Errorf("day 1 update %d flow %s: state %s, %d stages, %d operators, plan %q",
					u.ID, f.Table, f.State, len(f.Stages), len(f.Operators), f.Plan)
			}
			if f.Decision != nil {
				decisions[f.Table] = f.Decision.Kind
			}
			if f.Table == "page_views" {
				for _, e := range f.Expectations {
					if e.Name == "has_user" {
						passed += e.Passed
						failed += e.Failed
					}
				}
			}
		}
		if want := slices.Sorted(slices.Values(pageviews.Tables)); !slices.Equal(slices.Sorted(slices.Values(tables)), want) {
			t.Errorf("day 1 update %d has flows for %v, want one for each of %v", u.ID, tables, want)
		}
	}
	if len(ran) == 0 {
		t.Fatal("day 1: no completed update wrote rows")
	}
	if !maps.Equal(decisions, medallionDecisions[0]) {
		t.Errorf("day 1 decisions:\n got: %v\nwant: %v", decisions, medallionDecisions[0])
	}
	if passed != 3 || failed != 1 {
		t.Errorf("day 1 page_views has_user: %d passed, %d failed; want 3 and 1", passed, failed)
	}

	// The graph has the six tables and the two file sources.
	d := s.pipelineDetail(t)
	var nodes []string
	for _, n := range d.Graph.Nodes {
		if n.Layer != "source" {
			nodes = append(nodes, n.Name)
		}
	}
	if want := slices.Sorted(slices.Values(pageviews.Tables)); !slices.Equal(slices.Sorted(slices.Values(nodes)), want) {
		t.Errorf("graph tables %v, want %v", nodes, want)
	}
	if len(d.Sources) != 2 {
		t.Errorf("%d sources, want 2: %+v", len(d.Sources), d.Sources)
	}
	return s.lastUpdateID(t)
}

// serveDay2 drops the day 2 files, whose page views have a new field seq,
// and checks how the API reports the schema change. It returns the id of
// the last update of the day.
func serveDay2(t *testing.T, s *serveProc, p project, after int64) int64 {
	t.Helper()
	p.dropDay(t, pageviews.Days[1])
	s.waitTables(t, "the tables after day 2", medallionAfterDay[1])
	s.waitFor(t, 30*time.Second, "day 2 to settle", func() (bool, string) { return s.settled(t) })

	// What the API says about each table on day 2: its schema changes and
	// its decisions, from the flows, the update events and the table page.
	changes := map[string][]string{}
	decisions := map[string][]string{}
	for _, sum := range s.updates(t) {
		if sum.ID <= after {
			continue
		}
		u := s.update(t, sum.ID)
		for _, f := range u.Flows {
			for _, sc := range f.SchemaChanges {
				changes[f.Table] = append(changes[f.Table], sc.Changes...)
			}
			if f.Decision != nil {
				decisions[f.Table] = append(decisions[f.Table], f.Decision.Kind+" ("+f.Decision.Reason+")")
			}
		}
		for _, e := range u.Events {
			if e.Type == "table_decision" {
				decisions[e.Table] = append(decisions[e.Table], e.Decision+" ("+e.Message+")")
			}
		}
	}
	for _, name := range []string{"page_views_raw", "page_views", "page_views_slim"} {
		for _, d := range s.tableInfo(t, name).Decisions {
			if d.UpdateID > after {
				decisions[name] = append(decisions[name], d.Kind+" ("+d.Reason+")")
			}
		}
	}
	t.Logf("day 2 schema changes: %v", changes)
	t.Logf("day 2 decisions: %v", decisions)

	addedSeq := func(cs []string) bool {
		return slices.ContainsFunc(cs, func(c string) bool { return strings.Contains(c, `add column "seq"`) })
	}
	grew := func(ds []string) bool {
		return slices.ContainsFunc(ds, func(d string) bool { return strings.HasPrefix(d, "schema_grew") })
	}
	for _, name := range []string{"page_views_raw", "page_views"} {
		if !addedSeq(changes[name]) {
			t.Errorf("day 2: %s has schema changes %q, want one that adds column \"seq\"", name, changes[name])
		}
		if !grew(decisions[name]) {
			t.Errorf("day 2: %s has decisions %q in the API (flows, update events, table page), want schema_grew", name, decisions[name])
		}
	}
	if len(changes["page_views_slim"]) > 0 || grew(decisions["page_views_slim"]) {
		t.Errorf("day 2: page_views_slim has schema changes %q and decisions %q, want neither (it names its columns)",
			changes["page_views_slim"], decisions["page_views_slim"])
	}
	cols := func(name string) []string {
		var out []string
		for _, c := range s.tableInfo(t, name).Schema {
			out = append(out, c.Name)
		}
		return out
	}
	if got := cols("page_views_raw"); !slices.Equal(got, []string{"user_id", "page", "day", "seq"}) {
		t.Errorf("day 2: page_views_raw columns %v, want user_id page day seq", got)
	}
	if got := cols("page_views_slim"); !slices.Equal(got, []string{"user_id", "page", "day"}) {
		t.Errorf("day 2: page_views_slim columns %v, want user_id page day", got)
	}
	return s.lastUpdateID(t)
}

// serveDay3 stops the service, swaps in the edited silver.sql and starts it
// again. The startup update recomputes page_views and the gold tables by
// difference. It returns the new process.
func serveDay3(t *testing.T, s *serveProc, p project, after int64) *serveProc {
	t.Helper()
	versions := map[string]int64{}
	for _, name := range pageviews.Tables {
		versions[name] = s.tableInfo(t, name).Stats.Versions
	}
	s.stopClean(t)
	p.editSilver(t)
	s = startServe(t, p, "")

	// The startup update after the restart: ids go on counting.
	var startup observe.Update
	s.waitFor(t, 60*time.Second, "the startup update after the restart", func() (bool, string) {
		var l updateList
		if err := s.tryGet("/api/pipelines/"+pipeline+"/updates?limit=500", &l); err != nil {
			return false, err.Error()
		}
		for _, u := range l.Updates {
			if u.ID > after && u.Cause == "startup" && finished(u.State) {
				startup = u
				return true, ""
			}
		}
		return false, fmt.Sprintf("%d updates", len(l.Updates))
	})
	if startup.State != "completed" {
		t.Fatalf("day 3 startup update %d: state %s (%s), want completed", startup.ID, startup.State, startup.Error)
	}
	s.waitTables(t, "the tables after day 3", medallionAfterDay[2])

	u := s.update(t, startup.ID)
	flows := map[string]observe.Flow{}
	for _, f := range u.Flows {
		flows[f.Table] = f
	}
	// want is each table's decision and reason, and what it wrote:
	// changes, added, removed, and (for a recompute) the size of the
	// recomputed contents. page_views loses its two "/health" views;
	// views_per_day goes from 3 to 2 views on both days (2 removed, 2
	// added); views_per_country loses the monitor's country.
	type flowWant struct {
		kind, reason                  string
		rows, added, removed, compute int64
	}
	want := map[string]flowWant{
		"page_views":        {"recompute", "definition changed", 2, 0, 2, 4},
		"views_per_day":     {"recompute", "an input changed (page_views)", 4, 2, 2, 2},
		"views_per_country": {"recompute", "an input changed (page_views)", 1, 0, 1, 2},
		"page_views_raw":    {"unchanged", "", 0, 0, 0, 0},
		"page_views_slim":   {"unchanged", "", 0, 0, 0, 0},
		"users":             {"unchanged", "", 0, 0, 0, 0},
	}
	for name, w := range want {
		f, ok := flows[name]
		switch {
		case !ok:
			t.Errorf("day 3 update %d: no flow for %s", u.ID, name)
			continue
		case f.Decision == nil:
			t.Errorf("day 3 %s: no decision, want %s", name, w.kind)
			continue
		}
		if f.Decision.Kind != w.kind || (w.reason != "" && f.Decision.Reason != w.reason) {
			t.Errorf("day 3 %s: decision %s (%s), want %s (%s)", name, f.Decision.Kind, f.Decision.Reason, w.kind, w.reason)
		}
		if f.Recomputed != (w.kind == "recompute") {
			t.Errorf("day 3 %s: recomputed %v", name, f.Recomputed)
		}
		if f.Rows != w.rows || f.RowsAdded != w.added || f.RowsRemoved != w.removed || f.RowsComputed != w.compute {
			t.Errorf("day 3 %s: wrote %d changes (+%d -%d) of %d recomputed rows; want %d (+%d -%d) of %d",
				name, f.Rows, f.RowsAdded, f.RowsRemoved, f.RowsComputed, w.rows, w.added, w.removed, w.compute)
		}
	}
	if got := slices.Sorted(slices.Values(u.Recomputed)); !slices.Equal(got, []string{"page_views", "views_per_country", "views_per_day"}) {
		t.Errorf("day 3 update recomputed %v, want page_views, views_per_country, views_per_day", got)
	}
	// Only the difference was written: no new version for the tables that
	// did not change.
	for _, name := range pageviews.Tables {
		v := s.tableInfo(t, name).Stats.Versions
		changed := want[name].rows > 0
		if !changed && v != versions[name] || changed && v != versions[name]+1 {
			t.Errorf("day 3 %s: %d versions, had %d (changed: %v)", name, v, versions[name], changed)
		}
	}
	return s
}

// TestServeStopMidUpdate sends SIGTERM while an update is running. The
// process must exit 0 within the shutdown grace. After a restart the
// tables must equal those of a clean `stream run --once` over the same
// files: no row lost, none written twice.
func TestServeStopMidUpdate(t *testing.T) {
	bin := streamBinary(t)
	p := newProject(t, "")

	// Enough page views that the first update takes a while. Every row
	// has its own seq, so a row written twice shows in bronze.
	const files, perFile = 200, 1000
	var withUser int
	for f := range files {
		var b strings.Builder
		for i := range perFile {
			n := f*perFile + i
			user := strconv.Itoa(n % 7)
			if n%17 == 0 {
				user = "null"
			} else {
				withUser++
			}
			fmt.Fprintf(&b, `{"user_id":%s,"page":"/p%d","day":"2026-12-%02d","seq":%d}`+"\n", user, n%13, 1+n%5, n)
		}
		p.drop(t, fmt.Sprintf("page_views/part-%04d.jsonl", f), b.String())
	}
	var users strings.Builder
	users.WriteString("id,name,country,op,seq\n")
	for id := range 7 {
		fmt.Fprintf(&users, "%d,u%d,c%d,upsert,1\n", id, id, id%3)
	}
	p.drop(t, "users/users.csv", users.String())

	// The startup update reads every file. Stop the process while it runs.
	s := startServe(t, p, "")
	var running observe.Update
	s.waitFor(t, 60*time.Second, "an update to be running", func() (bool, string) {
		var d observe.PipelineDetail
		if err := s.tryGet("/api/pipelines/"+pipeline, &d); err != nil {
			return false, err.Error()
		}
		if d.CurrentUpdate != nil && d.CurrentUpdate.State == "running" {
			running = *d.CurrentUpdate
			return true, ""
		}
		if d.LastUpdate != nil && d.LastUpdate.Rows > 0 {
			t.Fatalf("update %d finished (%d rows in %dms) before the test saw it run: make the input larger",
				d.LastUpdate.ID, d.LastUpdate.Rows, d.LastUpdate.DurationMS)
		}
		return false, string(d.State)
	})
	start := time.Now()
	s.stopClean(t)
	t.Logf("SIGTERM during update %d (progress %.2f, %d flows done): exited 0 after %v",
		running.ID, running.Progress, running.FlowsDone, time.Since(start).Round(time.Millisecond))

	// Restart: the service picks up where the checkpoint is and finishes.
	s = startServe(t, p, "")
	s.waitFor(t, 120*time.Second, "the restarted service to process every file", func() (bool, string) { return s.settled(t) })
	interrupted := s.update(t, running.ID)
	t.Logf("the interrupted update %d is %s after the restart (%d rows)", running.ID, interrupted.State, interrupted.Rows)
	if interrupted.State == "running" || interrupted.State == "queued" {
		t.Errorf("update %d is still %s after the restart", running.ID, interrupted.State)
	}
	s.stopClean(t)

	// A clean run over a copy of the same files.
	clean := filepath.Join(t.TempDir(), "clean")
	must(t, os.MkdirAll(clean, 0o755))
	for _, name := range []string{"bronze.sql", "users.sql", "silver.sql", "gold.sql", "stream.yaml"} {
		copyFile(t, filepath.Join(p.dir, name), filepath.Join(clean, name))
	}
	copyTree(t, filepath.Join(p.dir, "landing"), filepath.Join(clean, "landing"))
	if n := len(regularFiles(t, filepath.Join(clean, "landing"))); n != files+1 {
		t.Fatalf("the clean copy has %d input files, want %d", n, files+1)
	}
	run := exec.Command(bin, "run", clean, "--once")
	run.Dir = clean
	if out, err := run.CombinedOutput(); err != nil {
		t.Fatalf("stream run --once: %v\n%s", err, out)
	}

	for _, name := range pageviews.Tables {
		got := tableRows(t, filepath.Join(p.lake(), name))
		want := tableRows(t, filepath.Join(clean, "_lake", name))
		if !slices.Equal(got, want) {
			added, _ := newRows(want, got)
			missing, _ := newRows(got, want)
			t.Errorf("%s after SIGTERM and restart: %d rows, clean run %d; %d extra (%.3q...), %d missing (%.3q...)",
				name, len(got), len(want), len(added), added, len(missing), missing)
		}
	}
	// And by hand: every page view once in bronze, the ones with a user
	// once in page_views.
	bronze := tableRows(t, filepath.Join(p.lake(), "page_views_raw"))
	if len(bronze) != files*perFile || len(slices.Compact(slices.Clone(bronze))) != len(bronze) {
		t.Errorf("bronze has %d rows (%d distinct), want %d distinct", len(bronze), len(slices.Compact(slices.Clone(bronze))), files*perFile)
	}
	if n := len(tableRows(t, filepath.Join(p.lake(), "page_views"))); n != withUser {
		t.Errorf("page_views has %d rows, want %d", n, withUser)
	}
}

// TestServeMonitoring checks /metrics, /healthz, /readyz and the dashboard
// files after day 1.
func TestServeMonitoring(t *testing.T) {
	streamBinary(t)
	p := newProject(t, "")
	s := startServe(t, p, "")
	p.dropDay(t, pageviews.Days[0])
	s.waitTables(t, "the tables after day 1", medallionAfterDay[0])
	s.waitFor(t, 30*time.Second, "day 1 to settle", func() (bool, string) { return s.settled(t) })

	t.Run("health", func(t *testing.T) {
		for path, want := range map[string]string{"/healthz": "ok", "/readyz": "ready"} {
			code, body, _, err := s.request(http.MethodGet, path, "")
			must(t, err)
			if code != http.StatusOK || strings.TrimSpace(string(body)) != want {
				t.Errorf("GET %s: %d %q, want 200 %q", path, code, body, want)
			}
		}
	})

	t.Run("metrics", func(t *testing.T) {
		// The table gauges are sampled every few seconds: wait for the
		// sample after day 1.
		var body []byte
		var header http.Header
		s.waitFor(t, 30*time.Second, "stream_table_rows to count day 1", func() (bool, string) {
			code, b, h, err := s.request(http.MethodGet, "/metrics", "")
			if err != nil || code != http.StatusOK {
				return false, fmt.Sprintf("GET /metrics: %d %v", code, err)
			}
			body, header = b, h
			ok := strings.Contains(string(b), `stream_table_rows{pipeline="medallion",table="page_views_raw"} 4`+"\n")
			return ok, "no sample of 4 rows yet"
		})
		if ct := header.Get("Content-Type"); !strings.HasPrefix(ct, "text/plain") || !strings.Contains(ct, "version=0.0.4") {
			t.Errorf("Content-Type %q, want text/plain; version=0.0.4", ct)
		}
		types, samples := parseMetrics(t, string(body))
		// §4.2 of the plan, and the table of server/API.md.
		for _, name := range []string{
			"stream_updates_total", "stream_update_duration_seconds", "stream_epochs_total",
			"stream_epoch_retries_total", "stream_flow_rows_written_total", "stream_flow_rows_read_total",
			"stream_flow_bytes_written_total", "stream_epoch_stage_seconds", "stream_expectation_passed_total",
			"stream_expectation_failed_total", "stream_table_decisions_total", "stream_schema_changes_total",
			"stream_source_backlog", "stream_source_poll_seconds", "stream_state_bytes", "stream_pipeline_state",
			"stream_table_bytes", "stream_table_files", "stream_table_rows", "stream_table_versions",
			"stream_table_last_commit_timestamp_seconds", "process_cpu_seconds_total",
			"go_memstats_heap_alloc_bytes", "go_memory_total_bytes", "go_goroutines", "go_gc_cycles_total",
			"go_gc_pause_seconds_total",
		} {
			if types[name] == "" {
				t.Errorf("/metrics has no metric %s", name)
			}
		}
		for _, w := range []struct {
			name   string
			labels map[string]string
			value  float64
		}{
			{"stream_flow_rows_written_total", map[string]string{"pipeline": pipeline, "table": "page_views_raw", "sign": "added"}, 4},
			{"stream_flow_rows_written_total", map[string]string{"pipeline": pipeline, "table": "page_views", "sign": "added"}, 3},
			{"stream_expectation_failed_total", map[string]string{"pipeline": pipeline, "table": "page_views", "expectation": "has_user"}, 1},
			{"stream_expectation_passed_total", map[string]string{"pipeline": pipeline, "table": "page_views", "expectation": "has_user"}, 3},
			{"stream_table_decisions_total", map[string]string{"pipeline": pipeline, "table": "users", "decision": "new"}, 1},
			{"stream_pipeline_state", map[string]string{"pipeline": pipeline, "state": "idle"}, 1},
			{"stream_table_rows", map[string]string{"pipeline": pipeline, "table": "page_views_raw"}, 4},
			{"stream_source_backlog", map[string]string{"pipeline": pipeline}, 0},
		} {
			got, ok := metricValue(samples, w.name, w.labels)
			if !ok || got != w.value {
				t.Errorf("%s%v = %v (found %v), want %v", w.name, w.labels, got, ok, w.value)
			}
		}
	})

	t.Run("dashboard", func(t *testing.T) {
		code, body, header, err := s.request(http.MethodGet, "/", "")
		must(t, err)
		if code != http.StatusOK || !strings.HasPrefix(header.Get("Content-Type"), "text/html") {
			t.Fatalf("GET /: %d %s", code, header.Get("Content-Type"))
		}
		// A client route answers the same page.
		if code, route, _, err := s.request(http.MethodGet, "/pipelines/"+pipeline, ""); err != nil || code != http.StatusOK || string(route) != string(body) {
			t.Errorf("GET /pipelines/%s: %d (%v); want index.html", pipeline, code, err)
		}
		// Fetch every file the page loads, following script, stylesheet and
		// module import references, and look for absolute URLs.
		seen := map[string]bool{}
		queue := []string{"/"}
		for len(queue) > 0 {
			path := queue[0]
			queue = queue[1:]
			if seen[path] {
				continue
			}
			seen[path] = true
			code, body, _, err := s.request(http.MethodGet, path, "")
			if err != nil || code != http.StatusOK {
				t.Errorf("GET %s: %d %v", path, code, err)
				continue
			}
			text := string(body)
			for _, u := range absoluteURL.FindAllString(text, -1) {
				if !strings.HasPrefix(u, s.base) && !xmlNamespaces[strings.TrimRight(u, `"'`)] {
					t.Errorf("%s references an external URL: %s", path, u)
				}
			}
			for _, ref := range localRefs(path, text) {
				queue = append(queue, ref)
			}
		}
		files := slices.Sorted(maps.Keys(seen))
		if len(files) < 4 || !slices.Contains(files, "/js/app.js") || !slices.Contains(files, "/app.css") {
			t.Errorf("the dashboard loads %v; want index.html, app.css, js/app.js and its modules", files)
		}
		t.Logf("checked %d dashboard files for external URLs", len(files))
	})
	s.stopClean(t)
}

// absoluteURL finds http(s):// and protocol-relative ("//host") URLs.
var absoluteURL = regexp.MustCompile(`https?://[^\s"'<>()\x60]+|["'(]//[a-zA-Z0-9.-]+\.[a-z]{2,}[^\s"'<>)]*`)

// xmlNamespaces are names, not addresses: the browser loads nothing from
// them.
var xmlNamespaces = map[string]bool{
	"http://www.w3.org/2000/svg":   true,
	"http://www.w3.org/1999/xlink": true,
	"http://www.w3.org/1999/xhtml": true,
}

// localRef finds src= and href= attributes and JavaScript module imports.
var localRef = regexp.MustCompile(`(?:src|href)=["']([^"'#?]+)["']|(?:import|from)\s*\(?\s*["']([^"']+)["']`)

// localRefs returns the same-origin paths that a page or script at path
// references, resolved against path.
func localRefs(path, text string) []string {
	var out []string
	for _, m := range localRef.FindAllStringSubmatch(text, -1) {
		ref := m[1] + m[2]
		if ref == "" || strings.Contains(ref, ":") || strings.HasPrefix(ref, "//") || strings.Contains(ref, "${") {
			continue // data:, an absolute URL (checked above) or a template
		}
		if !strings.HasSuffix(ref, ".js") && !strings.HasSuffix(ref, ".css") {
			continue
		}
		if !strings.HasPrefix(ref, "/") {
			dir := path[:strings.LastIndex(path, "/")+1]
			ref = dir + ref
		}
		out = append(out, filepath.ToSlash(filepath.Clean(ref)))
	}
	return out
}

// sample is one line of the Prometheus text format.
type sample struct {
	name   string
	labels map[string]string
	value  float64
}

var (
	sampleLine = regexp.MustCompile(`^([a-zA-Z_:][a-zA-Z0-9_:]*)(\{.*\})? (\S+)( -?\d+)?$`)
	labelPair  = regexp.MustCompile(`([a-zA-Z_][a-zA-Z0-9_]*)="((?:[^"\\]|\\.)*)",?`)
)

// parseMetrics parses the Prometheus text format strictly enough to show
// that a scraper can read it: every line is a comment, a HELP or TYPE line,
// or a sample of a declared metric with a number as its value. It returns
// the type of each metric and the samples.
func parseMetrics(t *testing.T, text string) (map[string]string, []sample) {
	t.Helper()
	types := map[string]string{}
	var samples []sample
	sc := bufio.NewScanner(strings.NewReader(text))
	for n := 1; sc.Scan(); n++ {
		line := sc.Text()
		switch {
		case line == "":
			continue
		case strings.HasPrefix(line, "# TYPE "):
			f := strings.Fields(line)
			if len(f) != 4 {
				t.Errorf("/metrics line %d: bad TYPE line %q", n, line)
				continue
			}
			if types[f[2]] != "" {
				t.Errorf("/metrics line %d: second TYPE for %s", n, f[2])
			}
			types[f[2]] = f[3]
			continue
		case strings.HasPrefix(line, "#"):
			continue
		}
		m := sampleLine.FindStringSubmatch(line)
		if m == nil {
			t.Errorf("/metrics line %d: cannot parse %q", n, line)
			continue
		}
		s := sample{name: m[1], labels: map[string]string{}}
		if m[2] != "" {
			inner := m[2][1 : len(m[2])-1]
			if rest := labelPair.ReplaceAllString(inner, ""); rest != "" {
				t.Errorf("/metrics line %d: bad labels %q", n, m[2])
			}
			for _, lp := range labelPair.FindAllStringSubmatch(inner, -1) {
				s.labels[lp[1]] = lp[2]
			}
		}
		v, err := strconv.ParseFloat(m[3], 64)
		if err != nil {
			t.Errorf("/metrics line %d: value %q: %v", n, m[3], err)
		}
		s.value = v
		family := s.name
		if types[family] == "" {
			for _, suffix := range []string{"_bucket", "_sum", "_count"} {
				if base, ok := strings.CutSuffix(s.name, suffix); ok && types[base] == "histogram" {
					family = base
				}
			}
		}
		if types[family] == "" {
			t.Errorf("/metrics line %d: sample of %s before its TYPE line", n, s.name)
		}
		samples = append(samples, s)
	}
	return types, samples
}

// metricValue returns the value of the first sample of name whose labels
// include labels.
func metricValue(samples []sample, name string, labels map[string]string) (float64, bool) {
	for _, s := range samples {
		if s.name != name {
			continue
		}
		match := true
		for k, v := range labels {
			if s.labels[k] != v {
				match = false
			}
		}
		if match {
			return s.value, true
		}
	}
	return 0, false
}

// TestServeControl drives the control endpoints with a bearer token:
// pause, resume, run and full refresh, as server/API.md documents them.
func TestServeControl(t *testing.T) {
	streamBinary(t)
	const token = "e2e-test-token"
	p := newProject(t, "")
	s := startServe(t, p, token)
	s.waitFor(t, 30*time.Second, "the startup update", func() (bool, string) {
		var d observe.PipelineDetail
		if err := s.tryGet("/api/pipelines/"+pipeline, &d); err != nil {
			return false, err.Error()
		}
		return d.LastUpdate != nil && finished(d.LastUpdate.State), string(d.State)
	})

	t.Run("auth", func(t *testing.T) {
		for _, c := range []struct {
			method, path, token string
			want                int
		}{
			{"GET", "/api/pipelines", "", http.StatusUnauthorized},
			{"GET", "/api/pipelines", "wrong", http.StatusUnauthorized},
			{"GET", "/api/pipelines", token, http.StatusOK},
			{"GET", "/metrics", "", http.StatusUnauthorized},
			{"GET", "/healthz", "", http.StatusOK},
			{"GET", "/readyz", "", http.StatusOK},
			{"POST", "/api/pipelines/" + pipeline + "/run", "", http.StatusUnauthorized},
			{"POST", "/api/pipelines/nope/run", token, http.StatusNotFound},
		} {
			code, body, _, err := s.request(c.method, c.path, c.token)
			must(t, err)
			if code != c.want {
				t.Errorf("%s %s (token %q): %d %s, want %d", c.method, c.path, c.token, code, body, c.want)
			}
		}
		// EventSource cannot send headers: the SSE stream takes ?token=.
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, s.base+"/api/events?token="+token, nil)
		must(t, err)
		resp, err := http.DefaultClient.Do(req)
		must(t, err)
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK || !strings.HasPrefix(resp.Header.Get("Content-Type"), "text/event-stream") {
			t.Errorf("GET /api/events?token=: %d %s", resp.StatusCode, resp.Header.Get("Content-Type"))
		}
	})

	// accepted posts an action and checks the documented result.
	accepted := func(t *testing.T, action string) observe.ControlResult {
		t.Helper()
		code, res, body := s.control(t, action, token)
		if code/100 != 2 || !res.OK || res.Action != action || res.Pipeline != pipeline {
			t.Fatalf("POST %s: %d %s", action, code, body)
		}
		return res
	}
	// newUpdate waits for an update after id with the cause, finished.
	newUpdate := func(t *testing.T, after int64, cause string) observe.Update {
		t.Helper()
		var found observe.Update
		s.waitFor(t, 60*time.Second, "a "+cause+" update", func() (bool, string) {
			var l updateList
			if err := s.tryGet("/api/pipelines/"+pipeline+"/updates?limit=500", &l); err != nil {
				return false, err.Error()
			}
			for _, u := range l.Updates {
				if u.ID > after && u.Cause == cause && finished(u.State) {
					found = u
					return true, ""
				}
			}
			return false, fmt.Sprintf("%d updates", len(l.Updates))
		})
		if found.State != "completed" {
			t.Fatalf("%s update %d: %s (%s)", cause, found.ID, found.State, found.Error)
		}
		return found
	}
	paused := func() (bool, string) {
		var d observe.PipelineDetail
		if err := s.tryGet("/api/pipelines/"+pipeline, &d); err != nil {
			return false, err.Error()
		}
		return d.Paused, fmt.Sprintf("paused %v, state %s", d.Paused, d.State)
	}

	t.Run("pause and resume", func(t *testing.T) {
		accepted(t, "pause")
		s.waitFor(t, 10*time.Second, "the pipeline to be paused", paused)
		// Pausing a paused pipeline is fine.
		accepted(t, "pause")

		// New files are not processed while paused: give the 200ms
		// trigger ten chances.
		//
		// The baseline below is only worth reading once the run model
		// has caught up with whatever was in flight when the pause
		// landed. Pausing stops the scheduler at once, but the model is
		// built from the event log and trails it, so an update still
		// running at that moment could enter the history after the
		// baseline was taken and be mistaken for one that ran while
		// paused.
		//
		// The other two baselines in this test wait for settled. That
		// one cannot be used here: it also demands a completed last
		// update and an empty backlog, and no input has been dropped
		// yet, so this pipeline's startup update is still "waiting" for
		// columns no file has brought. What matters for a baseline is
		// just that nothing is running or about to, which is the rest of
		// what settled asks.
		s.waitFor(t, 30*time.Second, "the run model to catch up before the baseline", func() (bool, string) {
			var detail observe.PipelineDetail
			if err := s.tryGet("/api/pipelines/"+pipeline, &detail); err != nil {
				return false, err.Error()
			}
			switch {
			case detail.CurrentUpdate != nil:
				return false, fmt.Sprintf("update %d is %s", detail.CurrentUpdate.ID, detail.CurrentUpdate.State)
			case detail.Queued != nil:
				return false, "queued: " + detail.Queued.Reason
			case detail.LastUpdate == nil || !finished(detail.LastUpdate.State):
				return false, fmt.Sprintf("last update %+v", detail.LastUpdate)
			}
			return true, ""
		})
		before := s.lastUpdateID(t)
		p.dropDay(t, pageviews.Days[0])
		window := time.NewTimer(2 * time.Second)
		tick := time.NewTicker(50 * time.Millisecond)
		defer tick.Stop()
	watch:
		for {
			if id := s.lastUpdateID(t); id != before {
				t.Fatalf("update %d ran while the pipeline was paused", id)
			}
			select {
			case <-window.C:
				break watch
			case <-tick.C:
			}
		}

		accepted(t, "resume")
		s.waitFor(t, 10*time.Second, "the pipeline to be resumed", func() (bool, string) {
			ok, st := paused()
			return !ok, st
		})
		u := newUpdate(t, before, "new_data")
		if u.Rows == 0 {
			t.Errorf("update %d after resume wrote no rows", u.ID)
		}
		s.waitTables(t, "the tables after day 1", medallionAfterDay[0])
	})

	t.Run("run now", func(t *testing.T) {
		s.waitFor(t, 30*time.Second, "the pipeline to settle", func() (bool, string) { return s.settled(t) })
		before := s.lastUpdateID(t)
		accepted(t, "run")
		u := newUpdate(t, before, "manual")
		if u.Rows != 0 {
			t.Errorf("manual update %d with no new input wrote %d rows", u.ID, u.Rows)
		}
		// Cancel with nothing running or queued is a 409.
		s.waitFor(t, 30*time.Second, "the pipeline to settle", func() (bool, string) { return s.settled(t) })
		if code, _, body := s.control(t, "cancel", token); code != http.StatusConflict {
			t.Errorf("POST cancel with nothing running: %d %s, want 409", code, body)
		}
		// Run now works on a paused pipeline too.
		accepted(t, "pause")
		s.waitFor(t, 10*time.Second, "the pipeline to be paused", paused)
		accepted(t, "run")
		newUpdate(t, u.ID, "manual")
		accepted(t, "resume")
	})

	t.Run("full refresh", func(t *testing.T) {
		s.waitFor(t, 30*time.Second, "the pipeline to settle", func() (bool, string) { return s.settled(t) })
		before := s.lastUpdateID(t)
		lastCommit := s.tableInfo(t, "page_views_raw").Stats.LastCommit
		accepted(t, "full-refresh")
		u := s.update(t, newUpdate(t, before, "full_refresh").ID)
		// The engine says full_refresh (server/API.md's list of decision
		// kinds does not name it yet).
		for _, f := range u.Flows {
			if f.Decision == nil || f.Decision.Kind != "full_refresh" || f.Decision.Reason != "full refresh requested" {
				t.Errorf("full refresh flow %s: decision %+v, want full_refresh (full refresh requested)", f.Table, f.Decision)
			}
		}
		if !u.FullRefresh {
			t.Errorf("update %d: full_refresh is false", u.ID)
		}
		if u.Rows == 0 {
			t.Errorf("full refresh update %d wrote no rows", u.ID)
		}
		// The table was dropped and written again.
		if c := s.tableInfo(t, "page_views_raw").Stats.LastCommit; c == nil || lastCommit == nil || !c.After(*lastCommit) {
			t.Errorf("page_views_raw: last commit %v after the full refresh, %v before", c, lastCommit)
		}
		s.waitTables(t, "the tables after the full refresh", medallionAfterDay[0])
	})
	s.stopClean(t)
}
