package e2e

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"runtime/debug"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/uhstray-io/stream/internal/scenario/pageviews"
	"github.com/uhstray-io/stream/observe"
)

// This file holds the helpers of the `stream serve` tests in serve_test.go:
// building the real binary, making a project folder, running the binary as
// a child process and talking to its HTTP API.

// pipeline is the name of the medallion pipeline in the test projects.
const pipeline = "medallion"

// The binary is built once per test process, into a folder that TestMain
// removes.
var (
	binOnce sync.Once
	binDir  string
	binPath string
	binErr  error
)

func TestMain(m *testing.M) {
	code := m.Run()
	if binDir != "" {
		os.RemoveAll(binDir)
	}
	os.Exit(code)
}

// raceEnabled reports whether this test binary was built with -race. The
// stream binary is then built with -race too, so a data race in the server
// shows as exit status 66 and a "DATA RACE" report in its output.
func raceEnabled() bool {
	info, ok := debug.ReadBuildInfo()
	if !ok {
		return false
	}
	for _, s := range info.Settings {
		if s.Key == "-race" && s.Value == "true" {
			return true
		}
	}
	return false
}

// streamBinary builds ./cmd/stream (once) and returns the path of the
// binary. It skips the test in -short mode: the build and the subprocess
// runs take seconds.
func streamBinary(t *testing.T) string {
	t.Helper()
	if testing.Short() {
		t.Skip("builds and runs the stream binary; skipped with -short")
	}
	binOnce.Do(func() {
		binDir, binErr = os.MkdirTemp("", "stream-e2e-bin-")
		if binErr != nil {
			return
		}
		binPath = filepath.Join(binDir, "stream")
		if runtime.GOOS == "windows" {
			binPath += ".exe"
		}
		args := []string{"build", "-o", binPath}
		if raceEnabled() {
			args = append(args, "-race")
		}
		args = append(args, "./cmd/stream")
		cmd := exec.Command("go", args...)
		cmd.Dir = ".." // the module root
		if out, err := cmd.CombinedOutput(); err != nil {
			binErr = fmt.Errorf("go %s: %v\n%s", strings.Join(args, " "), err, out)
		}
	})
	if binErr != nil {
		t.Fatal(binErr)
	}
	return binPath
}

// ---- the project folder ----

// project is a project folder for the SQL version of the medallion
// scenario: the .sql files of internal/scenario/pageviews/sql, a stream.yaml
// and landing/ for the input files. Tables go to _lake/ (or to the storage
// the yaml names).
type project struct {
	dir string
}

// newProject makes a project folder with the four .sql files of
// internal/scenario/pageviews/sql and a stream.yaml with one pipeline,
// "medallion", that checks its sources every 200ms. extra is added to the
// top of the yaml (storage, s3, ...).
func newProject(t *testing.T, extra string) project {
	t.Helper()
	dir := t.TempDir()
	// macOS temp folders are behind a symlink; use the real path so that
	// paths printed by the binary match.
	if real, err := filepath.EvalSymlinks(dir); err == nil {
		dir = real
	}
	src := filepath.Join("..", "internal", "scenario", "pageviews", "sql")
	for _, name := range []string{"bronze.sql", "users.sql", "silver.sql", "gold.sql"} {
		copyFile(t, filepath.Join(src, name), filepath.Join(dir, name))
	}
	for _, sub := range []string{"landing/page_views", "landing/users", "_incoming"} {
		must(t, os.MkdirAll(filepath.Join(dir, filepath.FromSlash(sub)), 0o755))
	}
	yaml := "name: shop\n" + extra + `
pipelines:
  - name: medallion
    sql: .
    trigger: { every: 200ms }
`
	must(t, os.WriteFile(filepath.Join(dir, "stream.yaml"), []byte(yaml), 0o644))
	return project{dir: dir}
}

// drop puts an input file into landing/ at once: it is written in a
// folder the pipeline does not read, then renamed, so a poll never sees
// half a file.
func (p project) drop(t *testing.T, name, content string) {
	t.Helper()
	tmp := filepath.Join(p.dir, "_incoming", strings.ReplaceAll(name, "/", "_"))
	must(t, os.WriteFile(tmp, []byte(content), 0o644))
	must(t, os.Rename(tmp, filepath.Join(p.dir, "landing", filepath.FromSlash(name))))
}

// dropDay drops the input files of one day of internal/scenario/pageviews.
func (p project) dropDay(t *testing.T, day pageviews.Day) {
	t.Helper()
	// The users first: a page view is then never processed before its
	// user exists (the tables end up the same either way).
	files := slices.Clone(day.Files)
	slices.SortStableFunc(files, func(a, b pageviews.File) int {
		return strings.Compare(b.Name, a.Name) // users/ before page_views/
	})
	for _, f := range files {
		p.drop(t, f.Name, f.Content)
	}
}

// editSilver replaces silver.sql with the day 3 edit,
// internal/scenario/pageviews/sql/_edits/silver.sql.
func (p project) editSilver(t *testing.T) {
	t.Helper()
	copyFile(t, filepath.Join("..", "internal", "scenario", "pageviews", "sql", "_edits", "silver.sql"), filepath.Join(p.dir, "silver.sql"))
}

// lake is where a local project keeps its tables.
func (p project) lake() string { return filepath.Join(p.dir, "_lake") }

func copyFile(t *testing.T, from, to string) {
	t.Helper()
	data, err := os.ReadFile(from)
	must(t, err)
	must(t, os.WriteFile(to, data, 0o644))
}

// ---- the stream serve process ----

// serveProc is a running `stream serve` child process.
type serveProc struct {
	cmd   *exec.Cmd
	base  string // http://127.0.0.1:<port>, from the banner
	token string // sent as a bearer token when not empty
	out   *outputBuffer
	done  chan struct{}
	err   error // cmd.Wait's error, set before done is closed
}

// outputBuffer collects the output of the process and finds the address
// in the banner.
type outputBuffer struct {
	mu   sync.Mutex
	buf  bytes.Buffer
	url  chan string
	once sync.Once
}

var bannerURL = regexp.MustCompile(`(?m)^\s+(?:dashboard|api)\s+(http://127\.0\.0\.1:\d+)/`)

func (b *outputBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.buf.Write(p)
	if m := bannerURL.FindSubmatch(b.buf.Bytes()); m != nil {
		b.once.Do(func() { b.url <- string(m[1]) })
	}
	return len(p), nil
}

func (b *outputBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// startServe runs `stream serve DIR --addr 127.0.0.1:0` and waits for the
// banner. The port is picked by the system, never 8080. env adds
// variables (KEY=value); STREAM_TOKEN of the test's own environment is not
// passed on. t.Cleanup kills the process if the test has not stopped it.
func startServe(t *testing.T, p project, token string, env ...string) *serveProc {
	t.Helper()
	return startServeWith(t, p, token, nil, env...)
}

// startServeWith is startServe with more flags for stream serve.
func startServeWith(t *testing.T, proj project, token string, flags []string, env ...string) *serveProc {
	t.Helper()
	bin := streamBinary(t)
	cmd := exec.Command(bin, append([]string{"serve", proj.dir, "--addr", "127.0.0.1:0"}, flags...)...)
	cmd.Dir = proj.dir
	newGroup(cmd)
	for _, kv := range os.Environ() {
		if !strings.HasPrefix(kv, "STREAM_TOKEN=") {
			cmd.Env = append(cmd.Env, kv)
		}
	}
	if token != "" {
		cmd.Env = append(cmd.Env, "STREAM_TOKEN="+token)
	}
	cmd.Env = append(cmd.Env, env...)
	out := &outputBuffer{url: make(chan string, 1)}
	cmd.Stdout, cmd.Stderr = out, out
	s := &serveProc{cmd: cmd, token: token, out: out, done: make(chan struct{})}
	must(t, cmd.Start())
	go func() {
		s.err = cmd.Wait()
		close(s.done)
	}()
	t.Cleanup(func() {
		select {
		case <-s.done:
		default:
			cmd.Process.Kill()
			<-s.done
		}
		if t.Failed() {
			t.Logf("stream serve output (pid %d):\n%s", cmd.Process.Pid, out.String())
		}
	})
	select {
	case s.base = <-out.url:
	case <-s.done:
		t.Fatalf("stream serve exited before it printed its address (%v):\n%s", s.err, out.String())
	case <-time.After(60 * time.Second):
		t.Fatalf("stream serve printed no address within 60s:\n%s", out.String())
	}
	return s
}

// exited reports whether the process has ended.
func (s *serveProc) exited() bool {
	select {
	case <-s.done:
		return true
	default:
		return false
	}
}

// stop sends SIGTERM and waits up to within for the process to end. It
// returns the exit status.
func (s *serveProc) stop(t *testing.T, within time.Duration) int {
	t.Helper()
	must(t, terminate(s.cmd.Process))
	return s.wait(t, within)
}

// wait waits up to within for the process to end and returns its exit
// status.
func (s *serveProc) wait(t *testing.T, within time.Duration) int {
	t.Helper()
	select {
	case <-s.done:
	case <-time.After(within):
		t.Fatalf("stream serve did not exit within %v of SIGTERM", within)
	}
	var ee *exec.ExitError
	switch {
	case s.err == nil:
		return 0
	case errors.As(s.err, &ee):
		return ee.ExitCode()
	default:
		t.Fatalf("stream serve: %v", s.err)
		return -1
	}
}

// stopClean stops the process with SIGTERM and fails the test unless it
// exits with status 0 within the shutdown grace (10s) and a margin.
func (s *serveProc) stopClean(t *testing.T) {
	t.Helper()
	if code := s.stop(t, shutdownDeadline); code != 0 {
		t.Fatalf("stream serve exited with status %d after SIGTERM, want 0", code)
	}
	if out := s.out.String(); strings.Contains(out, "DATA RACE") {
		t.Errorf("stream serve reported a data race")
	}
}

// shutdownDeadline is the scheduler's default ShutdownGrace (10s) plus a
// margin for the HTTP server to drain.
const shutdownDeadline = 20 * time.Second

// ---- HTTP ----

var httpClient = &http.Client{Timeout: 15 * time.Second}

// request sends a request with the process's token (if any) and returns
// the status and body.
func (s *serveProc) request(method, path, token string, header ...string) (int, []byte, http.Header, error) {
	req, err := http.NewRequest(method, s.base+path, nil)
	if err != nil {
		return 0, nil, nil, err
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	for i := 0; i+1 < len(header); i += 2 {
		req.Header.Set(header[i], header[i+1])
	}
	resp, err := httpClient.Do(req)
	if err != nil {
		return 0, nil, nil, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	return resp.StatusCode, body, resp.Header, err
}

// tryGet GETs path and decodes the JSON answer into v; any failure is an
// error, for polling.
func (s *serveProc) tryGet(path string, v any) error {
	code, body, _, err := s.request(http.MethodGet, path, s.token)
	if err != nil {
		return err
	}
	if code != http.StatusOK {
		return fmt.Errorf("GET %s: status %d: %s", path, code, bytes.TrimSpace(body))
	}
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.UseNumber()
	if err := dec.Decode(v); err != nil {
		return fmt.Errorf("GET %s: %v", path, err)
	}
	return nil
}

// get is tryGet that fails the test.
func (s *serveProc) get(t *testing.T, path string, v any) {
	t.Helper()
	if err := s.tryGet(path, v); err != nil {
		t.Fatal(err)
	}
}

// control POSTs a control action and returns the status and the decoded
// result.
func (s *serveProc) control(t *testing.T, action, token string) (int, observe.ControlResult, string) {
	t.Helper()
	code, body, _, err := s.request(http.MethodPost, "/api/pipelines/"+pipeline+"/"+action, token)
	must(t, err)
	var res observe.ControlResult
	if code/100 == 2 {
		if err := json.Unmarshal(body, &res); err != nil {
			t.Fatalf("POST %s: %v: %s", action, err, body)
		}
	}
	return code, res, string(body)
}

// waitFor polls check until it returns true, the process exits, or the
// timeout passes. status describes the last state, for the failure
// message.
func (s *serveProc) waitFor(t *testing.T, timeout time.Duration, what string, check func() (ok bool, status string)) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	tick := time.NewTicker(25 * time.Millisecond)
	defer tick.Stop()
	for {
		ok, status := check()
		if ok {
			return
		}
		if s.exited() {
			t.Fatalf("waiting for %s: stream serve exited (%v); last: %s", what, s.err, status)
		}
		if time.Now().After(deadline) {
			t.Fatalf("waiting for %s: no luck after %v; last: %s", what, timeout, status)
		}
		<-tick.C
	}
}

// ---- API reads ----

// updateList is the body of GET /api/pipelines/{p}/updates.
type updateList struct {
	Updates []observe.Update `json:"updates"`
}

// updates returns the pipeline's updates, oldest first.
func (s *serveProc) updates(t *testing.T) []observe.Update {
	t.Helper()
	var l updateList
	s.get(t, "/api/pipelines/"+pipeline+"/updates?limit=500", &l)
	slices.Reverse(l.Updates)
	return l.Updates
}

// update returns one update with its flows and events.
func (s *serveProc) update(t *testing.T, id int64) observe.Update {
	t.Helper()
	var u observe.Update
	s.get(t, fmt.Sprintf("/api/pipelines/%s/updates/%d", pipeline, id), &u)
	return u
}

// lastUpdateID is the id of the newest update, 0 if none.
func (s *serveProc) lastUpdateID(t *testing.T) int64 {
	t.Helper()
	us := s.updates(t)
	if len(us) == 0 {
		return 0
	}
	return us[len(us)-1].ID
}

// finished reports whether an update state is final.
func finished(st observe.UpdateState) bool {
	switch st {
	case "completed", "failed", "canceled", "waiting":
		return true
	}
	return false
}

// pipelineState returns the pipeline as GET /api/pipelines/{p} shows it.
func (s *serveProc) pipelineDetail(t *testing.T) observe.PipelineDetail {
	t.Helper()
	var d observe.PipelineDetail
	s.get(t, "/api/pipelines/"+pipeline, &d)
	return d
}

// settled reports whether the pipeline has nothing to do: no update is
// running or queued, the last one completed, and every source's backlog is
// known and 0.
func (s *serveProc) settled(t *testing.T) (bool, string) {
	t.Helper()
	var d observe.PipelineDetail
	if err := s.tryGet("/api/pipelines/"+pipeline, &d); err != nil {
		return false, err.Error()
	}
	switch {
	case d.CurrentUpdate != nil:
		return false, fmt.Sprintf("update %d is %s", d.CurrentUpdate.ID, d.CurrentUpdate.State)
	case d.Queued != nil:
		return false, "queued: " + d.Queued.Reason
	case d.LastUpdate == nil || d.LastUpdate.State != "completed":
		return false, fmt.Sprintf("last update %+v", d.LastUpdate)
	}
	for _, src := range d.Sources {
		if src.Backlog == nil || *src.Backlog != 0 {
			return false, fmt.Sprintf("source %s backlog %v", src.Name, src.Backlog)
		}
	}
	return true, ""
}

// tableInfo returns GET /api/tables/{p}/{t}.
func (s *serveProc) tableInfo(t *testing.T, table string) observe.Table {
	t.Helper()
	var info observe.Table
	s.get(t, "/api/tables/"+pipeline+"/"+table, &info)
	return info
}

// previewRows returns a table's rows from the preview endpoint, printed
// as tableRows prints them ("id=1 name=ann"), sorted.
func (s *serveProc) previewRows(table string) ([]string, error) {
	return s.previewRowsOf(pipeline, table)
}

// previewRowsOf is previewRows for a table of any pipeline.
func (s *serveProc) previewRowsOf(pipe, table string) ([]string, error) {
	var p struct {
		Columns []struct {
			Name string `json:"name"`
		} `json:"columns"`
		Rows      [][]any `json:"rows"`
		Truncated bool    `json:"truncated"`
	}
	if err := s.tryGet("/api/tables/"+pipe+"/"+table+"/preview?limit=1000", &p); err != nil {
		return nil, err
	}
	if p.Truncated {
		return nil, fmt.Errorf("%s: preview truncated", table)
	}
	lines := make([]string, 0, len(p.Rows))
	for _, r := range p.Rows {
		if len(r) != len(p.Columns) {
			return nil, fmt.Errorf("%s: row %v has %d values for %d columns", table, r, len(r), len(p.Columns))
		}
		parts := make([]string, len(r))
		for i, v := range r {
			parts[i] = p.Columns[i].Name + "=" + jsonText(v)
		}
		lines = append(lines, strings.Join(parts, " "))
	}
	slices.Sort(lines)
	return lines, nil
}

// jsonText prints a preview value as row.Value's String does.
func jsonText(v any) string {
	switch v := v.(type) {
	case nil:
		return "NULL"
	case string:
		return v
	case json.Number:
		return v.String()
	default:
		return fmt.Sprint(v)
	}
}

// waitTables waits until every table of the medallion example, read
// through the preview endpoint, equals want.
func (s *serveProc) waitTables(t *testing.T, what string, want medallionTables) {
	t.Helper()
	s.waitFor(t, 60*time.Second, what, func() (bool, string) {
		var bad []string
		for _, name := range pageviews.Tables {
			got, err := s.previewRows(name)
			if err != nil {
				bad = append(bad, err.Error())
				continue
			}
			if w := slices.Sorted(slices.Values(want[name])); !slices.Equal(got, w) {
				bad = append(bad, fmt.Sprintf("%s:\n   got: %s\n  want: %s", name, strings.Join(got, " | "), strings.Join(w, " | ")))
			}
		}
		return len(bad) == 0, strings.Join(bad, "\n")
	})
}

// ---- files ----

// copyTree copies the folder from into to (which must not exist).
func copyTree(t *testing.T, from, to string) {
	t.Helper()
	must(t, os.CopyFS(to, os.DirFS(from)))
}

// regularFiles lists the files under dir, relative, sorted.
func regularFiles(t *testing.T, dir string) []string {
	t.Helper()
	var out []string
	must(t, fs.WalkDir(os.DirFS(dir), ".", func(path string, d fs.DirEntry, err error) error {
		if err == nil && d.Type().IsRegular() {
			out = append(out, path)
		}
		return err
	}))
	return out
}
