package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/uhstray-io/stream/observe"
)

// syncBuffer is a bytes.Buffer safe for a writer and a reader goroutine.
type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

// serveProject writes a project folder with a stream.yaml and returns it.
func serveProject(t *testing.T, yaml string) string {
	t.Helper()
	dir := t.TempDir()
	files := map[string]string{
		"stream.yaml": yaml,
		"pipelines/ingest/bronze.sql": `CREATE OR REFRESH STREAMING TABLE views AS
SELECT * FROM STREAM read_files('landing/', format => 'json');`,
		"pipelines/analytics/gold.sql": `CREATE OR REFRESH MATERIALIZED VIEW per_page AS
SELECT page, count(*) AS n FROM views GROUP BY page;`,
	}
	for name, content := range files {
		p := filepath.Join(dir, filepath.FromSlash(name))
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.MkdirAll(filepath.Join(dir, "landing"), 0o755); err != nil {
		t.Fatal(err)
	}
	return dir
}

func waitUntil(t *testing.T, what string, timeout time.Duration, f func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for !f() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// TestServe starts `stream serve` on a free port, drops a file into the
// landing folder, and sees the update through the API and the metrics.
func TestServe(t *testing.T) {
	t.Chdir(t.TempDir()) // serve changes into the project; restore afterwards
	dir := serveProject(t, `name: shop
log: { level: error }
pipelines:
  - name: ingest
    sql: pipelines/ingest
    trigger: { every: 50ms }
  - name: analytics
    sql: pipelines/analytics
    trigger: manual
`)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	stdout, stderr := &syncBuffer{}, &syncBuffer{}
	code := make(chan int, 1)
	go func() {
		code <- Main(ctx, []string{"serve", filepath.Join(dir, "stream.yaml"), "--addr", "127.0.0.1:0"}, stdout, stderr)
	}()

	// The banner names the dashboard URL.
	urlRE := regexp.MustCompile(`dashboard\s+(http://127\.0\.0\.1:\d+/)`)
	var base string
	waitUntil(t, "the dashboard URL", 10*time.Second, func() bool {
		select {
		case c := <-code:
			t.Fatalf("serve exited with %d\nstdout:\n%s\nstderr:\n%s", c, stdout, stderr)
		default:
		}
		if m := urlRE.FindStringSubmatch(stdout.String()); m != nil {
			base = m[1]
			return true
		}
		return false
	})
	for _, want := range []string{"stream serve", "shop: ingest (every 50ms), analytics (manual)", "metrics", base + "metrics",
		"auth", "none (this machine only)", "Ctrl-C to stop."} {
		if !strings.Contains(stdout.String(), want) {
			t.Errorf("banner has no %q:\n%s", want, stdout)
		}
	}
	get := func(path string) (int, string) {
		resp, err := http.Get(base + strings.TrimPrefix(path, "/"))
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		b, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, string(b)
	}
	if c, body := get("/"); c != http.StatusOK || !strings.Contains(strings.ToLower(body), "<html") {
		t.Errorf("dashboard: %d", c)
	}

	// Drop a file into the landing folder (atomically, as producers should).
	tmp := filepath.Join(dir, "landing", ".part-1.tmp")
	if err := os.WriteFile(tmp, []byte(`{"user_id": 1, "page": "a"}`+"\n"+`{"user_id": 2, "page": "b"}`+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(tmp, filepath.Join(dir, "landing", "part-1.json")); err != nil {
		t.Fatal(err)
	}

	var list observe.UpdateList
	waitUntil(t, "an ingest update with the new rows", 20*time.Second, func() bool {
		c, body := get("/api/pipelines/ingest/updates")
		if c != http.StatusOK || json.Unmarshal([]byte(body), &list) != nil {
			return false
		}
		for _, u := range list.Updates {
			if u.State == observe.UpdateCompleted && u.RowsAdded == 2 {
				return true
			}
		}
		return false
	})
	waitUntil(t, "the update in /metrics", 10*time.Second, func() bool {
		_, body := get("/metrics")
		return strings.Contains(body, `stream_updates_total{pipeline="ingest"`) &&
			strings.Contains(body, `stream_flow_rows_written_total{pipeline="ingest",table="views",sign="added"} 2`)
	})

	// A clean stop.
	cancel()
	select {
	case c := <-code:
		if c != 0 {
			t.Errorf("exit %d\nstderr:\n%s", c, stderr)
		}
	case <-time.After(20 * time.Second):
		t.Fatal("serve did not stop")
	}
	if !strings.Contains(stderr.String(), "stream serve: stopped") {
		t.Errorf("stderr:\n%s", stderr)
	}
}

func TestServeErrors(t *testing.T) {
	t.Chdir(t.TempDir())
	dir := serveProject(t, "log: { level: error }\n")

	// A taken port fails clearly; serve never picks another one.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	var stdout, stderr bytes.Buffer
	if c := Main(t.Context(), []string{"serve", dir, "--addr", ln.Addr().String()}, &stdout, &stderr); c != 1 {
		t.Errorf("taken port: exit %d", c)
	}
	if !strings.Contains(stderr.String(), "cannot listen on "+ln.Addr().String()+": the port is already in use") {
		t.Errorf("taken port: %s", stderr.String())
	}

	// --addr is checked like server.address.
	stdout.Reset()
	stderr.Reset()
	t.Setenv("STREAM_TOKEN", "")
	if c := Main(t.Context(), []string{"serve", dir, "--addr", "0.0.0.0:0"}, &stdout, &stderr); c != 2 {
		t.Errorf("open address: exit %d", c)
	}
	if !strings.Contains(stderr.String(), "needs an auth token") {
		t.Errorf("open address: %s", stderr.String())
	}

	// --shutdown-grace takes a duration of 0 or more.
	for value, want := range map[string]string{
		"-1s": "want 0 or more, not -1s",
		"10":  "want a duration such as 30s or 5m",
		"x":   "want a duration such as 30s or 5m",
	} {
		stdout.Reset()
		stderr.Reset()
		if code := Main(t.Context(), []string{"serve", dir, "--shutdown-grace", value}, &stdout, &stderr); code != 2 {
			t.Errorf("--shutdown-grace %s: exit %d", value, code)
		}
		if !strings.Contains(stderr.String(), want) {
			t.Errorf("--shutdown-grace %s: %s", value, stderr.String())
		}
	}

	// Config errors are reported with their position.
	stdout.Reset()
	stderr.Reset()
	if err := os.WriteFile(filepath.Join(dir, "stream.yaml"), []byte("server: { adress: x }\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if c := Main(t.Context(), []string{"serve", dir}, &stdout, &stderr); c != 1 {
		t.Errorf("bad config: exit %d", c)
	}
	if !strings.Contains(stderr.String(), `stream.yaml:1:11: unknown key "adress" in server; did you mean "address"?`) {
		t.Errorf("bad config: %s", stderr.String())
	}
}

// TestRunValidateConfig checks that run and validate read stream.yaml.
func TestRunValidateConfig(t *testing.T) {
	t.Chdir(t.TempDir())
	dir := serveProject(t, `storage: ./data
pipelines:
  - name: raw
    sql: pipelines/ingest
  - name: report
    sql: pipelines/analytics/gold.sql
`)
	write(t, filepath.Join(dir, "landing", "a.json"), `{"user_id": 1, "page": "a"}`+"\n")
	var stdout, stderr bytes.Buffer
	if c := Main(t.Context(), []string{"validate", dir, "--json"}, &stdout, &stderr); c != 0 {
		t.Fatalf("validate: exit %d\n%s\n%s", c, stdout.String(), stderr.String())
	}
	var rep report
	if err := json.Unmarshal(stdout.Bytes(), &rep); err != nil {
		t.Fatal(err)
	}
	if rep.Storage != filepath.Join(dir, "data") || len(rep.Pipelines) != 2 || rep.Pipelines[0].Name != "raw" || rep.Pipelines[1].Name != "report" {
		t.Errorf("validate report: %+v", rep)
	}

	stdout.Reset()
	stderr.Reset()
	if c := Main(t.Context(), []string{"run", filepath.Join(dir, "stream.yaml"), "--once"}, &stdout, &stderr); c != 0 {
		t.Fatalf("run: exit %d\n%s\n%s", c, stdout.String(), stderr.String())
	}
	if _, err := os.Stat(filepath.Join(dir, "data", "per_page")); err != nil {
		t.Errorf("run did not write per_page under the config's storage: %v\n%s", err, stdout.String())
	}

	// Config errors fail validate.
	stdout.Reset()
	stderr.Reset()
	if err := os.WriteFile(filepath.Join(dir, "stream.yaml"), []byte("pipelines: [{ sql: nope }]\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if c := Main(t.Context(), []string{"validate", dir}, &stdout, &stderr); c != 1 || !strings.Contains(stderr.String(), `sql "nope": no such file or folder`) {
		t.Errorf("bad config: exit %d\n%s", c, stderr.String())
	}
}

// TestShowReadsConfig checks that `stream show` finds a table where
// `stream run` put it: under the stream.yaml's storage, not under DIR/_lake.
func TestShowReadsConfig(t *testing.T) {
	t.Chdir(t.TempDir())
	dir := serveProject(t, `storage: ./data
pipelines:
  - name: raw
    sql: pipelines/ingest
`)
	write(t, filepath.Join(dir, "landing", "a.json"), `{"user_id": 1, "page": "a"}`+"\n")
	var stdout, stderr bytes.Buffer
	if c := Main(t.Context(), []string{"run", filepath.Join(dir, "stream.yaml"), "--once"}, &stdout, &stderr); c != 0 {
		t.Fatalf("run: exit %d\n%s\n%s", c, stdout.String(), stderr.String())
	}
	if _, err := os.Stat(filepath.Join(dir, "_lake")); err == nil {
		t.Fatal("the run wrote DIR/_lake: the test cannot tell the two storages apart")
	}

	want := filepath.Join(dir, "data", "views")
	// The project folder, the stream.yaml itself, and the working folder.
	t.Chdir(dir)
	for _, args := range [][]string{
		{"show", "views", "--dir", dir},
		{"show", "views", "--dir", filepath.Join(dir, "stream.yaml")},
		{"show", "views"},
	} {
		stdout.Reset()
		stderr.Reset()
		if c := Main(t.Context(), args, &stdout, &stderr); c != 0 {
			t.Fatalf("%v: exit %d\n%s\n%s", args, c, stdout.String(), stderr.String())
		}
		if got := stdout.String(); !strings.Contains(got, want) || !strings.Contains(got, "1 row") {
			t.Errorf("%v printed\n%s\nwant the location %s and one row", args, got, want)
		}
	}

	// --storage still overrides the config, and no longer conflicts with
	// --dir, as it does not for `stream run`.
	stdout.Reset()
	stderr.Reset()
	if c := Main(t.Context(), []string{"show", "views", "--dir", dir, "--storage", filepath.Join(dir, "data")}, &stdout, &stderr); c != 0 {
		t.Fatalf("show --dir --storage: exit %d\n%s\n%s", c, stdout.String(), stderr.String())
	}
	if !strings.Contains(stdout.String(), want) {
		t.Errorf("show --storage printed\n%s", stdout.String())
	}
}
