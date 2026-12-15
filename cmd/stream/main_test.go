package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
)

// bin is the stream binary, built once by TestMain.
var bin string

func TestMain(m *testing.M) {
	dir, err := os.MkdirTemp("", "stream-cli-test")
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	bin = filepath.Join(dir, "stream")
	if runtime.GOOS == "windows" {
		bin += ".exe"
	}
	out, err := exec.Command("go", "build", "-o", bin, ".").CombinedOutput()
	if err != nil {
		fmt.Fprintf(os.Stderr, "go build: %v\n%s", err, out)
		os.Exit(1)
	}
	code := m.Run()
	os.RemoveAll(dir)
	os.Exit(code)
}

// result is the outcome of one stream command.
type result struct {
	stdout, stderr string
	code           int
}

func (r result) String() string {
	return fmt.Sprintf("exit %d\n--- stdout\n%s--- stderr\n%s", r.code, r.stdout, r.stderr)
}

// stream runs the binary to completion.
func stream(t *testing.T, args ...string) result {
	t.Helper()
	cmd := exec.Command(bin, args...)
	cmd.Env = append(os.Environ(), "NO_COLOR=1")
	var out, errb bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &errb
	err := cmd.Run()
	r := result{stdout: out.String(), stderr: errb.String()}
	if ee, ok := err.(*exec.ExitError); ok {
		r.code = ee.ExitCode()
	} else if err != nil {
		t.Fatalf("stream %v: %v", args, err)
	}
	return r
}

// must runs the binary and fails the test unless it exits with code.
func must(t *testing.T, code int, args ...string) result {
	t.Helper()
	r := stream(t, args...)
	if r.code != code {
		t.Fatalf("stream %s: want exit %d, got\n%s", strings.Join(args, " "), code, r)
	}
	return r
}

// contains checks that got contains every want. Runs of spaces count as
// one, so that column widths do not matter.
func contains(t *testing.T, what, got string, wants ...string) {
	t.Helper()
	for _, w := range wants {
		if !strings.Contains(squash(got), squash(w)) {
			t.Errorf("%s does not contain %q:\n%s", what, w, got)
		}
	}
}

func squash(s string) string { return spaces.ReplaceAllString(s, " ") }

var spaces = regexp.MustCompile(` +`)

// project copies a testdata folder to a temporary folder and returns it.
func project(t *testing.T, name string) string {
	t.Helper()
	dir := filepath.Join(t.TempDir(), name)
	if err := os.CopyFS(dir, os.DirFS(filepath.Join("testdata", name))); err != nil {
		t.Fatal(err)
	}
	return dir
}

// land copies a testdata/data file into dir/landing/<folder>/. It writes
// a hidden temporary file and renames it, as producers should, so that a
// running pipeline never reads a half-written file.
func land(t *testing.T, dir, folder, file string) {
	t.Helper()
	data, err := os.ReadFile(filepath.Join("testdata", "data", file))
	if err != nil {
		t.Fatal(err)
	}
	dst := filepath.Join(dir, "landing", folder)
	if err := os.MkdirAll(dst, 0o755); err != nil {
		t.Fatal(err)
	}
	tmp := filepath.Join(dst, "."+file+".tmp")
	if err := os.WriteFile(tmp, data, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(tmp, filepath.Join(dst, file)); err != nil {
		t.Fatal(err)
	}
}

func TestUsage(t *testing.T) {
	r := must(t, 2)
	contains(t, "help", r.stderr, "run", "validate", "show", "version")
	must(t, 2, "frobnicate")
	r = must(t, 2, "run")
	contains(t, "stderr", r.stderr, "want one folder")
	must(t, 2, "run", "x", "--once", "--continuous=1s")
	must(t, 2, "run", "x", "--continuous=soon")
	r = must(t, 0, "run", "-h")
	contains(t, "run -h", r.stderr, "--once", "DIR/_lake/_checkpoints", "SIGTERM")
	r = must(t, 0, "version")
	if !strings.HasPrefix(r.stdout, "stream ") {
		t.Errorf("version: %q", r.stdout)
	}
	must(t, 0, "help", "show")
}

// Before any data arrives, validate binds what it can and says which
// schemas are not known yet; that is not an error.
func TestValidateBeforeData(t *testing.T) {
	dir := project(t, "shop")
	r := must(t, 0, "validate", dir)
	contains(t, "validate", r.stdout,
		"pipeline analytics", "pipeline ingest",
		"page_views_raw  streaming table  ingest/bronze.sql:3",
		"users  auto cdc (scd 1)",
		"schema not known until data arrives",
		"waiting for column user_id",
		"ok: 5 tables valid")
}

func TestValidate(t *testing.T) {
	dir := project(t, "shop")
	land(t, dir, "page_views", "page_views_day1.json")
	land(t, dir, "users", "users.csv")
	r := must(t, 0, "validate", dir)
	contains(t, "validate", r.stdout,
		"inputs    page_views, users",
		"expect    has_user",
		"user_id  int",
		"country  string",
		"aggregate country, count(*) AS views GROUP BY country",
		"└─ ", // the plan tree
		"ok: 5 tables valid.")
	if strings.Contains(r.stdout, "\x1b[") {
		t.Error("colour codes in output that is not a terminal")
	}
	if r := must(t, 0, "validate", "--color=always", dir); !strings.Contains(r.stdout, "\x1b[1m") {
		t.Error("--color=always: no colour codes")
	}

	r = must(t, 0, "validate", "--json", dir)
	var rep struct {
		OK        bool
		Pipelines []struct {
			Name   string
			Tables []struct {
				Name        string
				Kind        string
				SchemaKnown bool `json:"schema_known"`
				Schema      []struct{ Name, Type string }
				Plan        *struct{ Op string }
			}
		}
	}
	if err := json.Unmarshal([]byte(r.stdout), &rep); err != nil {
		t.Fatalf("validate --json: %v\n%s", err, r.stdout)
	}
	if !rep.OK || len(rep.Pipelines) != 2 {
		t.Fatalf("validate --json: %+v", rep)
	}
	for _, p := range rep.Pipelines {
		for _, tb := range p.Tables {
			if !tb.SchemaKnown || len(tb.Schema) == 0 || tb.Plan == nil {
				t.Errorf("table %s.%s: want a schema and a plan, got %+v", p.Name, tb.Name, tb)
			}
		}
	}
}

func TestValidateErrors(t *testing.T) {
	r := must(t, 1, "validate", project(t, "bad_syntax"))
	contains(t, "syntax error", r.stderr, "bronze.sql:2:1: expected SELECT", "^", "did you mean SELECT")

	dir := project(t, "bad_column")
	land(t, dir, "page_views", "page_views_day1.json")
	r = must(t, 1, "validate", dir)
	// The error points at the column, with the source line and a caret,
	// and its position is printed once.
	caret := "error: bronze.sql:6:7: table home_views: column pge does not exist; did you mean page?"
	caretLines := "\n 6 | WHERE pge = '/home';\n   |       ^\n"
	contains(t, "column error", r.stdout, caret, "1 error found")
	if !strings.Contains(r.stdout, caretLines) {
		t.Errorf("no caret under pge:\n%s", r.stdout)
	}
	if strings.Count(r.stdout, "bronze.sql:6:7") != 1 || strings.Contains(r.stdout, "table defined at") {
		t.Errorf("the position must be printed once, without the definition site:\n%s", r.stdout)
	}

	r = must(t, 1, "validate", "--json", dir)
	var rep struct {
		OK        bool
		Pipelines []struct{ Errors []string }
	}
	if err := json.Unmarshal([]byte(r.stdout), &rep); err != nil || rep.OK || len(rep.Pipelines[0].Errors) != 1 {
		t.Fatalf("validate --json: %v %+v", err, rep)
	}

	r = must(t, 1, "run", dir, "--once")
	contains(t, "run", r.stderr, caret)
	if !strings.Contains(r.stderr, caretLines) {
		t.Errorf("run: no caret under pge:\n%s", r.stderr)
	}
}

// run --once, then show; then a new file arrives with a new column, and
// the second run processes only it.
func TestRunOnceShowAndIncremental(t *testing.T) {
	dir := project(t, "shop")
	land(t, dir, "page_views", "page_views_day1.json")
	land(t, dir, "users", "users.csv")

	r := must(t, 0, "run", dir, "--once")
	contains(t, "run", r.stdout,
		"update 1",
		"page_views_raw +4",
		"page_views +3 dropped 1 row (has_user)",
		"views_per_country +2",
		"completed")

	r = must(t, 0, "show", "page_views", "--dir", dir)
	contains(t, "show", r.stdout, "user_id  page   day", "      1  /home  2026-12-01", "3 rows")
	r = must(t, 0, "show", "views_per_country", "--dir", dir, "--limit", "1")
	contains(t, "show --limit", r.stdout, "2 rows (showing 1; --limit 0 for all)")
	r = must(t, 0, "show", filepath.Join(dir, "_lake", "views_per_country"), "--json")
	var rows struct {
		Total int64 `json:"total_rows"`
		Rows  []map[string]any
	}
	if err := json.Unmarshal([]byte(r.stdout), &rows); err != nil || rows.Total != 2 || len(rows.Rows) != 2 {
		t.Fatalf("show --json: %v\n%s", err, r.stdout)
	}
	views := map[any]any{}
	for _, row := range rows.Rows {
		views[row["country"]] = row["views"]
	}
	if fmt.Sprint(views) != "map[NL:2 US:1]" {
		t.Errorf("views_per_country = %v, want NL:2 US:1", views)
	}
	r = must(t, 1, "show", "nope", "--dir", dir)
	contains(t, "show nope", r.stderr, "no table at", "tables there: page_views, page_views_raw")

	// Day 2: a new file with a new column, seq.
	land(t, dir, "page_views", "page_views_day2.json")
	r = must(t, 0, "run", dir, "--once")
	contains(t, "second run", r.stdout,
		"page_views_raw: column seq added (int)",
		"update 2",
		"page_views_raw +2",
		"page_views +2",
		"views_per_country +1 -1") // US: 1 -> 3
	if strings.Contains(r.stdout, "dropped") {
		t.Errorf("the second run must process only the new file:\n%s", r.stdout)
	}
	r = must(t, 0, "show", "page_views_raw", "--dir", dir, "--history")
	contains(t, "history", r.stdout, "created: user_id int, page string, day string", "column seq added (int)")
	r = must(t, 0, "show", "page_views_raw", "--dir", dir, "--schema")
	contains(t, "schema", r.stdout, "4  seq      int")
	r = must(t, 0, "show", "views_per_country", "--dir", dir, "--json")
	if !strings.Contains(r.stdout, `"views": 3`) {
		t.Errorf("views_per_country after day 2:\n%s", r.stdout)
	}

	// A full refresh rebuilds analytics from the start of its inputs.
	r = must(t, 0, "run", dir, "--once", "--full-refresh", "page_views")
	contains(t, "full refresh", r.stdout, "full refresh analytics", "full refresh (requested)")
	r = must(t, 0, "show", "page_views", "--dir", dir)
	contains(t, "after refresh", r.stdout, "5 rows")
	must(t, 2, "run", dir, "--once", "--full-refresh", "nope")
}

// A continuous run started before any data waits, picks up files as they
// arrive, and stops cleanly on SIGINT.
func TestContinuousStopsOnSignal(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("no SIGINT on Windows")
	}
	dir := project(t, "shop")

	cmd := exec.Command(bin, "run", dir, "--continuous=100ms")
	cmd.Env = append(os.Environ(), "NO_COLOR=1")
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	defer cmd.Process.Kill()

	lines := make(chan string, 1000)
	var mu sync.Mutex
	var all strings.Builder
	go func() {
		sc := bufio.NewScanner(stdout)
		for sc.Scan() {
			mu.Lock()
			all.WriteString(sc.Text() + "\n")
			mu.Unlock()
			lines <- sc.Text()
		}
		close(lines)
	}()
	output := func() string {
		mu.Lock()
		defer mu.Unlock()
		return all.String()
	}
	waitFor := func(want string) {
		t.Helper()
		deadline := time.After(20 * time.Second)
		for {
			select {
			case l, ok := <-lines:
				if !ok {
					t.Fatalf("stream exited before %q:\n%s\n%s", want, output(), stderr.String())
				}
				if strings.Contains(squash(l), squash(want)) {
					return
				}
			case <-deadline:
				t.Fatalf("timed out waiting for %q:\n%s", want, output())
			}
		}
	}
	waitFor("waiting for column id")
	land(t, dir, "page_views", "page_views_day1.json")
	land(t, dir, "users", "users.csv")
	waitFor("page_views_raw +4")
	waitFor("views_per_country +2")
	land(t, dir, "page_views", "page_views_day2.json")
	waitFor("column seq added")
	waitFor("page_views_raw +2")

	if err := cmd.Process.Signal(syscall.SIGINT); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		for range lines {
		}
		done <- cmd.Wait()
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("stream did not stop cleanly: %v\n%s\n%s", err, output(), stderr.String())
		}
	case <-time.After(20 * time.Second):
		t.Fatalf("stream did not stop after SIGINT:\n%s", output())
	}
	contains(t, "continuous", output(), "continuous, checking sources every 100ms", "stopped", "summary")
}

// A streaming table that reads another pipeline's table with STREAM()
// fails with an actionable message when that table removes rows, and a
// full refresh of the reading pipeline recovers.
func TestStreamReadOfRetractedTable(t *testing.T) {
	dir := project(t, "shop")
	land(t, dir, "page_views", "page_views_day1.json")
	land(t, dir, "users", "users.csv")
	must(t, 0, "run", dir, "--once")

	// Editing bronze's query makes ingest recompute it and delete rows.
	bronze := filepath.Join(dir, "ingest", "bronze.sql")
	src, err := os.ReadFile(bronze)
	if err != nil {
		t.Fatal(err)
	}
	edited := strings.Replace(string(src), "format => 'json');", "format => 'json') WHERE page <> '/cart';", 1)
	if err := os.WriteFile(bronze, []byte(edited), 0o644); err != nil {
		t.Fatal(err)
	}
	r := must(t, 1, "run", dir, "--once")
	contains(t, "run", r.stdout, "page_views_raw: recompute: definition changed", "page_views_raw +0 -2")
	contains(t, "error", r.stderr,
		"STREAM(page_views_raw) cannot read updates or deletes",
		"pipeline ingest removed rows from page_views_raw in version 2 (ingest update 2)",
		"read page_views_raw without STREAM, in a materialized view",
		"--full-refresh analytics")

	must(t, 0, "run", dir, "--once", "--full-refresh", "analytics")
	r = must(t, 0, "show", "page_views", "--dir", dir)
	contains(t, "after refresh", r.stdout, "1 row") // only /home with a user
}

// TestValidateBudget: a cost budget in stream.yaml is checked where it
// is written. A declaration the engine cannot run stops validate with
// the field named, and a good one passes.
func TestValidateBudget(t *testing.T) {
	dir := project(t, "shop")
	write := func(t *testing.T, yaml string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(dir, "stream.yaml"), []byte(yaml), 0o644); err != nil {
			t.Fatal(err)
		}
	}

	write(t, `defaults:
  budget:
    cpu: 2h
    storage: { limit: 10GiB, window: day, action: pause, warn_at: 80% }
`)
	must(t, 0, "validate", dir)

	write(t, `defaults:
  budget:
    cpu: { limit: 2h, action: explode }
`)
	bad := must(t, 1, "validate", dir)
	contains(t, "validate", bad.stderr, "defaults.budget.cpu.action", "warn, throttle, pause, fail")

	write(t, `defaults:
  budget:
    memory: { limit: 4GiB, window: epoch, action: pause, auto_resume: true }
`)
	bad = must(t, 1, "validate", dir)
	contains(t, "validate", bad.stderr, "auto_resume", "window that resets")
}
