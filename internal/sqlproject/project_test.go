package sqlproject

import (
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"

	stream "github.com/uhstray-io/stream"
	"github.com/uhstray-io/stream/config"
	"github.com/uhstray-io/stream/engine"
	"github.com/uhstray-io/stream/plan"
	"github.com/uhstray-io/stream/table"
)

func write(t *testing.T, path, text string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(text), 0o644); err != nil {
		t.Fatal(err)
	}
}

const defaultsSQL = `CREATE OR REFRESH STREAMING TABLE checked (
  CONSTRAINT positive EXPECT (x > 0),
  CONSTRAINT small EXPECT (x < 100) ON VIOLATION FAIL UPDATE
) AS SELECT * FROM STREAM read_files('landing/', format => 'json');

CREATE OR REFRESH MATERIALIZED VIEW counted
  TBLPROPERTIES ('refresh_policy' = 'recompute')
  AS SELECT count(*) AS n FROM checked;
`

// project writes one pipeline folder with defaultsSQL and two rows, one of
// which fails the expectation "positive".
func project(t *testing.T) (dir string, files []string) {
	dir = t.TempDir()
	f := filepath.Join(dir, "p", "tables.sql")
	write(t, f, defaultsSQL)
	write(t, filepath.Join(dir, "landing", "1.json"), "{\"x\": 5}\n{\"x\": -1}\n")
	return dir, []string{f}
}

func tableOf(t *testing.T, pl *plan.Pipeline, name string) *plan.Table {
	t.Helper()
	for _, tb := range pl.Tables {
		if tb.Name == name {
			return tb
		}
	}
	t.Fatalf("no table %s", name)
	return nil
}

func TestDefaultsInPlan(t *testing.T) {
	dir, files := project(t)
	pr, err := Load(Options{Root: dir, Storage: filepath.Join(dir, "lake"), Configure: func(p *stream.Pipeline) {
		// A Go table with an explicit Warn: not SQL, so kept.
		p.StreamingTable("go_table", p.ReadFiles("go_files", "landing/", stream.JSON),
			stream.Expect("go_check", "x > 0", stream.Warn))
	}}, []Spec{{Name: "p", Files: files, Defaults: Defaults{RefreshPolicy: "new_data_only", OnViolation: "drop"}}})
	if err != nil {
		t.Fatal(err)
	}
	sp := pr.Pipelines[0]
	for range 2 { // Plan is repeatable and does not change P's definitions
		pl, err := sp.Plan()
		if err != nil {
			t.Fatal(err)
		}
		checked := tableOf(t, pl, "checked")
		if got := checked.Properties["refresh_policy"]; got != "new_data_only" {
			t.Errorf("checked refresh_policy = %q", got)
		}
		if p0, p1 := checked.Expectations[0].Policy, checked.Expectations[1].Policy; p0 != plan.Drop || p1 != plan.Fail {
			t.Errorf("checked policies = %v, %v; want drop (the default), fail (explicit)", p0, p1)
		}
		if got := tableOf(t, pl, "counted").Properties["refresh_policy"]; got != "recompute" {
			t.Errorf("counted refresh_policy = %q, want the explicit recompute", got)
		}
		gt := tableOf(t, pl, "go_table")
		if gt.Expectations[0].Policy != plan.Warn || gt.Properties["refresh_policy"] != "new_data_only" {
			t.Errorf("go_table = %+v", gt)
		}
	}
	raw, err := sp.P.Plan()
	if err != nil {
		t.Fatal(err)
	}
	if c := tableOf(t, raw, "checked"); c.Properties["refresh_policy"] != "" || c.Expectations[0].Policy != plan.Warn {
		t.Errorf("P's own plan changed: %+v", c)
	}
	if sp.Name() != "p" {
		t.Errorf("Name = %q", sp.Name())
	}

	// No defaults: the plan is P's.
	pr, err = Load(Options{Root: dir, Storage: filepath.Join(dir, "lake")}, []Spec{{Name: "p", Files: files}})
	if err != nil {
		t.Fatal(err)
	}
	pl, _ := pr.Pipelines[0].Plan()
	if c := tableOf(t, pl, "checked"); c.Properties["refresh_policy"] != "" || c.Expectations[0].Policy != plan.Warn {
		t.Errorf("no defaults: %+v", c)
	}
}

// run runs a project once and returns the row count of "checked".
func run(t *testing.T, dir string, files []string, d Defaults) (int, error) {
	t.Helper()
	t.Chdir(dir)
	lake := t.TempDir()
	pr, err := Load(Options{Root: dir, Storage: lake}, []Spec{{Name: "p", Files: files, Defaults: d}})
	if err != nil {
		t.Fatal(err)
	}
	e := engine.New(engine.Checkpoints(filepath.Join(lake, "_checkpoints")), engine.Logger(slog.New(slog.DiscardHandler)))
	if err := e.Add(pr.Pipelines[0], engine.Triggered()); err != nil {
		return 0, err
	}
	if err := e.Run(t.Context()); err != nil {
		return 0, err
	}
	snapshot, err := table.Read(t.Context(), pr.TableLocation("checked"))
	if err != nil {
		t.Fatal(err)
	}
	return len(snapshot.Rows), nil
}

// TestDefaultsRun checks that the engine applies the defaults.
func TestDefaultsRun(t *testing.T) {
	dir, files := project(t)
	if n, err := run(t, dir, files, Defaults{}); err != nil || n != 2 {
		t.Errorf("warn (no default): %d rows, %v; want 2", n, err)
	}
	if n, err := run(t, dir, files, Defaults{OnViolation: "drop"}); err != nil || n != 1 {
		t.Errorf("drop: %d rows, %v; want 1", n, err)
	}
	if _, err := run(t, dir, files, Defaults{OnViolation: "fail"}); err == nil || !strings.Contains(err.Error(), "positive") {
		t.Errorf("fail: %v; want the update to fail on expectation positive", err)
	}
	if _, err := run(t, dir, files, Defaults{RefreshPolicy: "sometimes"}); err == nil || !strings.Contains(err.Error(), "refresh_policy") {
		t.Errorf("bad refresh policy: %v; want the engine to reject it", err)
	}
}

func TestFromConfigDefaults(t *testing.T) {
	dir, _ := project(t)
	write(t, filepath.Join(dir, "stream.yaml"), `defaults:
  refresh_policy: new_data_only
  expectations: { on_violation: fail }
pipelines:
  - name: p
    sql: p
    parallelism: 3
`)
	c, err := config.Load(filepath.Join(dir, "stream.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	pr, err := FromConfig(c, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	sp := pr.Pipelines[0]
	if sp.Defaults != (Defaults{RefreshPolicy: "new_data_only", OnViolation: "fail", SchemaEvolution: "addNewColumns"}) || pr.Checkpoints != c.Checkpoints {
		t.Errorf("defaults %+v, checkpoints %q", sp.Defaults, pr.Checkpoints)
	}
	pl, err := sp.Plan()
	if err != nil {
		t.Fatal(err)
	}
	if pl.Parallelism != 3 || tableOf(t, pl, "checked").Expectations[0].Policy != plan.Fail {
		t.Errorf("plan parallelism %d, policy %v", pl.Parallelism, tableOf(t, pl, "checked").Expectations[0].Policy)
	}
	if _, err := FromConfig(&config.Config{}, nil, nil); err == nil {
		t.Error("unresolved config: no error")
	}
}

func TestTableLocationKeepsQuery(t *testing.T) {
	pr := &Project{Storage: "s3://b/lake?region=eu-west-1"}
	if got := pr.TableLocation("t"); got != "s3://b/lake/t?region=eu-west-1" {
		t.Errorf("got %q", got)
	}
}
