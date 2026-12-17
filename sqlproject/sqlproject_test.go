package sqlproject_test

import (
	"os"
	"path/filepath"
	"slices"
	"testing"

	stream "github.com/uhstray-io/stream"
	"github.com/uhstray-io/stream/budget"
	"github.com/uhstray-io/stream/engine"
	"github.com/uhstray-io/stream/sqlproject"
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

// project writes two pipelines, "up" and "down", where down reads up's
// table by name, and the order files they read.
func project(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	write(t, filepath.Join(dir, "up", "orders.sql"),
		"CREATE OR REFRESH STREAMING TABLE orders AS\n"+
			"SELECT * FROM STREAM read_files('landing/', format => 'json');\n")
	write(t, filepath.Join(dir, "down", "totals.sql"),
		"CREATE OR REFRESH MATERIALIZED VIEW totals AS\n"+
			"SELECT customer_id, sum(amount) AS spent FROM orders GROUP BY customer_id;\n")
	write(t, filepath.Join(dir, "landing", "a.json"),
		`{"order_id": 1, "customer_id": 7, "amount": 30}`+"\n"+
			`{"order_id": 2, "customer_id": 7, "amount": 12}`+"\n")
	return dir
}

// TestLoadDirRunsCrossPipelineTables is the whole contract: one pipeline
// per folder, a query that names another pipeline's table reads it, and
// the engine finds the order by itself.
func TestLoadDirRunsCrossPipelineTables(t *testing.T) {
	dir := project(t)
	lake := filepath.Join(dir, "lake")
	t.Chdir(dir) // read_files('landing/') is relative to the working folder

	ps, err := sqlproject.LoadDir(dir, stream.Storage(lake))
	if err != nil {
		t.Fatal(err)
	}
	names := make([]string, len(ps))
	for i, p := range ps {
		names[i] = p.Name()
	}
	slices.Sort(names)
	if !slices.Equal(names, []string{"down", "up"}) {
		t.Fatalf("pipelines %v, want down and up", names)
	}

	e := engine.New(engine.Checkpoints(filepath.Join(lake, "_checkpoints")))
	// Added downstream first: the engine still runs "up" before "down".
	for _, p := range ps {
		if err := e.Add(p, engine.Triggered()); err != nil {
			t.Fatal(err)
		}
	}
	if err := e.Run(t.Context()); err != nil {
		t.Fatal(err)
	}
	snapshot, err := table.Read(t.Context(), filepath.Join(lake, "totals"))
	if err != nil {
		t.Fatal(err)
	}
	if len(snapshot.Rows) != 1 || snapshot.Rows[0].Row.Get(0).Int() != 7 || snapshot.Rows[0].Row.Get(1).Float() != 42 {
		t.Fatalf("totals = %v, want one row customer_id=7 spent=42", snapshot.Rows)
	}
}

// No Storage option means the project's own lake, dir/_lake, as for
// `stream run`.
func TestLoadDirDefaultStorage(t *testing.T) {
	dir := project(t)
	t.Chdir(dir)
	ps, err := sqlproject.LoadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range ps {
		if p.Name() != "up" {
			continue
		}
		if got, want := p.TableLocation("orders"), stream.TableLocation(filepath.Join(dir, "_lake"), "orders"); got != want {
			t.Errorf("orders is at %s, want %s", got, want)
		}
	}
}

// The options reach every pipeline, and leaving Storage out of them keeps
// the project's own.
func TestLoadDirOptions(t *testing.T) {
	dir := project(t)
	t.Chdir(dir)
	pipelines, err := sqlproject.LoadDir(dir, stream.Budget(budget.RowsPerEpochLimit(1000, budget.Warn)))
	if err != nil {
		t.Fatal(err)
	}
	if len(pipelines) != 2 {
		t.Fatalf("%d pipelines, want 2", len(pipelines))
	}
	for _, pipeline := range pipelines {
		if _, declared := pipeline.Budget().Of(budget.RowsPerEpoch); !declared {
			t.Errorf("pipeline %s did not get the budget", pipeline.Name())
		}
		if got, want := pipeline.Storage(), filepath.Join(dir, "_lake"); filepath.Clean(got) != want {
			t.Errorf("pipeline %s stores at %s, want %s", pipeline.Name(), got, want)
		}
	}
}

func TestLoadDirNoSQL(t *testing.T) {
	if _, err := sqlproject.LoadDir(t.TempDir()); err == nil {
		t.Fatal("a folder with no .sql files loaded without an error")
	}
}

// The settings of stream.yaml that a pipeline can carry stay on the
// pipelines LoadDir returns.
func TestLoadDirKeepsTheSettings(t *testing.T) {
	dir := t.TempDir()
	for name, text := range map[string]string{
		"a.sql":       "CREATE STREAMING TABLE a AS SELECT * FROM STREAM read_files('landing/', format => 'json');",
		"stream.yaml": "pipelines: [{ name: a, sql: a.sql, parallelism: 3, lineage: { capture: true }, budget: { rows_per_epoch: 5 } }]\n",
	} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(text), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	pipelines, err := sqlproject.LoadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	if capture, declared := pipelines[0].LineageCapture(); !capture || !declared {
		t.Errorf("capture = %v, declared = %v, want both", capture, declared)
	}
	if limits := pipelines[0].Budget().Limits; len(limits) != 1 || limits[0].Value != 5 {
		t.Errorf("budget limits %+v, want 5 rows an epoch", limits)
	}
	if planned, err := pipelines[0].Plan(); err != nil || planned.Parallelism != 3 {
		t.Errorf("plan = %+v, %v; want parallelism 3", planned, err)
	}
}
