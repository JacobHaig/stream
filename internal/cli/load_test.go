package cli

import (
	"bytes"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"

	stream "github.com/uhstray-io/stream"
	"github.com/uhstray-io/stream/engine"
	"github.com/uhstray-io/stream/table"
)

// write writes a file in one step: a hidden temporary file, then a
// rename, so that a running pipeline never reads a half-written file.
func write(t *testing.T, path, text string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	tmp := filepath.Join(filepath.Dir(path), "."+filepath.Base(path)+".tmp")
	if err := os.WriteFile(tmp, []byte(text), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(tmp, path); err != nil {
		t.Fatal(err)
	}
}

// TestRunAfterGoAPIKeepsTheFingerprint runs a project through the Go API,
// then runs the same definition through `stream run`. The definition did
// not change, so the CLI must not recompute the table. It used to, because
// a project with a stream.yaml was loaded with the config's own schema
// evolution default filled in, which changed the fingerprint without
// changing anything the pipeline does.
func TestRunAfterGoAPIKeepsTheFingerprint(t *testing.T) {
	for _, yaml := range []string{"", "pipelines:\n  - name: ingest\n    sql: pipelines/ingest\n"} {
		name := "no stream.yaml"
		if yaml != "" {
			name = "with stream.yaml"
		}
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			write(t, filepath.Join(dir, "pipelines", "ingest", "bronze.sql"),
				"CREATE OR REFRESH STREAMING TABLE views AS\n"+
					"SELECT * FROM STREAM read_files('landing/', format => 'json');\n")
			write(t, filepath.Join(dir, "landing", "a.json"), `{"user_id": 1, "page": "a"}`+"\n")
			if yaml != "" {
				write(t, filepath.Join(dir, "stream.yaml"), yaml)
			}
			lake := filepath.Join(dir, lakeDir)

			// A user's own program, over the same .sql files.
			t.Chdir(dir)
			p := stream.NewPipeline("ingest", stream.Storage(lake))
			if err := p.LoadSQLDir(filepath.Join(dir, "pipelines", "ingest")); err != nil {
				t.Fatal(err)
			}
			e := engine.New(engine.Checkpoints(filepath.Join(lake, checkpointsDir)),
				engine.Logger(slog.New(slog.DiscardHandler)))
			if err := e.Add(p, engine.Triggered()); err != nil {
				t.Fatal(err)
			}
			if err := e.Run(t.Context()); err != nil {
				t.Fatal(err)
			}

			var stdout, stderr bytes.Buffer
			if c := Main(t.Context(), []string{"run", dir, "--once"}, &stdout, &stderr); c != 0 {
				t.Fatalf("run: exit %d\n%s\n%s", c, stdout.String(), stderr.String())
			}
			if strings.Contains(stdout.String(), "recompute") {
				t.Errorf("the CLI recomputed a table the Go API had just written:\n%s", stdout.String())
			}
		})
	}
}

// A table of another pipeline, read by its name, is read where it is
// stored: at its own location when it has one, not under the storage.
func TestCrossPipelineNameUsesTableLocation(t *testing.T) {
	dir := t.TempDir()
	custom := filepath.Join(t.TempDir(), "elsewhere", "archive")
	write(t, filepath.Join(dir, "up", "raw.sql"),
		"CREATE STREAMING TABLE raw AS SELECT * FROM STREAM read_files('landing/raw/', format => 'json');\n")
	write(t, filepath.Join(dir, "down", "count.sql"),
		"CREATE MATERIALIZED VIEW archived AS SELECT count(*) AS n FROM archive;\n")
	write(t, filepath.Join(dir, "landing", "archive", "1.json"), "{\"id\":1}\n{\"id\":2}\n{\"id\":3}\n")
	write(t, filepath.Join(dir, "landing", "raw", "1.json"), "{\"id\":1}\n")

	t.Chdir(dir) // loadProject changes into dir; restore the folder afterwards
	pr, err := loadProject(dir, loadOptions{configure: func(p *stream.Pipeline) {
		if p.Name() == "up" { // a table defined in Go, with its own location
			p.StreamingTable("archive", p.ReadFiles("archive_files", "landing/archive/", stream.JSON), stream.Location(custom))
		}
	}})
	if err != nil {
		t.Fatal(err)
	}
	if got := pr.tableLocation("archive"); got != custom {
		t.Fatalf("location of archive = %s, want %s", got, custom)
	}
	if got, want := pr.tableLocation("raw"), filepath.Join(pr.storage, "raw"); got != want {
		t.Fatalf("location of raw = %s, want %s", got, want)
	}

	e := engine.New(engine.Checkpoints(pr.checkpoints), engine.Logger(slog.New(slog.DiscardHandler)))
	for _, sp := range pr.pipelines {
		if err := e.Add(sp.p, engine.Triggered()); err != nil {
			t.Fatal(err)
		}
	}
	if err := e.Run(t.Context()); err != nil {
		t.Fatal(err)
	}
	snapshot, err := table.Read(t.Context(), pr.tableLocation("archived"))
	if err != nil {
		t.Fatal(err)
	}
	if len(snapshot.Rows) != 1 || snapshot.Rows[0].Row.Get(0).Int() != 3 {
		t.Fatalf("archived = %v, want one row n=3 (read from %s)", snapshot.Rows, custom)
	}
}

func TestAMissingProjectFolderIsNamed(t *testing.T) {
	missing := filepath.Join(t.TempDir(), "shop")
	_, err := loadProject(missing, loadOptions{})
	if err == nil || err.Error() != "no project folder at "+missing {
		t.Fatalf("got %v, want the missing folder named", err)
	}
}
