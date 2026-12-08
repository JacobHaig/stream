package cli

import (
	"log/slog"
	"os"
	"path/filepath"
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
	_, rows, err := table.RowSnapshot(t.Context(), pr.tableLocation("archived"))
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 1 || rows[0].Row.Get(0).Int() != 3 {
		t.Fatalf("archived = %v, want one row n=3 (read from %s)", rows, custom)
	}
}
