package sqlproject

import (
	"fmt"
	"log/slog"
	"path/filepath"
	"strings"
	"testing"

	"github.com/uhstray-io/stream/engine"
	"github.com/uhstray-io/stream/plan"
	"github.com/uhstray-io/stream/table"
)

// A pipeline that reads a streaming table of another pipeline by name gets
// the watermark the table declares: its aggregate over the table is
// bounded by it, named with the pipeline that declares it, and closes the
// hours the watermark passed.
func TestWatermarkAcrossPipelines(t *testing.T) {
	dir := t.TempDir()
	ingest := filepath.Join(dir, "ingest", "t.sql")
	write(t, ingest, `CREATE OR REFRESH STREAMING TABLE clicks (
  WATERMARK FOR ts AS ts - INTERVAL '10' MINUTE
) AS SELECT CAST(ts AS TIMESTAMP) AS ts, page FROM STREAM read_files('landing/', format => 'json');
CREATE OR REFRESH STREAMING TABLE plain AS SELECT * FROM STREAM read_files('landing/', format => 'json');
`)
	analytics := filepath.Join(dir, "analytics", "t.sql")
	write(t, analytics, `CREATE OR REFRESH MATERIALIZED VIEW per_hour AS
  SELECT date_trunc('hour', ts) AS hour, page, count(*) AS n FROM ingest.clicks GROUP BY 1, 2;
CREATE OR REFRESH MATERIALIZED VIEW plain_pages AS SELECT DISTINCT page FROM plain;
`)
	t.Chdir(dir)
	lake := filepath.Join(dir, "lake")
	load := func() *Project {
		project, err := Load(Options{Root: dir, Storage: lake},
			[]Spec{{Name: "ingest", Files: []string{ingest}}, {Name: "analytics", Files: []string{analytics}}})
		if err != nil {
			t.Fatal(err)
		}
		return project
	}
	project := load()
	if project.Watermarks["clicks"] != "ts" || project.Watermarks["plain"] != "" {
		t.Errorf("the project's watermarks are %v, want clicks.ts only", project.Watermarks)
	}
	files := 0
	run := func(lines ...string) {
		t.Helper()
		files++
		write(t, filepath.Join(dir, "landing", fmt.Sprintf("%d.json", files)), strings.Join(lines, "\n")+"\n")
		project := load()
		running := engine.New(engine.Checkpoints(filepath.Join(lake, "_checkpoints")), engine.Logger(slog.New(slog.DiscardHandler)))
		for _, pipeline := range project.Pipelines {
			if err := running.Add(pipeline, engine.Triggered()); err != nil {
				t.Fatal(err)
			}
		}
		if err := running.Run(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	run(`{"ts":"2026-12-01T10:30:00Z","page":"a"}`)
	run(`{"ts":"2026-12-01T12:30:00Z","page":"a"}`, `{"ts":"2026-12-01T09:00:00Z","page":"late"}`)

	logical, err := load().Pipelines[1].Plan()
	if err != nil {
		t.Fatal(err)
	}
	program, err := plan.Compile(t.Context(), logical)
	if err != nil {
		t.Fatal(err)
	}
	for _, info := range program.Tables() {
		switch info.Name {
		case "per_hour":
			if len(info.State) != 1 || info.State[0].BoundBy != "ingest.clicks.ts" {
				t.Errorf("per_hour state %+v, want it bounded by ingest.clicks.ts", info.State)
			}
			if len(info.Watermarks) != 1 || info.Watermarks[0].Pipeline != "ingest" {
				t.Errorf("per_hour watermarks %+v, want the one of pipeline ingest", info.Watermarks)
			}
		case "plain_pages":
			if len(info.Watermarks) != 0 || info.State[0].BoundBy != "" {
				t.Errorf("plain_pages is bounded: %+v", info)
			}
		}
	}
	events, err := engine.ReadEvents(t.Context(), filepath.Join(lake, "_checkpoints"), "analytics")
	if err != nil {
		t.Fatal(err)
	}
	var expired int64
	for _, event := range events {
		for _, node := range event.Nodes {
			expired += node.StateRowsExpired
		}
	}
	if expired == 0 {
		t.Error("analytics closed no hour")
	}
	mark, _, found, err := table.LatestWatermark(t.Context(), load().TableLocation("clicks"))
	if err != nil || !found || mark.Time().Format("15:04") != "12:20" {
		t.Errorf("clicks records the watermark %v %v %v, want 12:20", mark, found, err)
	}
}
