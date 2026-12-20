package sqlproject

import (
	"path/filepath"
	"strings"
	"testing"

	stream "github.com/uhstray-io/stream"
	"github.com/uhstray-io/stream/plan"
)

// A pipeline reads an older version of another pipeline's table by the
// table's name, in each spelling, and table_changes takes the name as
// text. Each version is its own source.
func TestTimeTravelAcrossPipelines(t *testing.T) {
	dir := t.TempDir()
	ingest := filepath.Join(dir, "ingest", "t.sql")
	write(t, ingest, "CREATE OR REFRESH STREAMING TABLE orders AS SELECT * FROM STREAM read_files('landing/', format => 'json');\n")
	analytics := filepath.Join(dir, "analytics", "t.sql")
	write(t, analytics, `CREATE OR REFRESH MATERIALIZED VIEW old AS SELECT * FROM orders AT (VERSION => 1);
CREATE OR REFRESH MATERIALIZED VIEW old_full AS SELECT * FROM main.ingest.orders AT (VERSION => 1) AS o;
CREATE OR REFRESH MATERIALIZED VIEW tagged AS SELECT * FROM ingest.orders AT (TAG => 'release');
CREATE OR REFRESH MATERIALIZED VIEW changed AS SELECT * FROM table_changes('ingest.orders', 1, 3);
`)
	sqlProject, err := Load(Options{Root: dir, Storage: filepath.Join(dir, "lake")},
		[]Spec{{Name: "ingest", Files: []string{ingest}}, {Name: "analytics", Files: []string{analytics}}})
	if err != nil {
		t.Fatal(err)
	}
	pipelinePlan, err := sqlProject.Pipelines[1].Plan()
	if err != nil {
		t.Fatal(err)
	}
	feed := stream.FeedName(sqlProject.TableLocation("orders"))
	for name, source := range map[string]string{
		"old": feed + "_at_v1", "old_full": feed + "_at_v1", "tagged": feed + "_at_tag_release", "changed": feed + "_changes_1_3",
	} {
		if got := plan.Format(tableOf(t, pipelinePlan, name).Query); !strings.Contains(got, "source "+source) {
			t.Errorf("%s reads:\n%s\nwant the source %s", name, got, source)
		}
	}
}

// A table of the pipeline itself cannot be read at an older version: its
// location is the pipeline's own output.
func TestTimeTravelOfAnOwnTableIsRefused(t *testing.T) {
	dir := t.TempDir()
	sqlFile := filepath.Join(dir, "p", "t.sql")
	write(t, sqlFile, `CREATE OR REFRESH STREAMING TABLE raw AS SELECT * FROM STREAM read_files('landing/', format => 'json');
CREATE OR REFRESH MATERIALIZED VIEW old AS SELECT * FROM raw AT (VERSION => 1);
`)
	sqlProject, err := Load(Options{Root: dir, Storage: filepath.Join(dir, "lake")}, []Spec{{Name: "p", Files: []string{sqlFile}}})
	if err != nil {
		t.Fatal(err)
	}
	_, err = sqlProject.Pipelines[0].Plan()
	if err == nil || !strings.Contains(err.Error(), "raw is a table of this pipeline") {
		t.Fatalf("Plan() = %v, want an error that raw is the pipeline's own table", err)
	}
}
