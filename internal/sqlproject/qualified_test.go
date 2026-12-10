package sqlproject

import (
	"path/filepath"
	"strings"
	"testing"

	stream "github.com/uhstray-io/stream"
	"github.com/uhstray-io/stream/plan"
)

// A pipeline may read another pipeline's table by its plain name, by
// schema.table, or by catalog.schema.table, and it reads the same feed
// each way: one source, read once.
func TestQualifiedNamesAcrossPipelines(t *testing.T) {
	dir := t.TempDir()
	ingest := filepath.Join(dir, "ingest", "t.sql")
	write(t, ingest, "CREATE OR REFRESH STREAMING TABLE orders AS SELECT * FROM STREAM read_files('landing/', format => 'json');\n")
	analytics := filepath.Join(dir, "analytics", "t.sql")
	write(t, analytics, `CREATE OR REFRESH MATERIALIZED VIEW by_plain AS SELECT count(*) AS n FROM orders;
CREATE OR REFRESH MATERIALIZED VIEW by_schema AS SELECT count(*) AS n FROM ingest.orders;
CREATE OR REFRESH MATERIALIZED VIEW by_full AS SELECT count(*) AS n FROM main.ingest.orders;
CREATE OR REFRESH MATERIALIZED VIEW by_own AS SELECT n FROM main.analytics.by_plain;
`)
	pr, err := Load(Options{Root: dir, Storage: filepath.Join(dir, "lake")},
		[]Spec{{Name: "ingest", Files: []string{ingest}}, {Name: "analytics", Files: []string{analytics}}})
	if err != nil {
		t.Fatal(err)
	}
	pl, err := pr.Pipelines[1].Plan()
	if err != nil {
		t.Fatal(err)
	}
	// Every spelling reads the same source. The compiler keys sources by
	// name, so one name means one reader and one set of offsets.
	feed := stream.FeedName(pr.TableLocation("orders"))
	for _, name := range []string{"by_plain", "by_schema", "by_full"} {
		got := plan.Format(tableOf(t, pl, name).Query)
		if !strings.Contains(got, "source "+feed) {
			t.Errorf("%s reads:\n%s\nwant the feed %s", name, got, feed)
		}
	}
	// A table of the pipeline itself, named in full.
	if got := plan.Format(tableOf(t, pl, "by_own").Query); !strings.Contains(got, "scan by_plain") {
		t.Errorf("by_own reads:\n%s\nwant a scan of by_plain", got)
	}
}

// A qualified name that names no table is an error that says so.
func TestUnknownQualifiedName(t *testing.T) {
	dir := t.TempDir()
	f := filepath.Join(dir, "p", "t.sql")
	write(t, f, "CREATE OR REFRESH MATERIALIZED VIEW v AS SELECT * FROM main.other.orders;\n")
	pr, err := Load(Options{Root: dir, Storage: filepath.Join(dir, "lake")}, []Spec{{Name: "p", Files: []string{f}}})
	if err != nil {
		t.Fatal(err)
	}
	_, err = pr.Pipelines[0].Plan()
	if err == nil || !strings.Contains(err.Error(), "unknown table main.other.orders") {
		t.Fatalf("Plan() = %v, want an error naming the table", err)
	}
}
