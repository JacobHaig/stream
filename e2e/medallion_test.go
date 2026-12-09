package e2e

import (
	"io"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/uhstray-io/stream/engine"
	"github.com/uhstray-io/stream/internal/scenario/pageviews"
	"github.com/uhstray-io/stream/table"
)

// These tests run the medallion scenario of internal/scenario/pageviews day
// by day.

// TestMedallionDays runs the Go version on a local folder and on a fake S3
// server. After each day every table must equal the expected rows, and each
// table's decision must be the expected one.
func TestMedallionDays(t *testing.T) {
	forEachBackend(t, func(t *testing.T, root string) {
		layout := pageviews.Layout{Root: root}
		for i, day := range pageviews.Days {
			status := runDay(t, layout, pageviews.GoVersion{}, day)
			checkMedallionTables(t, layout, i)
			checkDecisions(t, status, medallionDecisions[i], day.Number)
		}
	})
}

// TestMedallionRecomputeWritesOnlyTheDifference checks day 3: the edited
// silver table is recomputed, and only the two rows that differ are written.
func TestMedallionRecomputeWritesOnlyTheDifference(t *testing.T) {
	layout := pageviews.Layout{Root: t.TempDir()}
	for _, day := range pageviews.Days[:2] {
		runDay(t, layout, pageviews.GoVersion{}, day)
	}
	versionsBefore := medallionVersions(t, layout)

	runDay(t, layout, pageviews.GoVersion{}, pageviews.Days[2])

	// The recompute epoch wrote two removals to page_views (the "/health"
	// views) out of four recomputed rows, and nothing to the tables whose
	// rows did not change.
	committed := lastCommit(t, layout)
	if committed.Cause != "recompute" {
		t.Errorf("day 3 epoch cause %q, want recompute", committed.Cause)
	}
	for _, te := range committed.Tables {
		if te.Name == "page_views" && (te.Rows != 2 || te.Removed != 2 || te.Added != 0 || te.RowsComputed != 4) {
			t.Errorf("page_views: wrote %d changes (+%d -%d) of %d recomputed rows; want 2 (+0 -2) of 4",
				te.Rows, te.Added, te.Removed, te.RowsComputed)
		}
	}
	versionsAfter := medallionVersions(t, layout)
	for _, name := range []string{"page_views_raw", "page_views_slim", "users"} {
		if versionsAfter[name] != versionsBefore[name] {
			t.Errorf("%s: version %d -> %d, want no new version", name, versionsBefore[name], versionsAfter[name])
		}
	}
	checkMedallionTables(t, layout, 2)
}

// TestMedallionGoAndSQLAgree runs the Go and the SQL version side by side.
// After every day, all tables must be the same in both, and equal the
// expected rows.
func TestMedallionGoAndSQLAgree(t *testing.T) {
	goLayout := pageviews.Layout{Root: t.TempDir()}
	sqlLayout := pageviews.Layout{Root: t.TempDir()}

	// The .sql files of the SQL version, in internal/scenario/pageviews/sql.
	sqlDir, err := filepath.Abs("../internal/scenario/pageviews/sql")
	must(t, err)
	sqlVersion := pageviews.SQLVersion{Files: os.DirFS(sqlDir)}

	// The .sql files name the landing folders relative to the working
	// folder (as the stream command line tool does), so work in the SQL
	// version's folder. The Go version uses absolute paths.
	t.Chdir(sqlLayout.Root)

	for i, day := range pageviews.Days {
		runDay(t, goLayout, pageviews.GoVersion{}, day)
		runDay(t, sqlLayout, sqlVersion, day)
		for _, name := range pageviews.Tables {
			goRows := tableRows(t, goLayout.Table(name))
			sqlRows := tableRows(t, sqlLayout.Table(name))
			if !slices.Equal(goRows, sqlRows) {
				t.Errorf("day %d: %s differs\n  Go: %v\n SQL: %v", day.Number, name, goRows, sqlRows)
			}
		}
		checkMedallionTables(t, sqlLayout, i)
	}
}

// TestMedallionRestart runs the pipeline again after day 4 with no new files
// and no edit. Nothing is processed and no table changes.
func TestMedallionRestart(t *testing.T) {
	layout := pageviews.Layout{Root: t.TempDir()}
	for _, day := range pageviews.Days {
		runDay(t, layout, pageviews.GoVersion{}, day)
	}
	versionsBefore := medallionVersions(t, layout)

	again := pageviews.Day{Number: 5, Title: "nothing new", SilverSkipsHealthChecks: true}
	status := runDay(t, layout, pageviews.GoVersion{}, again)

	if status.Epochs != 0 || status.Rows != 0 {
		t.Errorf("restart: %d epochs and %d rows, want 0 and 0", status.Epochs, status.Rows)
	}
	checkDecisions(t, status, medallionDecisions[3], again.Number)
	if versionsAfter := medallionVersions(t, layout); !maps.Equal(versionsAfter, versionsBefore) {
		t.Errorf("table versions changed on restart:\n got: %v\nwant: %v", versionsAfter, versionsBefore)
	}
	checkMedallionTables(t, layout, 3)
}

// runDay runs one day of the example, without printing.
func runDay(t *testing.T, layout pageviews.Layout, version pageviews.Version, day pageviews.Day) engine.Status {
	t.Helper()
	status, err := pageviews.RunDay(t.Context(), io.Discard, layout, version, day, testLogger(t))
	if err != nil {
		t.Fatalf("day %d: %v", day.Number, err)
	}
	if status.State != engine.StateCompleted {
		t.Fatalf("day %d: state %s, want %s (%v)", day.Number, status.State, engine.StateCompleted, status.LastError)
	}
	return status
}

// checkMedallionTables compares all six tables with the expected rows after
// day index i (0 is day 1).
func checkMedallionTables(t *testing.T, layout pageviews.Layout, i int) {
	t.Helper()
	for _, name := range pageviews.Tables {
		checkRows(t, name, layout.Table(name), medallionAfterDay[i][name])
	}
}

// checkDecisions compares the engine's decision for each table with want.
func checkDecisions(t *testing.T, status engine.Status, want map[string]string, day int) {
	t.Helper()
	got := map[string]string{}
	for _, ts := range status.Tables {
		got[ts.Name] = string(ts.Decision)
	}
	if !maps.Equal(got, want) {
		t.Errorf("day %d decisions:\n got: %v\nwant: %v", day, got, want)
	}
}

// medallionVersions returns the latest version of every table.
func medallionVersions(t *testing.T, layout pageviews.Layout) map[string]int64 {
	t.Helper()
	versions := map[string]int64{}
	for _, name := range pageviews.Tables {
		v, err := table.LatestVersion(t.Context(), layout.Table(name))
		must(t, err)
		versions[name] = v
	}
	return versions
}

// lastCommit returns the last epoch_committed event of the pipeline.
func lastCommit(t *testing.T, layout pageviews.Layout) engine.Event {
	t.Helper()
	events, err := engine.ReadEvents(t.Context(), layout.Checkpoints(), "medallion")
	must(t, err)
	for i := len(events) - 1; i >= 0; i-- {
		if events[i].Type == engine.EventEpochCommitted {
			return events[i]
		}
	}
	t.Fatal("no committed epoch")
	return engine.Event{}
}
