package manual_test

import (
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/uhstray-io/stream"
	"github.com/uhstray-io/stream/engine"
	"github.com/uhstray-io/stream/inspect"
	"github.com/uhstray-io/stream/internal/crashfs"
	"github.com/uhstray-io/stream/source/manual"
	"github.com/uhstray-io/stream/table"
)

// These tests run read_manual through SQL and the engine: each call of run
// is a process that starts, catches up and ends.

type lake struct {
	test    *testing.T
	store   string // where the tables and checkpoints are
	landing string
}

func newLake(t *testing.T, store string) lake {
	t.Helper()
	landing := filepath.ToSlash(filepath.Join(t.TempDir(), "orders"))
	if err := os.MkdirAll(landing, 0o777); err != nil {
		t.Fatal(err)
	}
	return lake{test: t, store: store, landing: landing}
}

// land writes one file of orders.
func (here lake) land(name string, lines ...string) {
	here.test.Helper()
	if err := os.WriteFile(filepath.Join(here.landing, name), []byte(strings.Join(lines, "\n")+"\n"), 0o666); err != nil {
		here.test.Fatal(err)
	}
}

func (here lake) pipeline(sql string) *stream.Pipeline {
	pipeline := stream.NewPipeline("shop", stream.Storage(here.store))
	pipeline.SQLFile("shop.sql", strings.ReplaceAll(sql, "$ORDERS", "read_files('"+here.landing+"', format => 'json')"))
	return pipeline
}

// run runs a pipeline once and returns the events and the error.
func (here lake) run(sql string) ([]engine.Event, error) {
	here.test.Helper()
	var events []engine.Event
	runner := engine.New(engine.Checkpoints(here.store+"/_checkpoints"), engine.Retries(0), engine.Backoff(time.Millisecond, time.Millisecond),
		engine.Logger(slog.New(slog.NewTextHandler(io.Discard, nil))), engine.OnEvent(func(event engine.Event) { events = append(events, event) }))
	if err := runner.Add(here.pipeline(sql), engine.Triggered()); err != nil {
		return events, err
	}
	return events, runner.Run(here.test.Context())
}

func (here lake) mustRun(sql string) []engine.Event {
	here.test.Helper()
	events, err := here.run(sql)
	if err != nil {
		here.test.Fatal(err)
	}
	return events
}

// rows returns the contents of a table and its version.
func (here lake) rows(name string) ([]string, int64) {
	here.test.Helper()
	snapshot, err := table.Read(here.test.Context(), here.store+"/"+name)
	if err != nil {
		here.test.Fatal(err)
	}
	var lines []string
	for _, change := range snapshot.Rows {
		var cells []string
		for index := range snapshot.Schema.Len() {
			cells = append(cells, change.Row.Get(index).String())
		}
		line := strings.Join(cells, "|")
		if change.Weight != 1 {
			line += fmt.Sprintf(" x%d", change.Weight)
		}
		lines = append(lines, line)
	}
	slices.Sort(lines)
	return lines, snapshot.Version
}

func (here lake) check(name string, want ...string) {
	here.test.Helper()
	if got, _ := here.rows(name); !slices.Equal(got, want) {
		here.test.Errorf("%s holds %q, want %q", name, got, want)
	}
}

const countries = "code,name\nUS,United States\nFR,France"

// joined is the countries on their own, and the orders with the name of
// their country as a view and as a streaming table.
func joined(csv string) string {
	return `
CREATE OR REFRESH STREAMING TABLE countries AS SELECT * FROM STREAM read_manual('` + csv + `');
CREATE OR REFRESH MATERIALIZED VIEW named AS
SELECT orders.id, places.name
FROM $ORDERS AS orders
JOIN read_manual('` + csv + `') AS places ON orders.country = places.code;
CREATE OR REFRESH STREAMING TABLE streamed AS
SELECT orders.id, places.name
FROM STREAM $ORDERS AS orders
JOIN STREAM read_manual('` + csv + `') AS places ON orders.country = places.code;`
}

func TestJoinAcrossRestarts(t *testing.T) {
	here := newLake(t, t.TempDir())
	here.land("1.jsonl", `{"id":1,"country":"US"}`, `{"id":2,"country":"DE"}`)
	here.mustRun(joined(countries))
	here.check("countries", "FR|France", "US|United States")
	here.check("named", "1|United States")
	here.check("streamed", "1|United States")

	// Nothing new: no version is written.
	_, before := here.rows("countries")
	here.mustRun(joined(countries))
	if _, after := here.rows("countries"); after != before {
		t.Errorf("a restart with nothing new took countries from version %d to %d", before, after)
	}

	// New orders find the rows of the first run.
	here.land("2.jsonl", `{"id":3,"country":"FR"}`)
	here.mustRun(joined(countries))
	here.check("named", "1|United States", "3|France")
	here.check("streamed", "1|United States", "3|France")

	// The same rows written another way are not an edit.
	events := here.mustRun(joined("\n\"code\",name\r\nUS,\"United States\"\nFR,France\n"))
	if reason := recomputeReason(events, "named"); reason != "" {
		t.Errorf("named was recomputed: %s", reason)
	}
	here.check("countries", "FR|France", "US|United States")
}

// recomputeReason returns why a table was recomputed, or "".
func recomputeReason(events []engine.Event, name string) string {
	for _, event := range events {
		if event.Type == engine.EventTableDecision && event.Table == name && event.Decision == engine.DecisionRecompute {
			return event.Message
		}
	}
	return ""
}

func TestEditReplacesTheRows(t *testing.T) {
	here := newLake(t, t.TempDir())
	here.land("1.jsonl", `{"id":1,"country":"US"}`, `{"id":2,"country":"DE"}`, `{"id":3,"country":"FR"}`)
	here.mustRun(joined(countries))

	// One row changes, one goes and one comes, with a new order beside it.
	here.land("2.jsonl", `{"id":4,"country":"US"}`)
	edited := "code,name\nUS,USA\nDE,Germany"
	events := here.mustRun(joined(edited))
	if reason := recomputeReason(events, "named"); reason == "" {
		t.Error("the edit did not recompute named")
	}
	here.check("countries", "DE|Germany", "US|USA")
	here.check("named", "1|USA", "2|Germany", "4|USA")
	here.check("streamed", "1|USA", "2|Germany", "4|USA")

	here.mustRun(joined(edited))
	here.check("countries", "DE|Germany", "US|USA")

	// Back to the first rows, and a column more.
	here.mustRun(joined(countries))
	here.check("countries", "FR|France", "US|United States")
	here.mustRun(joined("code,name,size\nUS,USA,3"))
	here.check("countries", "US|USA|3")
	here.check("named", "1|USA", "4|USA")
	here.check("streamed", "1|USA", "4|USA")
}

// Two calls in one query are two sources, also with the same rows, and a
// CTE read twice is one.
func TestSeveralCalls(t *testing.T) {
	here := newLake(t, t.TempDir())
	const sql = `
CREATE OR REFRESH MATERIALIZED VIEW twice AS
SELECT one.code, two.name FROM read_manual('code,name
US,x') AS one JOIN read_manual('code,name
US,x') AS two ON one.code = two.code;
CREATE OR REFRESH MATERIALIZED VIEW shared AS
WITH places AS (SELECT * FROM read_manual('code,parent
US,
CA,US'))
SELECT child.code AS child, up.code AS parent FROM places AS child JOIN places AS up ON child.parent = up.code;
CREATE OR REFRESH MATERIALIZED VIEW counted AS
SELECT count(*) AS total FROM read_manual('code
US
FR') WHERE code <> 'FR';`
	for range 2 {
		here.mustRun(sql)
		here.check("twice", "US|x")
		here.check("shared", "CA|US")
		here.check("counted", "1")
	}
}

// A lookup table can start with its header alone.
func TestHeaderOnlyThenRows(t *testing.T) {
	here := newLake(t, t.TempDir())
	here.land("1.jsonl", `{"id":1,"country":"US"}`)
	here.mustRun(joined("code,name"))
	here.check("named")
	here.check("streamed")
	here.mustRun(joined(countries))
	here.check("named", "1|United States")
	here.check("streamed", "1|United States")
}

// A table that keeps its stored rows over a new definition cannot take an
// edit. It would hold the edited rows beside the old ones, so the epoch
// fails and nothing is written, and undoing the edit lets it go on.
func TestEditUnderNewDataOnly(t *testing.T) {
	here := newLake(t, t.TempDir())
	keeps := func(csv, policy string) string {
		return "CREATE OR REFRESH STREAMING TABLE countries " + policy + " AS SELECT * FROM STREAM read_manual('" + csv + "');"
	}
	const policy = "TBLPROPERTIES ('refresh_policy' = 'new_data_only')"
	here.mustRun(keeps(countries, policy))

	_, err := here.run(keeps("code,name\nUS,USA", policy))
	if !errors.Is(err, manual.ErrRowsChanged) {
		t.Fatalf("error %v, want the edit refused", err)
	}
	here.check("countries", "FR|France", "US|United States")

	here.mustRun(keeps(countries, policy))
	here.check("countries", "FR|France", "US|United States")
	here.mustRun(keeps("code,name\nUS,USA", ""))
	here.check("countries", "US|USA")
}

// Another table of the pipeline may keep its stored rows while this one is
// edited. Only when both get a new definition at once is the edit refused:
// the engine then reads the history and the new data apart. The same two
// edits one after the other go through.
func TestEditBesideNewDataOnly(t *testing.T) {
	here := newLake(t, t.TempDir())
	here.land("1.jsonl", `{"id":1,"country":"US"}`)
	both := func(csv, filter string) string {
		return "CREATE OR REFRESH STREAMING TABLE countries AS SELECT * FROM STREAM read_manual('" + csv + "');\n" +
			"CREATE OR REFRESH STREAMING TABLE kept TBLPROPERTIES ('refresh_policy' = 'new_data_only') AS " +
			"SELECT id FROM STREAM $ORDERS WHERE " + filter + ";"
	}
	const edited = "code,name\nUS,USA"
	here.mustRun(both(countries, "id > 0"))

	_, err := here.run(both(edited, "id > 1"))
	if !errors.Is(err, manual.ErrRowsChanged) {
		t.Fatalf("error %v, want the edit refused", err)
	}
	here.check("countries", "FR|France", "US|United States")
	here.check("kept", "1")

	here.mustRun(both(edited, "id > 0"))
	here.check("countries", "US|USA")
	here.mustRun(both(edited, "id > 1"))
	here.check("countries", "US|USA")
	here.check("kept", "1")
}

// A crash at any write of the first run, or of the run after an edit, and
// then a start with the rows it had or with other ones: the tables always
// hold the rows of the definition that ran last, each once.
func TestCrashAndEdit(t *testing.T) {
	texts := []string{countries, "code,name\nUS,USA\nDE,Germany", "code,name\nFR,France\nDE,Germany"}
	want := []map[string][]string{
		{"countries": {"FR|France", "US|United States"}, "named": {"1|United States"}, "streamed": {"1|United States"}},
		{"countries": {"DE|Germany", "US|USA"}, "named": {"1|USA", "2|Germany"}, "streamed": {"1|USA", "2|Germany"}},
		{"countries": {"DE|Germany", "FR|France"}, "named": {"2|Germany"}, "streamed": {"2|Germany"}},
	}
	store := crashfs.New()
	defer store.Forget()
	here := newLake(t, store.URL("lake"))
	here.land("1.jsonl", `{"id":1,"country":"US"}`, `{"id":2,"country":"DE"}`)

	starts := []int{0}
	for crashed := range 2 {
		here.mustRun(joined(texts[crashed]))
		starts = append(starts, store.Len())
	}
	tried := 0
	for crashed := range 2 {
		for count := starts[crashed]; count <= starts[crashed+1]; count++ {
			for _, model := range []crashfs.Model{crashfs.Kill, crashfs.PowerLoss} {
				for next, csv := range texts {
					image := store.Image(count, model, false)
					putBack := image.InPlaceOf(store)
					if _, err := here.run(joined(csv)); err != nil {
						t.Fatalf("crash after write %d of run %d (%v), then rows %d: %v", count-starts[crashed], crashed, model, next, err)
					}
					for _, name := range slices.Sorted(maps.Keys(want[next])) {
						if got, _ := here.rows(name); !slices.Equal(got, want[next][name]) {
							t.Errorf("crash after write %d of run %d (%v), then rows %d: %s holds %q, want %q",
								count-starts[crashed], crashed, model, next, name, got, want[next][name])
						}
					}
					putBack()
					image.Forget()
					tried++
				}
			}
		}
	}
	t.Logf("%d crashes", tried)
}

// A preview reads the rows and writes nothing.
func TestPreview(t *testing.T) {
	here := newLake(t, filepath.Join(t.TempDir(), "lake"))
	here.land("1.jsonl", `{"id":1,"country":"US"}`)
	logical, err := here.pipeline(joined(countries)).Plan()
	if err != nil {
		t.Fatal(err)
	}
	report, err := inspect.Preview(t.Context(), logical, inspect.Options{Focus: -1})
	if err != nil {
		t.Fatal(err)
	}
	for _, read := range report.Sources {
		if strings.HasSuffix(read.Name, "_manual") && (read.Rows != 2 || read.Truncated || read.Error != "") {
			t.Errorf("%s: %+v", read.Name, read)
		}
	}
	if step := report.Step(report.Focus); step == nil || step.Table != "streamed" || step.RowsOut != 1 {
		t.Errorf("the last step is %+v, want streamed with one row", step)
	}

	small, err := inspect.Preview(t.Context(), logical, inspect.Options{Focus: -1, Budget: inspect.Budget{Rows: 1, Bytes: 1 << 20, Sample: 10, Focus: 10}})
	if err != nil {
		t.Fatal(err)
	}
	for _, read := range small.Sources {
		if strings.HasSuffix(read.Name, "_manual") && (read.Rows != 1 || !read.Truncated) {
			t.Errorf("with a budget of one row, %s: %+v", read.Name, read)
		}
	}
	if _, err := os.Stat(here.store); !os.IsNotExist(err) {
		t.Errorf("the preview made %s: %v", here.store, err)
	}
}
