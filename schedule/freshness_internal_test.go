package schedule

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	stream "github.com/uhstray-io/stream"
	"github.com/uhstray-io/stream/engine"
	"github.com/uhstray-io/stream/freshness"
	"github.com/uhstray-io/stream/notify"
	"github.com/uhstray-io/stream/observe"
)

// fakeClock is the clock the freshness tests read. They move it
// themselves, so nothing waits and the result does not depend on how fast
// the machine is.
type fakeClock struct {
	guard sync.Mutex
	now   time.Time
}

func newFakeClock() *fakeClock { return &fakeClock{now: time.Now()} }

func (fake *fakeClock) Now() time.Time {
	fake.guard.Lock()
	defer fake.guard.Unlock()
	return fake.now
}

func (fake *fakeClock) Add(step time.Duration) {
	fake.guard.Lock()
	defer fake.guard.Unlock()
	fake.now = fake.now.Add(step)
}

// freshLake is a landing folder with table storage and checkpoints.
type freshLake struct {
	landing, storage, checkpoints string
	files                         int
}

func newFreshLake(t *testing.T) *freshLake {
	dir := t.TempDir()
	lake := &freshLake{landing: filepath.Join(dir, "landing"), storage: filepath.Join(dir, "lake"),
		checkpoints: filepath.Join(dir, "ckpt")}
	for _, folder := range []string{lake.landing, lake.storage, lake.checkpoints} {
		if err := os.MkdirAll(folder, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	return lake
}

// drop writes one JSON Lines file into the landing folder.
func (lake *freshLake) drop(t *testing.T) {
	t.Helper()
	lake.files++
	name := fmt.Sprintf("part-%03d.json", lake.files)
	temp := filepath.Join(lake.landing, "."+name)
	if err := os.WriteFile(temp, []byte(`{"user_id": 1, "page": "a"}`+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(temp, filepath.Join(lake.landing, name)); err != nil {
		t.Fatal(err)
	}
}

func (lake *freshLake) ingest() *stream.Pipeline {
	pipeline := stream.NewPipeline("ingest", stream.Storage(lake.storage))
	raw := pipeline.ReadFiles("view_files", lake.landing+"/", stream.JSON)
	pipeline.StreamingTable("views", raw)
	return pipeline
}

func quietLogger() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

// freshFixture is a service with one declared pipeline and a checker the
// test drives itself, one pass at a time. The service is not run, so the
// only measurements are the ones the test asks for.
type freshFixture struct {
	test    *testing.T
	lake    *freshLake
	service *Service
	clock   *fakeClock
	checker *freshChecker
}

func newFreshFixture(t *testing.T, lake *freshLake, declaration freshness.Declaration, opts ...Option) *freshFixture {
	t.Helper()
	clock := newFakeClock()
	metrics := observe.NewMetrics()
	recorder := observe.NewRecorder(observe.WithMetrics(metrics), observe.Logger(quietLogger()))
	opts = append([]Option{Checkpoints(lake.checkpoints), Logger(quietLogger()), Clock(clock.Now)}, opts...)
	service := New(recorder, metrics, opts...)
	if err := service.Add(t.Context(), lake.ingest(), Manual(), Freshness(declaration)); err != nil {
		t.Fatal(err)
	}
	return &freshFixture{test: t, lake: lake, service: service, clock: clock, checker: service.newFreshChecker()}
}

// check runs one pass of the checker.
func (fixture *freshFixture) check() {
	fixture.test.Helper()
	if fixture.checker == nil {
		fixture.test.Fatal("no checker: the pipeline declared no bound")
	}
	fixture.checker.checkOnce(fixture.test.Context())
}

// events returns the freshness events recorded so far, oldest first.
func (fixture *freshFixture) events() []string {
	var out []string
	for _, event := range fixture.service.rec.Events(observe.EventFilter{Pipeline: "ingest"}) {
		if strings.HasPrefix(event.Type, "freshness_") {
			out = append(out, event.Type)
		}
	}
	return out
}

func (fixture *freshFixture) level() freshness.Level {
	return fixture.checker.tables[0].tracker.Level()
}

func (fixture *freshFixture) age() time.Duration {
	return fixture.checker.tables[0].tracker.Age()
}

func (fixture *freshFixture) cause() string {
	return fixture.checker.tables[0].tracker.Cause()
}

// bound is the declaration most of these tests use.
func bound() freshness.Declaration {
	return freshness.Declaration{WarnAfter: 2 * time.Minute, ErrorAfter: 5 * time.Minute}
}

// TestCheckerBreachesAndRecoversExactlyOnce is issue 7 section 5: a table
// whose oldest waiting input passes error_after emits exactly one
// freshness_breach, and exactly one freshness_recovered when a commit
// clears it.
func TestCheckerBreachesAndRecoversExactlyOnce(t *testing.T) {
	lake := newFreshLake(t)
	lake.drop(t)
	fixture := newFreshFixture(t, lake, bound())

	fixture.check() // the first pass adopts the level and says nothing
	if got := fixture.events(); len(got) != 0 {
		t.Fatalf("the first pass must report nothing, got %v", got)
	}
	fixture.clock.Add(3 * time.Minute)
	fixture.check()
	if got := fixture.events(); len(got) != 1 || got[0] != "freshness_warn" {
		t.Fatalf("want one warning, got %v", got)
	}
	fixture.clock.Add(3 * time.Minute)
	fixture.check()
	if got := fixture.events(); len(got) != 2 || got[1] != "freshness_breach" {
		t.Fatalf("want one breach after the warning, got %v", got)
	}
	// The breach lasts: nothing more is said while it does.
	for i := 0; i < 5; i++ {
		fixture.clock.Add(time.Minute)
		fixture.check()
	}
	if got := fixture.events(); len(got) != 2 {
		t.Fatalf("a breach that lasts says it once, got %v", got)
	}
	// The input is read: the backlog clears, so the table recovers.
	readTheLanding(t, lake)
	fixture.clock.Add(time.Minute)
	fixture.check()
	if got := fixture.events(); len(got) != 3 || got[2] != "freshness_recovered" {
		t.Fatalf("want exactly one recovery, got %v", got)
	}
	if fixture.level() != freshness.Fresh {
		t.Fatalf("level = %q, want ok", fixture.level())
	}
}

// readTheLanding runs the pipeline once, so that its offsets move past
// every file now in the landing folder.
func readTheLanding(t *testing.T, lake *freshLake) {
	t.Helper()
	eng := engine.New(engine.Checkpoints(lake.checkpoints), engine.Logger(quietLogger()))
	if err := eng.Add(lake.ingest(), engine.Triggered()); err != nil {
		t.Fatal(err)
	}
	if _, err := eng.RunPipeline(t.Context(), "ingest", engine.RunOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := eng.Stop(t.Context()); err != nil {
		t.Fatal(err)
	}
}

// TestCheckerIgnoresAQuietSource is issue 7 section 5: a quiet source with
// no waiting input never breaches on backlog age, however long ago the
// last commit was.
func TestCheckerIgnoresAQuietSource(t *testing.T) {
	lake := newFreshLake(t)
	fixture := newFreshFixture(t, lake, bound())
	fixture.check()
	for i := 0; i < 20; i++ {
		fixture.clock.Add(time.Hour)
		fixture.check()
	}
	if got := fixture.events(); len(got) != 0 {
		t.Fatalf("a quiet source must not breach on backlog age, got %v", got)
	}
	if fixture.age() != 0 {
		t.Fatalf("age = %s, want 0 while nothing waits", fixture.age())
	}
}

// TestCheckerWillNotCallUndatableInputFresh: a source that can count what
// waits but cannot say when it landed leaves the lag unmeasured, not zero.
//
// Backlog reports the zero time both when nothing waits and when the store
// gives no modification times, and the count is what tells those apart. If
// the checker read the zero time alone it would see "nothing waits" and
// declare the table current, which would clear a breach on a source whose
// input is in fact piling up. An unmeasured lag has to stay unmeasured: an
// Unknown reading leaves the level where it was.
func TestCheckerWillNotCallUndatableInputFresh(t *testing.T) {
	lake := newFreshLake(t)
	lake.drop(t)
	fixture := newFreshFixture(t, lake, bound())

	// Breach first, on input that can be dated, so there is a level to
	// lose: this test is about keeping it, not about reaching it.
	fixture.check()
	fixture.clock.Add(10 * time.Minute)
	fixture.check()
	breached := fixture.level()
	if got := fixture.events(); len(got) == 0 || got[len(got)-1] != "freshness_breach" {
		t.Fatalf("setup: the backlog must breach first, got %v", got)
	}

	// Now the same input can still be counted, but no longer dated.
	for _, source := range fixture.checker.tables[0].sources {
		source.Backlog = func(context.Context, []byte) (int, int64, time.Time, error) {
			return 3, 300, time.Time{}, nil
		}
	}
	fixture.clock.Add(10 * time.Minute)
	fixture.check()

	if level := fixture.level(); level != breached {
		t.Errorf("level = %s after the source stopped dating its backlog, want it held at %s", level, breached)
	}
	if got := fixture.events(); got[len(got)-1] == "freshness_recovered" {
		t.Errorf("input that cannot be dated must not count as recovered, got %v", got)
	}

	// An empty source is the opposite case and must still read as
	// current, or nothing would ever recover.
	for _, source := range fixture.checker.tables[0].sources {
		source.Backlog = func(context.Context, []byte) (int, int64, time.Time, error) {
			return 0, 0, time.Time{}, nil
		}
	}
	fixture.clock.Add(10 * time.Minute)
	fixture.check()
	if fixture.age() != 0 {
		t.Errorf("age = %s once nothing waits, want 0", fixture.age())
	}
}

// twoSources gives the fixture's table two sources in place of its own.
// The first dates its waiting input and the second only counts it, and the
// test sets what each one has waiting. A count of zero is an empty source.
type twoSources struct {
	datedCount     int
	landed         time.Time
	undatableCount int
}

func (fixture *freshFixture) readTwoSources() *twoSources {
	waiting := &twoSources{}
	table := fixture.checker.tables[0]
	table.sources = []*observe.SourceInfo{
		{Name: "dated", Backlog: func(context.Context, []byte) (int, int64, time.Time, error) {
			if waiting.datedCount == 0 {
				return 0, 0, time.Time{}, nil
			}
			return waiting.datedCount, 100, waiting.landed, nil
		}},
		{Name: "undatable", Backlog: func(context.Context, []byte) (int, int64, time.Time, error) {
			return waiting.undatableCount, 100, time.Time{}, nil
		}},
	}
	table.chain = map[string]string{"dated": "views <- source:dated", "undatable": "views <- source:undatable"}
	return waiting
}

// TestCheckerHoldsABreachWhileOneSourceCannotDateItsInput: when one source
// dates its waiting input and another only counts it, the dated age is the
// least the lag can be. A small one does not show that the table caught up,
// so the breach stays open until the input that cannot be dated is read.
func TestCheckerHoldsABreachWhileOneSourceCannotDateItsInput(t *testing.T) {
	fixture := newFreshFixture(t, newFreshLake(t), bound())
	waiting := fixture.readTwoSources()
	waiting.datedCount, waiting.landed = 1, fixture.clock.Now()
	fixture.check()
	fixture.clock.Add(10 * time.Minute)
	fixture.check()
	if got := fixture.events(); len(got) != 1 || got[0] != "freshness_breach" {
		t.Fatalf("setup: want one breach, got %v", got)
	}

	// The old input is read. What waits now is recent in one source and
	// of unknown age in the other.
	waiting.landed, waiting.undatableCount = fixture.clock.Now(), 3
	fixture.clock.Add(10 * time.Second)
	fixture.check()
	if level := fixture.level(); level != freshness.Breach {
		t.Errorf("level = %s while input of unknown age waits, want breach", level)
	}
	if got := fixture.events(); len(got) != 1 {
		t.Errorf("a breach that is still open must report nothing more, got %v", got)
	}

	// The input that could not be dated is read, so the dated age is the
	// whole lag again and the table recovers.
	waiting.undatableCount = 0
	fixture.clock.Add(10 * time.Second)
	fixture.check()
	if level := fixture.level(); level != freshness.Fresh {
		t.Errorf("level = %s once the undatable input is read, want ok", level)
	}
	if got := fixture.events(); len(got) != 2 || got[1] != "freshness_recovered" {
		t.Errorf("want exactly one recovery after the breach, got %v", got)
	}
}

// TestCheckerBreachesOnTheDatedAgeAlone: the dated age is the least the lag
// can be, so once it passes the bound the table is in breach whatever the
// other source holds.
func TestCheckerBreachesOnTheDatedAgeAlone(t *testing.T) {
	fixture := newFreshFixture(t, newFreshLake(t), bound())
	waiting := fixture.readTwoSources()
	waiting.datedCount, waiting.landed, waiting.undatableCount = 1, fixture.clock.Now(), 3
	fixture.check()
	fixture.clock.Add(10 * time.Minute)
	fixture.check()
	if got := fixture.events(); len(got) != 1 || got[0] != "freshness_breach" {
		t.Fatalf("want one breach on the dated age, got %v", got)
	}
	if cause := fixture.cause(); !strings.Contains(cause, "source:dated") {
		t.Errorf("cause = %q, want the source whose input was dated", cause)
	}
}

// TestCheckerHoldsABreachWhileASourceCannotBeListed: a source that cannot be
// listed is aged from the table's last commit, and another source can keep
// the table committing. The age is then small however long input has waited
// in the source nobody can see, so it must not close an open breach. Once
// the source can be listed again and holds nothing, the table recovers.
func TestCheckerHoldsABreachWhileASourceCannotBeListed(t *testing.T) {
	lake := newFreshLake(t)
	fixture := newFreshFixture(t, lake, bound())
	table := fixture.checker.tables[0]
	landed := fixture.clock.Now().Add(-10 * time.Minute)
	waitingCount, listError := 0, error(nil)
	// The table's own landing folder is the source that keeps it
	// committing; this one joins it.
	table.sources = append(table.sources, &observe.SourceInfo{Name: "blocked",
		Backlog: func(context.Context, []byte) (int, int64, time.Time, error) {
			if listError != nil || waitingCount == 0 {
				return 0, 0, time.Time{}, listError
			}
			return waitingCount, 100, landed, nil
		}})
	table.chain["blocked"] = "views <- source:blocked"

	fixture.check()
	waitingCount = 1
	fixture.check()
	if got := fixture.events(); len(got) != 1 || got[0] != "freshness_breach" {
		t.Fatalf("setup: want one breach, got %v", got)
	}

	// The late source can no longer be listed, and the table commits what
	// the other one brings.
	listError = errors.New("access denied")
	for i := 0; i < 2; i++ {
		lake.drop(t)
		readTheLanding(t, lake)
		if _, committed := fixture.checker.lastCommit(t.Context(), table); !committed {
			t.Fatal("setup: the table must have committed")
		}
		fixture.check()
		if level := fixture.level(); level != freshness.Breach {
			t.Errorf("level = %s while a source cannot be listed, want breach", level)
		}
	}
	if got := fixture.events(); len(got) != 1 {
		t.Errorf("a breach that is still open must report nothing more, got %v", got)
	}

	waitingCount, listError = 0, nil
	fixture.check()
	if level := fixture.level(); level != freshness.Fresh {
		t.Errorf("level = %s once the source is listed and empty, want ok", level)
	}
	if got := fixture.events(); len(got) != 2 || got[1] != "freshness_recovered" {
		t.Errorf("want exactly one recovery after the breach, got %v", got)
	}
}

// TestCheckerBreachesWhileAPipelineIsPaused is issue 7 section 5: the
// checker runs on its own timer, so a paused pipeline still breaches. No
// update has to run.
func TestCheckerBreachesWhileAPipelineIsPaused(t *testing.T) {
	lake := newFreshLake(t)
	lake.drop(t)
	fixture := newFreshFixture(t, lake, bound())
	fixture.service.mu.Lock()
	fixture.service.byName["ingest"].paused = true
	fixture.service.mu.Unlock()

	fixture.check()
	fixture.clock.Add(10 * time.Minute)
	fixture.check()
	if got := fixture.events(); len(got) == 0 || got[len(got)-1] != "freshness_breach" {
		t.Fatalf("a paused pipeline must still breach, got %v", got)
	}
}

// TestCheckerBreachesWhenASourceCannotBeListed is issue 7 section 5: a
// source that stops being listed still breaches once its bound passes,
// and the breach names it.
func TestCheckerBreachesWhenASourceCannotBeListed(t *testing.T) {
	lake := newFreshLake(t)
	lake.drop(t)
	fixture := newFreshFixture(t, lake, bound())
	fixture.check()
	// A file in place of the folder: listing it fails.
	if err := os.RemoveAll(lake.landing); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(lake.landing, []byte("not a folder"), 0o644); err != nil {
		t.Fatal(err)
	}
	fixture.check() // records when the source first could not be read
	fixture.clock.Add(10 * time.Minute)
	fixture.check()
	if got := fixture.events(); len(got) == 0 || got[len(got)-1] != "freshness_breach" {
		t.Fatalf("a source that cannot be listed must breach, got %v", got)
	}
	if !strings.Contains(fixture.cause(), "view_files") {
		t.Fatalf("the breach must name the source, got %q", fixture.cause())
	}
}

// TestCheckerNamesTheCauseChain is issue 7 item 13: a breach names the
// upstream source whose input is late, through the tables that reach it.
func TestCheckerNamesTheCauseChain(t *testing.T) {
	lake := newFreshLake(t)
	lake.drop(t)
	fixture := newFreshFixture(t, lake, bound())
	fixture.check()
	fixture.clock.Add(10 * time.Minute)
	fixture.check()
	if cause := fixture.cause(); !strings.Contains(cause, "views <- source:view_files") {
		t.Fatalf("cause = %q, want the chain from the table to the source", cause)
	}
}

// TestCheckerKeepsTheBreachWhileTheInputStaysUnread is issue 7 item 11 and
// section 5: a failing update leaves the input uncommitted, so the age
// keeps growing and the breach stays in place.
func TestCheckerKeepsTheBreachWhileTheInputStaysUnread(t *testing.T) {
	lake := newFreshLake(t)
	lake.drop(t)
	fixture := newFreshFixture(t, lake, bound())
	fixture.check()
	fixture.clock.Add(6 * time.Minute)
	fixture.check()
	first := fixture.age()
	for i := 0; i < 4; i++ {
		fixture.clock.Add(time.Minute)
		fixture.check()
	}
	if fixture.age() <= first {
		t.Fatalf("the age must keep growing while the input is unread: %s then %s", first, fixture.age())
	}
	if got := fixture.events(); len(got) != 1 || got[0] != "freshness_breach" {
		t.Fatalf("want one breach and nothing more, got %v", got)
	}
}

// TestCheckerRebuildsAnOpenBreachAfterARestart is issue 7 item 16 and
// section 5: the lag is rebuilt from the commit log and the offsets of
// the waiting input, so the restarted service shows the same breach and
// does not emit a second breach event.
func TestCheckerRebuildsAnOpenBreachAfterARestart(t *testing.T) {
	lake := newFreshLake(t)
	lake.drop(t)
	first := newFreshFixture(t, lake, bound())
	first.check()
	first.clock.Add(10 * time.Minute)
	first.check()
	if got := first.events(); len(got) != 1 || got[0] != "freshness_breach" {
		t.Fatalf("want one breach before the restart, got %v", got)
	}

	// A new service over the same lake: nothing of the first one is kept.
	restarted := newFreshFixture(t, lake, bound())
	restarted.clock.Add(15 * time.Minute)
	restarted.check()
	if restarted.level() != freshness.Breach {
		t.Fatalf("the rebuilt state must show the breach, got %q", restarted.level())
	}
	restarted.clock.Add(time.Minute)
	restarted.check()
	if got := restarted.events(); len(got) != 0 {
		t.Fatalf("a restart must not emit a second breach, got %v", got)
	}
	// The recovery after the restart is still reported once.
	readTheLanding(t, lake)
	restarted.clock.Add(time.Minute)
	restarted.check()
	if got := restarted.events(); len(got) != 1 || got[0] != "freshness_recovered" {
		t.Fatalf("want one recovery after the restart, got %v", got)
	}
}

// TestProcessingMeasureCountsFromTheLastCommit checks the second measure:
// now minus the time of the table's last commit.
func TestProcessingMeasureCountsFromTheLastCommit(t *testing.T) {
	lake := newFreshLake(t)
	lake.drop(t)
	readTheLanding(t, lake)
	declaration := freshness.Declaration{Measure: freshness.Processing, ErrorAfter: 5 * time.Minute}
	fixture := newFreshFixture(t, lake, declaration)
	fixture.check()
	if fixture.level() != freshness.Fresh {
		t.Fatalf("a table that just committed is fresh, got %q", fixture.level())
	}
	fixture.clock.Add(10 * time.Minute)
	fixture.check()
	if got := fixture.events(); len(got) != 1 || got[0] != "freshness_breach" {
		t.Fatalf("processing freshness must breach on a quiet table, got %v", got)
	}
}

// TestNoDeclarationNoChecker proves the no-cost rule of issue 3 section 8:
// a pipeline that declares nothing gets no checker, no freshness state and
// no metric series.
func TestNoDeclarationNoChecker(t *testing.T) {
	lake := newFreshLake(t)
	lake.drop(t)
	metrics := observe.NewMetrics()
	recorder := observe.NewRecorder(observe.WithMetrics(metrics), observe.Logger(quietLogger()))
	service := New(recorder, metrics, Checkpoints(lake.checkpoints), Logger(quietLogger()))
	if err := service.Add(t.Context(), lake.ingest(), Every(time.Hour)); err != nil {
		t.Fatal(err)
	}
	if checker := service.newFreshChecker(); checker != nil {
		t.Fatalf("a pipeline with no declaration must get no checker, got %d tables", len(checker.tables))
	}
	if got := service.Freshness("ingest"); len(got) != 0 {
		t.Fatalf("want no freshness state, got %v", got)
	}
	var buffer strings.Builder
	metrics.Registry.WriteText(&buffer)
	if strings.Contains(buffer.String(), "stream_table_freshness_seconds{") {
		t.Fatal("a pipeline with no declaration must add no freshness series")
	}
}

// TestDeclaredTableGetsMetricsAndState checks issue 7 item 14: the
// declared table's freshness is a gauge and an API field.
func TestDeclaredTableGetsMetricsAndState(t *testing.T) {
	lake := newFreshLake(t)
	lake.drop(t)
	fixture := newFreshFixture(t, lake, bound())
	fixture.check()
	fixture.clock.Add(10 * time.Minute)
	fixture.check()

	status := fixture.service.Freshness("ingest")
	if len(status) != 1 || status[0].Table != "views" || status[0].Level != "breach" {
		t.Fatalf("freshness state = %+v", status)
	}
	if status[0].ErrorAfterSeconds != 300 || status[0].Measure != "backlog_age" {
		t.Fatalf("the state must carry the declaration, got %+v", status[0])
	}
	var buffer strings.Builder
	fixture.service.met.Registry.WriteText(&buffer)
	text := buffer.String()
	if !strings.Contains(text, `stream_table_freshness_seconds{pipeline="ingest",table="views"}`) {
		t.Fatalf("want a freshness gauge in /metrics:\n%s", text)
	}
	if !strings.Contains(text, `stream_table_freshness_state{pipeline="ingest",table="views",state="breach"} 1`) {
		t.Fatalf("want the breach state in /metrics:\n%s", text)
	}
}

// TestFreshnessModeTakesTheTriggeringOver is issue 3 section 8: the user
// declares the trait and the mode, and the engine does the triggering.
func TestFreshnessModeTakesTheTriggeringOver(t *testing.T) {
	cases := []struct {
		name        string
		declaration freshness.Declaration
		trigger     string
		deferred    bool
	}{
		{"eager", freshness.Declaration{Mode: freshness.ModeEager}, "on_arrival", false},
		{"deferred", freshness.Declaration{Mode: freshness.ModeDeferred, Every: 24 * time.Hour}, "every", true},
		{"none", freshness.Declaration{ErrorAfter: time.Hour}, "manual", false},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			lake := newFreshLake(t)
			service := New(nil, nil, Checkpoints(lake.checkpoints), Logger(quietLogger()))
			if err := service.Add(t.Context(), lake.ingest(), Manual(), Freshness(testCase.declaration)); err != nil {
				t.Fatal(err)
			}
			pipeline := service.byName["ingest"]
			if pipeline.trig.Kind() != testCase.trigger {
				t.Fatalf("trigger = %q, want %q", pipeline.trig.Kind(), testCase.trigger)
			}
			if pipeline.deferred != testCase.deferred {
				t.Fatalf("deferred = %v, want %v", pipeline.deferred, testCase.deferred)
			}
		})
	}
}

// TestATableModeOverridesTheOneOthersInherit checks that a table which only
// inherits the pipeline's mode does not disagree with a table that states
// its own.
func TestATableModeOverridesTheOneOthersInherit(t *testing.T) {
	lake := newFreshLake(t)
	service := New(nil, nil, Checkpoints(lake.checkpoints), Logger(quietLogger()))
	pipeline := stream.NewPipeline("ingest", stream.Storage(lake.storage))
	raw := pipeline.ReadFiles("view_files", lake.landing+"/", stream.JSON)
	pipeline.StreamingTable("stated", raw,
		stream.Property(freshness.PropMode, "deferred"), stream.Property(freshness.PropEvery, "24h"))
	pipeline.StreamingTable("inherited", raw)
	if err := service.Add(t.Context(), pipeline, Manual(), Freshness(freshness.Declaration{Mode: freshness.ModeEager})); err != nil {
		t.Fatal(err)
	}
	if added := service.byName["ingest"]; !added.deferred {
		t.Fatalf("trigger = %q, want the mode the table states", added.trig.Kind())
	}
}

// TestAddRejectsABadDeclaration checks that a declaration is validated
// where it enters the service, not only in `stream validate`.
func TestAddRejectsABadDeclaration(t *testing.T) {
	lake := newFreshLake(t)
	service := New(nil, nil, Checkpoints(lake.checkpoints), Logger(quietLogger()))
	bad := freshness.Declaration{WarnAfter: 10 * time.Minute, ErrorAfter: 5 * time.Minute}
	err := service.Add(t.Context(), lake.ingest(), Manual(), Freshness(bad))
	if err == nil || !strings.Contains(err.Error(), "warn first") {
		t.Fatalf("Add with a bad declaration = %v, want an error about the level order", err)
	}
}

// TestWebhookGetsOnePayloadPerLevelChange is issue 7 section 5: the
// webhook receives one payload per level change, and nothing while a
// breach lasts.
func TestWebhookGetsOnePayloadPerLevelChange(t *testing.T) {
	var guard sync.Mutex
	var got []notify.Payload
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		var payload notify.Payload
		if err := json.NewDecoder(request.Body).Decode(&payload); err != nil {
			t.Errorf("webhook body: %v", err)
		}
		guard.Lock()
		got = append(got, payload)
		guard.Unlock()
	}))
	defer server.Close()
	notifier, err := notify.New("shop", []notify.Target{{Name: "ops", URL: server.URL}},
		[]notify.Rule{{Events: []string{notify.FreshnessWarn, notify.FreshnessBreach, notify.FreshnessRecovered}, Targets: []string{"ops"}}})
	if err != nil {
		t.Fatal(err)
	}

	lake := newFreshLake(t)
	lake.drop(t)
	fixture := newFreshFixture(t, lake, bound(), Notifications(notifier))
	fixture.check()
	fixture.clock.Add(3 * time.Minute)
	fixture.check()
	fixture.clock.Add(5 * time.Minute)
	fixture.check()
	for i := 0; i < 3; i++ {
		fixture.clock.Add(time.Minute)
		fixture.check()
	}
	readTheLanding(t, lake)
	fixture.clock.Add(time.Minute)
	fixture.check()
	if err := notifier.Close(t.Context()); err != nil {
		t.Fatal(err)
	}

	guard.Lock()
	defer guard.Unlock()
	if len(got) != 3 {
		t.Fatalf("want one payload per level change, got %d: %+v", len(got), got)
	}
	want := []string{notify.FreshnessWarn, notify.FreshnessBreach, notify.FreshnessRecovered}
	for i, event := range want {
		if got[i].Event != event || got[i].Pipeline != "ingest" || got[i].Table != "views" {
			t.Fatalf("payload %d = %+v, want event %q", i, got[i], event)
		}
	}
	breach := got[1]
	if breach.Level != "error" || breach.Details["bound_seconds"] != float64(300) || breach.Details["measure"] != "backlog_age" ||
		breach.Details["cause"] == nil || breach.Details["previous"] != "warn" {
		t.Fatalf("the breach payload must carry the bound, the measure and the cause: %+v", breach)
	}
}
