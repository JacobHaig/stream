package engine

import (
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"strings"
	"testing"
	"time"

	dyn "github.com/uhstray-io/stream"
	"github.com/uhstray-io/stream/plan"
	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/table"
)

// A watermark from a table of another pipeline (ADR-0041).
//
// Pipeline ingest keeps clicks, a streaming table with a watermark ten
// minutes behind. Pipeline analytics reads clicks through its change feed
// and keeps an hourly count, the distinct users per minute and the pairs
// of clicks of one user five minutes apart: an aggregate, a DISTINCT and
// an interval join that drop their state with the watermark of clicks.
// After every round, analytics must equal the same queries computed from
// scratch over what clicks holds.

const crossIngestSQL = `CREATE OR REFRESH STREAMING TABLE clicks (
  WATERMARK FOR ts AS ts - INTERVAL '10' MINUTE
) AS SELECT CAST(ts AS TIMESTAMP) AS ts, page, usr FROM STREAM read_files('%s', format => 'json');
`

// The ingest pipeline without its watermark.
const crossIngestUnmarkedSQL = `CREATE OR REFRESH STREAMING TABLE clicks
AS SELECT CAST(ts AS TIMESTAMP) AS ts, page, usr FROM STREAM read_files('%s', format => 'json');
`

const crossAnalyticsSQL = `CREATE OR REFRESH MATERIALIZED VIEW per_hour AS
  SELECT date_trunc('hour', ts) AS hour, page, count(*) AS n FROM clicks GROUP BY 1, 2;
CREATE OR REFRESH MATERIALIZED VIEW per_minute AS
  SELECT DISTINCT date_trunc('minute', ts) AS minute, usr FROM clicks;
CREATE OR REFRESH MATERIALIZED VIEW pairs AS
  SELECT first.usr, first.page AS from_page, second.page AS to_page, first.ts
  FROM clicks first JOIN clicks second
    ON first.usr = second.usr AND second.ts BETWEEN first.ts AND first.ts + INTERVAL '5' MINUTE;
`

var crossTables = []string{"per_hour", "per_minute", "pairs"}

// crossLake is the landing folder, storage and checkpoints of the two
// pipelines, and how they are built.
type crossLake struct {
	*lake
	rng   *rand.Rand
	clock time.Time
	// unmarked builds ingest without its watermark.
	unmarked bool
	// lagging makes analytics read one version of clicks per epoch.
	lagging bool
	// undeclared builds analytics as if clicks declared no watermark.
	undeclared bool
	// goFeed builds analytics with the Go API's ReadTableFeed and
	// WriterWatermark, not with a table.Rows source.
	goFeed bool
}

func newCrossLake(t *testing.T, seed uint64) *crossLake {
	return &crossLake{lake: newLake(t), rng: rand.New(rand.NewPCG(seed, seed^0x5eed)),
		clock: time.Date(2026, 12, 1, 8, 0, 0, 0, time.UTC)}
}

func (cross *crossLake) clicksLocation() string { return plan.TableLocation(cross.storage, "clicks") }

func (cross *crossLake) ingest() *dyn.Pipeline {
	pipeline := dyn.NewPipeline("ingest", dyn.Storage(cross.storage))
	sql := crossIngestSQL
	if cross.unmarked {
		sql = crossIngestUnmarkedSQL
	}
	pipeline.SQLFile("ingest.sql", fmt.Sprintf(sql, cross.landing))
	return pipeline
}

// analytics reads clicks as pipeline name, with its tables in storage.
func (cross *crossLake) analytics(name, storage string, declared bool) *dyn.Pipeline {
	pipeline := dyn.NewPipeline(name, dyn.Storage(storage))
	if cross.goFeed {
		var options []dyn.FeedOption
		if declared {
			options = append(options, dyn.WriterWatermark("ingest", "clicks", "ts"))
		}
		pipeline.View("clicks", pipeline.ReadTableFeed("clicks", cross.clicksLocation(), options...))
		pipeline.SQLFile("analytics.sql", crossAnalyticsSQL)
		return pipeline
	}
	options := []table.SourceOption{table.AppendOnly()}
	if declared {
		options = append(options, table.DeclaredWatermark("ingest", "clicks", "ts"))
	}
	if cross.lagging {
		options = append(options, table.MaxCommitsPerEpoch(1))
	}
	pipeline.View("clicks", pipeline.FromSource(table.Rows("clicks", cross.clicksLocation(), options...)))
	pipeline.SQLFile("analytics.sql", crossAnalyticsSQL)
	return pipeline
}

// land drops one file of clicks around the clock, which moves on: most
// are a few minutes behind it, some are far enough behind to be late.
func (cross *crossLake) land(count int) {
	cross.clock = cross.clock.Add(time.Duration(5+cross.rng.IntN(20)) * time.Minute)
	lines := make([]string, count)
	for index := range lines {
		lag := time.Duration(cross.rng.IntN(16)) * time.Minute
		if cross.rng.IntN(8) == 0 {
			lag += time.Hour // late
		}
		clicked := cross.clock.Add(-lag).Add(time.Duration(cross.rng.IntN(60)) * time.Second)
		lines[index] = fmt.Sprintf(`{"ts":%q,"page":"p%d","usr":"u%d"}`, clicked.Format(time.RFC3339), cross.rng.IntN(3), cross.rng.IntN(4))
	}
	cross.drop(lines...)
}

// run runs the pipelines in one engine.
func (cross *crossLake) run(pipelines []Pipeline, options ...Option) error {
	engine := New(testOpts(cross.ckpt, options...)...)
	for _, pipeline := range pipelines {
		if err := engine.Add(pipeline, Triggered()); err != nil {
			cross.t.Fatal(err)
		}
	}
	return engine.Run(cross.t.Context())
}

func (cross *crossLake) mustRun(pipelines ...Pipeline) {
	cross.t.Helper()
	if err := cross.run(pipelines); err != nil {
		cross.t.Fatal(err)
	}
}

func (cross *crossLake) both() []Pipeline {
	return []Pipeline{cross.ingest(), cross.analytics("analytics", cross.storage, !cross.undeclared)}
}

// check compares the tables of analytics with the same queries computed
// in one epoch from what clicks holds, by a pipeline that reads clicks
// without its watermark into storage of its own.
func (cross *crossLake) check(when string) {
	cross.t.Helper()
	reference, storage := "reference", memURL("reference")
	referenceEngine := New(testOpts(memURL("reference-ckpt"))...)
	if err := referenceEngine.Add(cross.analytics(reference, storage, false), Triggered()); err != nil {
		cross.t.Fatal(err)
	}
	if err := referenceEngine.Run(cross.t.Context()); err != nil {
		cross.t.Fatalf("%s: the reference: %v", when, err)
	}
	for _, name := range crossTables {
		got, _ := readRows(cross.t, plan.TableLocation(cross.storage, name))
		want, _ := readRows(cross.t, plan.TableLocation(storage, name))
		if !maps.Equal(got, want) {
			cross.t.Fatalf("%s: %s differs from a full recompute\n got  %v\n want %v", when, name, got, want)
		}
	}
	cross.checkHourly(when)
}

// checkHourly counts the clicks per hour and page in Go, apart from the
// engine, and compares per_hour with it.
func (cross *crossLake) checkHourly(when string) {
	cross.t.Helper()
	clicks, err := table.Read(cross.t.Context(), cross.clicksLocation())
	if err != nil {
		cross.t.Fatal(err)
	}
	want := map[string]int64{}
	tsAt, pageAt := columnAt(cross.t, clicks.Schema, "ts"), columnAt(cross.t, clicks.Schema, "page")
	for _, change := range clicks.Rows {
		hour := change.Row.Get(tsAt).Time().Truncate(time.Hour)
		want[fmt.Sprintf("%s %s", hour.Format(time.RFC3339), change.Row.Get(pageAt).Str())] += change.Weight
	}
	perHour, err := table.Read(cross.t.Context(), plan.TableLocation(cross.storage, "per_hour"))
	if err != nil {
		cross.t.Fatal(err)
	}
	got := map[string]int64{}
	hourAt, groupAt, countAt := columnAt(cross.t, perHour.Schema, "hour"), columnAt(cross.t, perHour.Schema, "page"), columnAt(cross.t, perHour.Schema, "n")
	for _, change := range perHour.Rows {
		key := fmt.Sprintf("%s %s", change.Row.Get(hourAt).Time().Format(time.RFC3339), change.Row.Get(groupAt).Str())
		got[key] += change.Weight * change.Row.Get(countAt).Int()
	}
	if !maps.Equal(got, want) {
		cross.t.Fatalf("%s: per_hour counts %v, want %v", when, got, want)
	}
}

// columnAt returns the position of a column.
func columnAt(t *testing.T, schema *row.Schema, name string) int {
	t.Helper()
	position, found := schema.Index(name)
	if !found {
		t.Fatalf("no column %s in %v", name, schema)
	}
	return position
}

// expired adds up the state entries a watermark dropped in every epoch
// of a pipeline, and the rows it dropped as late.
func (cross *crossLake) expired(pipeline string) (expired, late int64) {
	cross.t.Helper()
	events, err := ReadEvents(cross.t.Context(), cross.ckpt, pipeline)
	if err != nil {
		cross.t.Fatal(err)
	}
	for _, event := range events {
		if event.Type != EventEpochCommitted {
			continue
		}
		for _, node := range event.Nodes {
			expired += node.StateRowsExpired
			late += node.LateRows
		}
	}
	return expired, late
}

// TestCrossPipelineWatermarkMatchesRecompute is the brute-force test: over
// random clicks, random rounds in which only ingest runs (so analytics
// falls behind by several versions), and analytics reading one version
// per epoch or all at once, analytics equals a full recompute, and its
// state is cut by the watermark of clicks.
func TestCrossPipelineWatermarkMatchesRecompute(t *testing.T) {
	for seed := range uint64(16) {
		t.Run(fmt.Sprintf("seed%d", seed), func(t *testing.T) {
			cross := newCrossLake(t, seed)
			cross.lagging = seed%2 == 1
			for round := range 10 {
				cross.land(4 + cross.rng.IntN(6))
				if cross.rng.IntN(3) == 0 {
					cross.mustRun(cross.ingest()) // analytics falls behind
					continue
				}
				cross.mustRun(cross.both()...)
				cross.check(fmt.Sprintf("round %d", round))
			}
			cross.mustRun(cross.both()...)
			cross.check("the end")
			if expired, late := cross.expired("analytics"); expired == 0 || late != 0 {
				t.Errorf("analytics dropped %d state entries and %d late rows; want some entries and no rows", expired, late)
			}
		})
	}
}

// A Go pipeline that reads clicks with ReadTableFeed and WriterWatermark
// bounds its state with the watermark of clicks as a SQL project does,
// and still equals a full recompute. Validate names the watermark and
// the pipeline that declares it.
func TestReadTableFeedTakesTheWriterWatermark(t *testing.T) {
	cross := newCrossLake(t, 7)
	cross.goFeed = true
	for round := range 8 {
		cross.land(4 + cross.rng.IntN(6))
		cross.mustRun(cross.both()...)
		cross.check(fmt.Sprintf("round %d", round))
	}
	if expired, late := cross.expired("analytics"); expired == 0 || late != 0 {
		t.Errorf("analytics dropped %d state entries and %d late rows; want some entries and no rows", expired, late)
	}
	program, err := cross.analytics("analytics", cross.storage, true).Compile(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	var marks []string
	for _, table := range program.Tables() {
		for _, mark := range table.Watermarks {
			marks = append(marks, table.Name+" "+mark.Name+" from "+mark.Source)
		}
	}
	if got := strings.Join(marks, "; "); !strings.Contains(got, "per_hour ingest.clicks.ts from clicks") {
		t.Errorf("the watermarks that reach the tables are %q, want ingest.clicks.ts on per_hour", got)
	}

	// The option is for a stored table only, and needs its three names.
	pipeline := dyn.NewPipeline("bad", dyn.Storage(cross.storage))
	pipeline.MaterializedView("copy", pipeline.ReadTable("clicks", dyn.WriterWatermark("ingest", "clicks", "ts")))
	if _, err := pipeline.Compile(t.Context()); err == nil || !strings.Contains(err.Error(), "takes no feed options") {
		t.Errorf("ReadTable of a table of the pipeline with a feed option: %v, want an error", err)
	}
	pipeline = dyn.NewPipeline("bad", dyn.Storage(cross.storage))
	pipeline.MaterializedView("copy", pipeline.ReadTable(cross.clicksLocation(), dyn.WriterWatermark("ingest", "", "ts")))
	if _, err := pipeline.Compile(t.Context()); err == nil || !strings.Contains(err.Error(), "needs the pipeline, the table and the column") {
		t.Errorf("WriterWatermark with no table: %v, want an error", err)
	}
}

// Each version of clicks records the watermark that holds after it, the
// newest time it accepted less ten minutes; a version that changes no
// data records none.
func TestCommitsRecordTheWatermark(t *testing.T) {
	cross := newCrossLake(t, 1)
	cross.drop(`{"ts":"2026-12-01T10:30:00Z","page":"a","usr":"u"}`)
	cross.mustRun(cross.ingest())
	cross.drop(`{"ts":"2026-12-01T10:50:00Z","page":"a","usr":"u"}`, `{"ts":"2026-12-01T09:00:00Z","page":"late","usr":"u"}`)
	cross.mustRun(cross.ingest())
	commits, err := table.Log(t.Context(), cross.clicksLocation())
	if err != nil {
		t.Fatal(err)
	}
	var marks []string
	for _, commit := range commits {
		if commit.Watermark != nil {
			marks = append(marks, commit.Watermark.Column+"@"+commit.Watermark.Time().Format("15:04"))
		}
	}
	if got := strings.Join(marks, " "); got != "ts@10:20 ts@10:40" {
		t.Errorf("the commits record the watermarks %q, want ts@10:20 ts@10:40", got)
	}
	mark, _, found, err := table.LatestWatermark(t.Context(), cross.clicksLocation())
	if err != nil || !found || mark.Time().Format("15:04") != "10:40" {
		t.Errorf("LatestWatermark = %v %v %v, want ts at 10:40", mark, found, err)
	}
}

// A crash of analytics at any point of an epoch is replayed from the same
// offsets, which hold the same watermarks: the result still equals a full
// recompute, and no state is lost or kept twice.
func TestCrossPipelineWatermarkCrashReplay(t *testing.T) {
	points := []hookPoint{hookAfterOffsets, hookAfterExec, hookAfterTables, hookAfterNodes, hookAfterState, hookAfterCommit}
	for _, point := range points {
		t.Run(string(point), func(t *testing.T) {
			cross := newCrossLake(t, 7)
			for round := range 6 {
				cross.land(6)
				crashed := false
				crash := withHook(func(pipeline string, reached hookPoint, epoch uint64) error {
					if pipeline == "analytics" && reached == point && round == 3 && !crashed {
						crashed = true
						return errors.New("crash")
					}
					return nil
				})
				if err := cross.run(cross.both(), crash, Retries(0)); err != nil && !crashed {
					t.Fatalf("round %d: %v", round, err)
				}
				if round == 3 && !crashed {
					t.Fatalf("round 3 did not reach %s", point)
				}
				cross.mustRun(cross.both()...) // the restart
				cross.check(fmt.Sprintf("round %d", round))
			}
		})
	}
}

// A crash of ingest after it committed clicks but before its checkpoint
// replays the epoch: the commit is not written again, and the watermark
// that the replay computes is the one the commit recorded, so analytics
// is unaffected.
func TestCrossPipelineWatermarkIngestReplay(t *testing.T) {
	cross := newCrossLake(t, 3)
	cross.land(6)
	cross.mustRun(cross.both()...)
	cross.land(6)
	crashed := false
	crash := withHook(func(pipeline string, reached hookPoint, epoch uint64) error {
		if pipeline == "ingest" && reached == hookAfterTables && !crashed {
			crashed = true
			return errors.New("crash")
		}
		return nil
	})
	if err := cross.run([]Pipeline{cross.ingest()}, crash, Retries(0)); err == nil || !crashed {
		t.Fatalf("the crashed run: %v", err)
	}
	before, err := table.Log(t.Context(), cross.clicksLocation())
	if err != nil {
		t.Fatal(err)
	}
	cross.mustRun(cross.both()...)
	after, err := table.Log(t.Context(), cross.clicksLocation())
	if err != nil {
		t.Fatal(err)
	}
	if len(after) != len(before) {
		t.Errorf("the replay wrote %d more versions of clicks", len(after)-len(before))
	}
	cross.check("after the replay")
}

// A full refresh of ingest cascades to analytics, which reads clicks from
// its new first version. Run apart, analytics refuses the new table and
// asks for a full refresh, after which it matches again.
func TestCrossPipelineWatermarkFullRefresh(t *testing.T) {
	cross := newCrossLake(t, 4)
	for range 4 {
		cross.land(6)
		cross.mustRun(cross.both()...)
	}
	cross.land(6)
	engine := New(testOpts(cross.ckpt)...)
	if err := engine.Add(cross.ingest(), Triggered(), FullRefresh()); err != nil {
		t.Fatal(err)
	}
	if err := engine.Add(cross.analytics("analytics", cross.storage, true), Triggered()); err != nil {
		t.Fatal(err)
	}
	if err := engine.Run(t.Context()); err != nil {
		t.Fatal(err)
	}
	cross.check("after a cascading full refresh")

	cross.land(6)
	refresh := New(testOpts(cross.ckpt)...)
	if err := refresh.Add(cross.ingest(), Triggered(), FullRefresh()); err != nil {
		t.Fatal(err)
	}
	if err := refresh.Run(t.Context()); err != nil {
		t.Fatal(err)
	}
	err := cross.run([]Pipeline{cross.analytics("analytics", cross.storage, true)})
	if err == nil || !strings.Contains(err.Error(), "full refresh of the reading pipeline") {
		t.Fatalf("analytics after ingest was rebuilt: %v, want it to ask for a full refresh", err)
	}
	again := New(testOpts(cross.ckpt)...)
	if err := again.Add(cross.analytics("analytics", cross.storage, true), Triggered(), FullRefresh()); err != nil {
		t.Fatal(err)
	}
	if err := again.Run(t.Context()); err != nil {
		t.Fatal(err)
	}
	cross.check("after a full refresh of analytics")
}

// When ingest drops its watermark, its table takes rows that it used to
// drop as late. Analytics, still planned with the watermark, keeps the
// last one it applied: it drops the rows below it as late and counts
// them, so its cut state is never given a row it can no longer place.
// Planned again without the watermark, its tables have another
// fingerprint and are recomputed, and it matches a full recompute.
func TestCrossPipelineWatermarkDropped(t *testing.T) {
	cross := newCrossLake(t, 5)
	for range 3 {
		cross.land(6)
		cross.mustRun(cross.both()...)
	}
	cross.unmarked = true
	cross.drop(`{"ts":"2026-12-01T06:00:00Z","page":"p0","usr":"u0"}`) // long before the watermark
	cross.mustRun(cross.both()...)
	if _, late := cross.expired("analytics"); late == 0 {
		t.Error("analytics took rows below the watermark it had applied")
	}
	for _, name := range crossTables {
		rows, _ := readRows(t, plan.TableLocation(cross.storage, name))
		for text := range rows {
			if strings.Contains(text, "T06:") {
				t.Errorf("%s holds a row below the watermark: %s", name, text)
			}
		}
	}
	commits, err := table.Log(t.Context(), cross.clicksLocation())
	if err != nil {
		t.Fatal(err)
	}
	if last := commits[len(commits)-1]; last.Watermark != nil {
		t.Errorf("clicks without its watermark still records one: %+v", last.Watermark)
	}

	cross.undeclared = true // analytics planned again, with ingest's new definition
	cross.land(6)
	cross.mustRun(cross.both()...)
	cross.check("planned again without the watermark")
}

// A version read with AT (VERSION => n) is one fixed set of rows: the
// source carries no watermark, so nothing is bounded by it.
func TestTimeTravelCarriesNoWatermark(t *testing.T) {
	cross := newCrossLake(t, 6)
	cross.land(6)
	cross.mustRun(cross.ingest())
	source := table.ChangeRows("old", cross.clicksLocation(), 1, 1)
	if _, marked := any(source).(plan.WatermarkedSource); marked {
		t.Error("a source of fixed versions says it carries a watermark")
	}
}

// The offsets of the change feed carry the largest watermark read so far,
// and keep it when a later version records none.
func TestFeedOffsetsKeepTheWatermark(t *testing.T) {
	cross := newCrossLake(t, 2)
	cross.drop(`{"ts":"2026-12-01T10:30:00Z","page":"a","usr":"u"}`)
	cross.mustRun(cross.ingest())
	feed := table.Rows("clicks", cross.clicksLocation(), table.DeclaredWatermark("ingest", "clicks", "ts"))
	first, err := feed.Latest(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}
	batch, err := feed.Read(t.Context(), nil, first)
	if err != nil {
		t.Fatal(err)
	}
	if batch.Watermarks == nil || len(batch.Watermarks.Judged) != 0 ||
		time.UnixMicro(batch.Watermarks.Next["ts"]).UTC().Format("15:04") != "10:20" {
		t.Fatalf("the first batch carries %+v, want nothing judged and ts at 10:20 next", batch.Watermarks)
	}
	cross.unmarked = true
	cross.drop(`{"ts":"2026-12-01T09:00:00Z","page":"b","usr":"u"}`)
	cross.mustRun(cross.ingest())
	second, err := feed.Latest(t.Context(), first)
	if err != nil {
		t.Fatal(err)
	}
	batch, err = feed.Read(t.Context(), first, second)
	if err != nil {
		t.Fatal(err)
	}
	if batch.Watermarks.Judged["ts"] != batch.Watermarks.Next["ts"] || batch.Watermarks.Next["ts"] == 0 {
		t.Errorf("a version without a watermark moved it: %+v", batch.Watermarks)
	}
	if len(batch.Rows) != 1 || batch.Rows[0].Row.Get(columnAt(t, batch.Schema, "ts")).Kind() != row.KindTimestamp {
		t.Errorf("the feed itself drops nothing: %v", batch.Rows)
	}
}
