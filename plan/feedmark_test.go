package plan

import (
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/uhstray-io/stream/internal/dataflow"
	"github.com/uhstray-io/stream/row"
)

// markedSource is the change feed of a streaming table of another
// pipeline that declares a watermark.
type markedSource struct {
	memSource
	declared DeclaredWatermark
}

func (source *markedSource) DeclaredWatermark() (DeclaredWatermark, bool) {
	return source.declared, source.declared.Column != ""
}

func clicksFeed(column string) *markedSource {
	return &markedSource{memSource: memSource{name: "clicks", schema: schema("ts timestamp, page string, n int")},
		declared: DeclaredWatermark{Pipeline: "ingest", Table: "clicks", Column: column}}
}

// hourlyOverFeed counts the clicks of the feed per hour and page.
func hourlyOverFeed(source Source) *Pipeline {
	return pipe(mv("per_hour", Aggregate{Input: Scan{Source: source},
		Keys: []Item{{Expr: Fn("date_trunc", V("hour"), C("ts")), Name: "hour"}, {Expr: C("page")}},
		Aggs: []Agg{{Func: AggCount, Name: "clicks"}, {Func: AggSum, Args: []Expr{C("n")}, Name: "total"}}}))
}

// The aggregate over another pipeline's table drops the groups its
// watermark has passed, and still equals a full recompute of what the
// table holds. Each batch carries the watermark of the version before it
// and of its own, as the feed gives them.
func TestFeedWatermarkBoundsAnAggregate(t *testing.T) {
	source := clicksFeed("ts")
	run := newRunner(t, compileT(t, hourlyOverFeed(source)))
	random := rand.New(rand.NewPCG(3, 4))
	held := map[row.Row]int64{}
	var judged map[string]int64
	largest := 0
	var expired int64
	for epoch := range 200 {
		now := watermarkStart.Add(time.Duration(epoch) * 5 * time.Minute)
		var rows []row.Row
		newest := int64(0)
		for range 10 {
			clickedAt := now.Add(-time.Duration(random.IntN(8)) * time.Minute)
			rows = append(rows, row.Make(row.Timestamp(clickedAt), row.String("page"+string(rune('a'+random.IntN(4)))), row.Int(int64(random.IntN(100)))))
			newest = max(newest, clickedAt.UnixMicro())
			held[rows[len(rows)-1]]++
		}
		next := map[string]int64{"ts": max(newest-int64(10*time.Minute/time.Microsecond), judged["ts"])}
		batch := ins(source.schema, rows...)
		batch.Watermarks = &dataflow.FeedWatermarks{Judged: judged, Next: next}
		run.mustStep(map[string]Batch{"clicks": batch})
		judged = next
		for _, node := range run.g.Nodes() {
			expired += run.last.Stats(node.ID()).State.Expired
		}
		largest = max(largest, stateOf(run.g, "group"))
	}
	if largest > 8 {
		t.Errorf("the aggregate held up to %d groups, want at most 8", largest)
	}
	if expired < 4*14 { // sixteen hours of four pages, less the open ones
		t.Errorf("%d groups expired, want at least %d", expired, 4*14)
	}
	if got, want := run.rows("per_hour"), hourlyFromScratch(held); !slices.Equal(got, want) {
		t.Fatalf("per_hour differs from a full recompute:\ngot  %v\nwant %v", got, want)
	}
}

// A change below the watermark the batch was judged against, or with no
// time, is late: the source drops and counts it. A change at the
// watermark is in time.
func TestFeedWatermarkLateRows(t *testing.T) {
	source := clicksFeed("ts")
	run := newRunner(t, compileT(t, hourlyOverFeed(source)))
	clickAt := func(minutes int) row.Value {
		return row.Timestamp(watermarkStart.Add(time.Duration(minutes) * time.Minute))
	}
	micros := func(minutes int) int64 { return watermarkStart.Add(time.Duration(minutes) * time.Minute).UnixMicro() }
	batch := ins(source.schema, row.Make(clickAt(100), row.String("a"), row.Int(1)))
	batch.Watermarks = &dataflow.FeedWatermarks{Next: map[string]int64{"ts": micros(90)}}
	run.mustStep(map[string]Batch{"clicks": batch})
	batch = ins(source.schema,
		row.Make(clickAt(89), row.String("late"), row.Int(1)),
		row.Make(clickAt(90), row.String("b"), row.Int(1)),
		row.Make(row.Null(), row.String("none"), row.Int(1)))
	batch.Watermarks = &dataflow.FeedWatermarks{Judged: map[string]int64{"ts": micros(90)}, Next: map[string]int64{"ts": micros(90)}}
	run.mustStep(map[string]Batch{"clicks": batch})
	var late int64
	for _, node := range run.g.Nodes() {
		late += run.last.Stats(node.ID()).Late
	}
	if late != 2 {
		t.Errorf("%d late rows, want 2", late)
	}
	rows := strings.Join(run.rows("per_hour"), " ")
	if strings.Contains(rows, "late") || strings.Contains(rows, "none") || !strings.Contains(rows, ", b, ") {
		t.Errorf("per_hour = %s, want a and b only", rows)
	}
}

// The plan says where the watermark comes from: the state it bounds names
// it with its pipeline, the table lists it, and the scan shows it.
func TestFeedWatermarkInThePlan(t *testing.T) {
	prog := compileT(t, hourlyOverFeed(clicksFeed("ts")))
	info := prog.Tables()[0]
	if len(info.State) != 1 || info.State[0].BoundBy != "ingest.clicks.ts" || info.State[0].GrowsWithInput {
		t.Errorf("state %+v, want it bounded by ingest.clicks.ts", info.State)
	}
	want := []WatermarkSource{{Name: "ingest.clicks.ts", Table: "clicks", Column: "ts", Pipeline: "ingest", Source: "clicks"}}
	if !slices.Equal(info.Watermarks, want) {
		t.Errorf("watermarks %+v, want %+v", info.Watermarks, want)
	}
	var details []string
	var walk func(explain *Explain)
	walk = func(explain *Explain) {
		details = append(details, explain.Detail)
		for _, child := range explain.Children {
			walk(child)
		}
	}
	walk(info.Explain)
	if text := strings.Join(details, "\n"); !strings.Contains(text, "WATERMARK FOR ts FROM PIPELINE ingest") {
		t.Errorf("the plan does not show the watermark:\n%s", text)
	}
}

// A declaration the schema cannot take bounds nothing: a column that is
// not there, or not a time.
func TestFeedWatermarkNeedsATimeColumn(t *testing.T) {
	for _, column := range []string{"missing", "page"} {
		info := compileT(t, hourlyOverFeed(clicksFeed(column))).Tables()[0]
		if info.State[0].BoundBy != "" || len(info.Watermarks) != 0 {
			t.Errorf("a watermark on %s bounds %+v", column, info)
		}
	}
}

// The watermark is part of the fingerprint of the table that reads the
// feed: adding, moving or dropping it changes the table.
func TestFeedWatermarkInTheFingerprint(t *testing.T) {
	fingerprint := func(source Source) string { return compileT(t, hourlyOverFeed(source)).Tables()[0].Fingerprint }
	plain := &memSource{name: "clicks", schema: schema("ts timestamp, page string, n int, other timestamp")}
	marked := &markedSource{memSource: *plain, declared: DeclaredWatermark{Pipeline: "ingest", Table: "clicks", Column: "ts"}}
	moved := &markedSource{memSource: *plain, declared: DeclaredWatermark{Pipeline: "ingest", Table: "clicks", Column: "other"}}
	prints := []string{fingerprint(plain), fingerprint(marked), fingerprint(moved)}
	if prints[0] == prints[1] || prints[1] == prints[2] || prints[0] == prints[2] {
		t.Errorf("fingerprints %v: want three different ones", prints)
	}
}

// The watermark decides which rows the feed lets through, so adding,
// moving or dropping it does not keep the rows of the table that reads
// it: the plan recomputes the table instead of keeping it (ADR-0035).
func TestFeedWatermarkChangeDoesNotKeepRows(t *testing.T) {
	shape := func(source Source) *Shape { return compileT(t, hourlyOverFeed(source)).Tables()[0].Shape }
	plain := &memSource{name: "clicks", schema: schema("ts timestamp, page string, n int, other timestamp")}
	marked := &markedSource{memSource: *plain, declared: DeclaredWatermark{Pipeline: "ingest", Table: "clicks", Column: "ts"}}
	moved := &markedSource{memSource: *plain, declared: DeclaredWatermark{Pipeline: "ingest", Table: "clicks", Column: "other"}}
	for _, change := range []struct {
		name          string
		before, after Source
	}{{"added", plain, marked}, {"moved", marked, moved}, {"dropped", marked, plain}} {
		if shape(change.after).KeepsRows(shape(change.before)) {
			t.Errorf("a watermark %s keeps the rows of the reading table", change.name)
		}
	}
	if !shape(marked).KeepsRows(shape(marked)) {
		t.Error("the same watermark does not keep rows")
	}
}

// A time to live may be measured on the watermark of another pipeline's
// table: without one the table is refused.
func TestFeedWatermarkClocksATimeToLive(t *testing.T) {
	visitors := func(source Source) *Pipeline {
		table := mv("visitors", Distinct{Input: Project{Input: Scan{Source: source}, Items: []Item{{Expr: C("page")}}}})
		table.Properties = map[string]string{StateTTLProperty: "30 minutes"}
		return pipe(table)
	}
	info := compileT(t, visitors(clicksFeed("ts"))).Tables()[0]
	if len(info.State) != 1 || !strings.Contains(info.State[0].TTL, "on the watermark of ingest.clicks.ts") {
		t.Errorf("state %+v, want a time to live on ingest.clicks.ts", info.State)
	}
	if _, err := Compile(t.Context(), visitors(&memSource{name: "clicks", schema: schema("ts timestamp, page string, n int")})); err == nil ||
		!strings.Contains(err.Error(), StateTTLProperty) {
		t.Errorf("a time to live without a watermark: %v", err)
	}
}
