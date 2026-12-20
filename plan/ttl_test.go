package plan

import (
	"context"
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/uhstray-io/stream/row"
)

// visitorsPipeline keeps the distinct pages each user saw, with no time in
// the row, and forgets a pair no click has touched for thirty minutes of
// event time.
func visitorsPipeline(source *memSource) *Pipeline {
	clicks := &Table{Name: "clicks", Kind: StreamingTable, Query: Scan{Source: source},
		Watermark: &Watermark{Column: "ts", Delay: 10 * time.Minute}}
	visitors := mv("visitors", Distinct{Input: Project{Input: Scan{Table: "clicks"},
		Items: []Item{{Expr: C("page")}, {Expr: C("n")}}}})
	visitors.Properties = map[string]string{StateTTLProperty: "30 minutes"}
	return pipe(clicks, visitors)
}

// visitBatch returns the clicks of one epoch, five minutes on from the
// last: a page and a user out of a few each, so pairs come again.
func visitBatch(schema *row.Schema, random *rand.Rand, epoch int) Batch {
	now := watermarkStart.Add(time.Duration(epoch) * 5 * time.Minute)
	var rows []row.Row
	for range 6 {
		clickedAt := now.Add(-time.Duration(random.IntN(5)) * time.Minute)
		rows = append(rows, row.Make(row.Timestamp(clickedAt), row.String(fmt.Sprintf("page%d", random.IntN(3))), row.Int(int64(random.IntN(6)))))
	}
	return ins(schema, rows...)
}

// distinctWithTTL is the reference: what a DISTINCT with a time to live
// emits, worked out from the clicks the table kept in each epoch and the
// watermark after it. A pair is new when it is not held; a held pair is
// touched; a pair not touched for longer than the time to live is let go.
type distinctWithTTL struct {
	length  time.Duration
	held    map[[2]string]time.Time
	emitted map[[2]string]int64
}

func (model *distinctWithTTL) epoch(kept []row.Row, watermark time.Time) {
	for _, click := range kept {
		pair := [2]string{click.Get(1).String(), click.Get(2).String()}
		if _, held := model.held[pair]; !held {
			model.emitted[pair]++
		}
		model.held[pair] = watermark
	}
	for pair, touched := range model.held {
		if touched.Before(watermark.Add(-model.length)) {
			delete(model.held, pair)
		}
	}
}

func (model *distinctWithTTL) rows() []string {
	counts := map[row.Row]int64{}
	for pair, weight := range model.emitted {
		key := row.Make(row.String(pair[0]), row.Int(mustInt(pair[1])))
		counts[key] += weight
	}
	return bagText(counts)
}

func mustInt(text string) int64 {
	var value int64
	if _, err := fmt.Sscan(text, &value); err != nil {
		panic(err)
	}
	return value
}

func TestStateTTLBoundsDistinct(t *testing.T) {
	source := &memSource{name: "events", schema: schema("ts timestamp, page string, n int")}
	prog := compileT(t, visitorsPipeline(source))
	states := prog.Table("visitors").State
	if len(states) != 1 || states[0].GrowsWithInput || !strings.Contains(states[0].TTL, "INTERVAL '30' MINUTE of event time, on the watermark of clicks.ts") {
		t.Fatalf("the DISTINCT's state is %+v, want it bounded by the time to live", states)
	}
	run := newRunner(t, prog)
	random := rand.New(rand.NewPCG(11, 12))
	model := &distinctWithTTL{length: 30 * time.Minute, held: map[[2]string]time.Time{}, emitted: map[[2]string]int64{}}
	var newest time.Time
	var expired int64
	largest := 0
	for epoch := range 300 {
		before := maps.Clone(run.state["clicks"])
		run.mustStep(map[string]Batch{"events": visitBatch(source.schema, random, epoch)})
		var kept []row.Row
		for click, weight := range run.state["clicks"] {
			if weight > before[click] {
				kept = append(kept, click)
				if clickedAt := click.Get(0).Time(); clickedAt.After(newest) {
					newest = clickedAt
				}
			}
		}
		model.epoch(kept, newest.Add(-10*time.Minute))
		for _, node := range run.g.Nodes() {
			expired += run.last.Stats(node.ID()).State.Expired
		}
		largest = max(largest, stateOf(run.g, "distinct"))
	}
	t.Logf("largest %d pairs, %d expired, %d rows", largest, expired, len(run.state["visitors"]))
	if expired == 0 {
		t.Error("the DISTINCT dropped nothing")
	}
	if got, want := run.rows("visitors"), model.rows(); !slices.Equal(got, want) {
		t.Fatalf("visitors differs from the reference:\ngot  %v\nwant %v", got, want)
	}
}

// TestStateTTLRestart stops a DISTINCT with a time to live half-way and
// goes on from its checkpoint: the last touches are saved, so the end is
// the same as a run that never stopped.
func TestStateTTLRestart(t *testing.T) {
	source := &memSource{name: "events", schema: schema("ts timestamp, page string, n int")}
	prog := compileT(t, visitorsPipeline(source))
	batches := make([]Batch, 160)
	random := rand.New(rand.NewPCG(13, 14))
	for epoch := range batches {
		batches[epoch] = visitBatch(source.schema, random, epoch)
	}
	whole := newRunner(t, prog)
	for _, batch := range batches {
		whole.mustStep(map[string]Batch{"events": batch})
	}
	first := newRunner(t, prog)
	var saver snapshotter
	for _, batch := range batches[:80] {
		first.mustStep(map[string]Batch{"events": batch})
		saver.save(t, first.g)
	}
	second := newRunner(t, prog)
	saver.restore(t, second.g)
	second.state = first.state
	for _, batch := range batches[80:] {
		second.mustStep(map[string]Batch{"events": batch})
	}
	if got, want := second.rows("visitors"), whole.rows("visitors"); !slices.Equal(got, want) {
		t.Fatalf("visitors after a restart differs:\ngot  %v\nwant %v", got, want)
	}
}

// cdcFeedPipeline applies a change feed to a table of users by version, and
// forgets a deleted user after two hours of event time. The watermark is on
// the time the feed received a change, not on the version, so an old
// version can come long after a delete.
func cdcFeedPipeline(source *memSource) *Pipeline {
	feed := &Table{Name: "feed", Kind: StreamingTable, Query: Scan{Source: source},
		Watermark: &Watermark{Column: "received", Delay: time.Minute}}
	users := &Table{Name: "users", Kind: AutoCDC, Query: Scan{Table: "feed"},
		CDC: &CDC{Keys: []string{"id"}, Sequence: C("version"), DeleteWhen: Eq(C("op"), V("D")),
			Columns: []string{"id", "version", "name"}},
		Properties: map[string]string{StateTTLProperty: "2 hours"}}
	return pipe(feed, users)
}

func feedRow(minutes int, userID, version int64, action, name string) row.Row {
	return row.Make(row.Timestamp(watermarkStart.Add(time.Duration(minutes)*time.Minute)), row.Int(userID), row.Int(version), row.String(action), row.String(name))
}

func TestStateTTLForgetsTombstones(t *testing.T) {
	source := &memSource{name: "changes", schema: schema("received timestamp, id int, version int, op string, name string")}
	prog := compileT(t, cdcFeedPipeline(source))
	if states := prog.Table("users").State; len(states) != 1 || !strings.Contains(states[0].TTL, "INTERVAL '2' HOUR") {
		t.Fatalf("the AUTO CDC state is %+v, want a time to live", states)
	}
	run := newRunner(t, prog)
	step := func(rows ...row.Row) {
		t.Helper()
		run.mustStep(map[string]Batch{"changes": ins(source.schema, rows...)})
	}
	step(feedRow(0, 1, 1, "U", "ann"), feedRow(0, 2, 1, "U", "bob"))
	step(feedRow(10, 1, 2, "D", ""))
	// Within the time to live, the tombstone keeps an older version out.
	step(feedRow(30, 1, 1, "U", "ann again"))
	if got := run.rows("users"); len(got) != 1 || !strings.Contains(got[0], "bob") {
		t.Fatalf("users = %v, want only bob", got)
	}
	var expired int64
	for minutes := 40; minutes <= 200; minutes += 10 {
		step(feedRow(minutes, 2, int64(minutes), "U", "bob"))
		for _, node := range run.g.Nodes() {
			expired += run.last.Stats(node.ID()).State.Expired
		}
	}
	if expired != 1 {
		t.Fatalf("%d tombstones expired, want 1", expired)
	}
	// After it, the old version is a new row.
	step(feedRow(210, 1, 1, "U", "ann again"))
	if got := run.rows("users"); len(got) != 2 || !strings.Contains(strings.Join(got, " "), "ann again") {
		t.Fatalf("users = %v, want bob and the old version of ann", got)
	}
}

// scd1WithTTL is the reference AUTO CDC table with a time to live on its
// tombstones.
type scd1WithTTL struct {
	length  time.Duration
	entries map[int64]*scd1Model
}

type scd1Model struct {
	version int64
	deleted bool
	row     row.Row
	touched time.Time
}

func (model *scd1WithTTL) epoch(events []row.Row, watermark time.Time) {
	changed := map[int64]bool{}
	for _, event := range events {
		userID, version := event.Get(1).Int(), event.Get(2).Int()
		entry := model.entries[userID]
		if entry != nil && version <= entry.version {
			continue
		}
		model.entries[userID] = &scd1Model{version: version, deleted: event.Get(3).String() == "D",
			row: row.Make(event.Get(1), event.Get(2), event.Get(4))}
		changed[userID] = true
	}
	for userID := range changed {
		model.entries[userID].touched = watermark
	}
	for userID, entry := range model.entries {
		if entry.deleted && entry.touched.Before(watermark.Add(-model.length)) {
			delete(model.entries, userID)
		}
	}
}

func (model *scd1WithTTL) rows() []string {
	live := map[row.Row]int64{}
	for _, entry := range model.entries {
		if !entry.deleted {
			live[entry.row]++
		}
	}
	return bagText(live)
}

// TestStateTTLTombstonesRandom feeds random updates and deletes of many
// keys, with old versions coming late, and compares the table with the
// reference after every epoch. Enough tombstones expire for the state to
// be compacted. Half-way the run restarts from its checkpoint.
func TestStateTTLTombstonesRandom(t *testing.T) {
	source := &memSource{name: "changes", schema: schema("received timestamp, id int, version int, op string, name string")}
	prog := compileT(t, cdcFeedPipeline(source))
	random := rand.New(rand.NewPCG(15, 16))
	model := &scd1WithTTL{length: 2 * time.Hour, entries: map[int64]*scd1Model{}}
	run := newRunner(t, prog)
	var saver snapshotter
	var newest time.Time
	var expired int64
	for epoch := range 240 {
		minutes := epoch * 5
		var events []row.Row
		for range 300 {
			userID := int64(random.IntN(20000))
			version := int64(minutes) - int64(random.IntN(400))
			action := "U"
			if random.IntN(3) == 0 {
				action = "D"
			}
			events = append(events, feedRow(minutes, userID, version, action, fmt.Sprintf("name%d", random.IntN(5))))
		}
		run.mustStep(map[string]Batch{"changes": ins(source.schema, events...)})
		saver.save(t, run.g)
		for _, node := range run.g.Nodes() {
			expired += run.last.Stats(node.ID()).State.Expired
		}
		if received := watermarkStart.Add(time.Duration(minutes) * time.Minute); received.After(newest) {
			newest = received
		}
		model.epoch(events, newest.Add(-time.Minute))
		if epoch%10 == 0 || epoch == 239 {
			if got, want := run.rows("users"), model.rows(); !slices.Equal(got, want) {
				t.Fatalf("epoch %d: users differs from the reference (%d rows, want %d)", epoch, len(got), len(want))
			}
		}
		if epoch == 120 {
			restarted := newRunner(t, prog)
			saver.restore(t, restarted.g)
			restarted.state = run.state
			run = restarted
		}
	}
	t.Logf("%d tombstones expired", expired)
	if expired < 10000 {
		t.Errorf("%d tombstones expired, want many", expired)
	}
}

func TestStateTTLErrors(t *testing.T) {
	source := &memSource{name: "events", schema: schema("ts timestamp, page string, n int")}
	plain := &Table{Name: "plain", Kind: StreamingTable, Query: Scan{Source: source}}
	cases := []struct {
		tables []*Table
		want   string
	}{
		{[]*Table{plain, {Name: "t", Kind: MaterializedView, Query: Distinct{Input: Scan{Table: "plain"}},
			Properties: map[string]string{StateTTLProperty: "1 hour"}}}, "reads no streaming table with a watermark"},
		{[]*Table{{Name: "t", Kind: StreamingTable, Query: Scan{Source: source}, Watermark: &Watermark{Column: "ts"},
			Properties: map[string]string{StateTTLProperty: "soon"}}}, "want a length of time above zero"},
		{[]*Table{{Name: "t", Kind: StreamingTable, Query: Scan{Source: source}, Watermark: &Watermark{Column: "ts"},
			Properties: map[string]string{StateTTLProperty: "1 month"}}}, "want a length of time above zero"},
	}
	for _, testCase := range cases {
		_, err := Compile(context.Background(), pipe(testCase.tables...))
		if err == nil || !strings.Contains(err.Error(), testCase.want) {
			t.Errorf("got %v, want an error with %q", err, testCase.want)
		}
	}
}
