package plan

import (
	"bytes"
	"context"
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/uhstray-io/stream/internal/dataflow"
	"github.com/uhstray-io/stream/row"
)

var watermarkStart = time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)

// clicksPipeline is a streaming table of clicks with a watermark ten
// minutes behind its newest click, and an hourly count per page over it.
func clicksPipeline(source *memSource) *Pipeline {
	clicks := &Table{Name: "clicks", Kind: StreamingTable, Query: Scan{Source: source},
		Watermark: &Watermark{Column: "ts", Delay: 10 * time.Minute}}
	hourly := mv("per_hour", Aggregate{Input: Scan{Table: "clicks"},
		Keys: []Item{{Expr: Fn("date_trunc", V("hour"), C("ts")), Name: "hour"}, {Expr: C("page")}},
		Aggs: []Agg{{Func: AggCount, Name: "clicks"}, {Func: AggSum, Args: []Expr{C("n")}, Name: "total"}}})
	return pipe(clicks, hourly)
}

// clickBatch returns the clicks of one epoch: their times move on by five
// minutes an epoch, a few arrive up to eight minutes out of order, which
// the delay allows, and a few are an hour late.
func clickBatch(schema *row.Schema, random *rand.Rand, epoch int) Batch {
	now := watermarkStart.Add(time.Duration(epoch) * 5 * time.Minute)
	var rows []row.Row
	for index := range 20 {
		clickedAt := now.Add(-time.Duration(random.IntN(8)) * time.Minute)
		if index == 0 && epoch > 30 {
			clickedAt = now.Add(-time.Hour)
		}
		page := fmt.Sprintf("page%d", random.IntN(4))
		rows = append(rows, row.Make(row.Timestamp(clickedAt), row.String(page), row.Int(int64(random.IntN(100)))))
	}
	return ins(schema, rows...)
}

// stateOf returns the entries held by the graph's nodes with a label.
func stateOf(graph *dataflow.Graph, label string) int {
	total := 0
	for _, node := range graph.Nodes() {
		if sizer, ok := node.(dataflow.StateSizer); ok && node.Label() == label {
			total += sizer.StateSize()
		}
	}
	return total
}

// hourlyFromScratch computes per_hour from the clicks the table kept.
func hourlyFromScratch(clicks map[row.Row]int64) []string {
	type group struct{ count, total int64 }
	groups := map[[2]string]*group{}
	for click, weight := range clicks {
		hour := click.Get(0).Time().Truncate(time.Hour)
		key := [2]string{row.Timestamp(hour).String(), click.Get(1).String()}
		if groups[key] == nil {
			groups[key] = &group{}
		}
		groups[key].count += weight
		groups[key].total += weight * click.Get(2).Int()
	}
	var out []string
	for key, sums := range groups {
		out = append(out, row.Make(mustParseTime(key[0]), row.String(key[1]), row.Int(sums.count), row.Int(sums.total)).String())
	}
	slices.Sort(out)
	return out
}

func mustParseTime(text string) row.Value {
	value, err := row.ParseTimestamp(text)
	if err != nil {
		panic(err)
	}
	return value
}

func TestWatermarkBoundsAnAggregate(t *testing.T) {
	source := &memSource{name: "events", schema: schema("ts timestamp, page string, n int")}
	run := newRunner(t, compileT(t, clicksPipeline(source)))
	random := rand.New(rand.NewPCG(1, 2))
	var late, expired int64
	largest := 0
	for epoch := range 400 {
		run.mustStep(map[string]Batch{"events": clickBatch(source.schema, random, epoch)})
		for _, node := range run.g.Nodes() {
			stats := run.last.Stats(node.ID())
			late += stats.Late
			expired += stats.State.Expired
		}
		largest = max(largest, stateOf(run.g, "group"))
	}
	t.Logf("largest %d groups, %d late rows, %d groups closed", largest, late, expired)
	// Four pages, and at most the open hour and the one before it.
	if largest > 8 {
		t.Errorf("the aggregate held up to %d groups, want at most 8", largest)
	}
	if late != 400-31 {
		t.Errorf("%d late rows, want %d", late, 400-31)
	}
	if expired < 4*30 {
		t.Errorf("%d groups expired, want at least %d", expired, 4*30)
	}
	for click := range run.state["clicks"] {
		if click.Get(1).String() == "late" {
			t.Fatalf("late row kept: %s", click)
		}
	}
	if got, want := run.rows("per_hour"), hourlyFromScratch(run.state["clicks"]); !slices.Equal(got, want) {
		t.Fatalf("per_hour differs from a full recompute of the kept clicks:\ngot  %v\nwant %v", got, want)
	}
}

// TestWatermarkFirstEpochIsNotLate checks that nothing is late before the
// table has accepted a row, and that a row exactly at the watermark is in
// time.
func TestWatermarkLateRows(t *testing.T) {
	source := &memSource{name: "events", schema: schema("ts timestamp, page string, n int")}
	run := newRunner(t, compileT(t, clicksPipeline(source)))
	timeAt := func(minutes int) row.Value {
		return row.Timestamp(watermarkStart.Add(time.Duration(minutes) * time.Minute))
	}
	run.mustStep(map[string]Batch{"events": ins(source.schema,
		row.Make(timeAt(60), row.String("a"), row.Int(1)),
		row.Make(timeAt(0), row.String("a"), row.Int(1)))})
	if got := len(run.state["clicks"]); got != 2 {
		t.Fatalf("first epoch kept %d rows, want both", got)
	}
	run.mustStep(map[string]Batch{"events": ins(source.schema,
		row.Make(timeAt(50), row.String("a"), row.Int(2)),
		row.Make(timeAt(49), row.String("late"), row.Int(3)),
		row.Make(row.Null(), row.String("null"), row.Int(4)))})
	lateRows := int64(0)
	for _, node := range run.g.Nodes() {
		lateRows += run.last.Stats(node.ID()).Late
	}
	if lateRows != 2 {
		t.Errorf("%d late rows, want 2 (one before the watermark, one NULL)", lateRows)
	}
	for click := range run.state["clicks"] {
		if name := click.Get(1).String(); name == "late" || name == "null" {
			t.Errorf("late row kept: %s", click)
		}
	}
}

// snapshotter saves every stateful node as the engine does: a full
// snapshot first, then a delta after each epoch where the node can write
// one.
type snapshotter struct {
	full   map[dataflow.NodeID][]byte
	deltas map[dataflow.NodeID][][]byte
}

func (saver *snapshotter) save(t *testing.T, graph *dataflow.Graph) {
	t.Helper()
	if saver.full == nil {
		saver.full, saver.deltas = map[dataflow.NodeID][]byte{}, map[dataflow.NodeID][][]byte{}
	}
	for _, node := range graph.Nodes() {
		if !node.Stateful() || !graph.Changed(node.ID()) && saver.full[node.ID()] != nil {
			continue
		}
		var buffer bytes.Buffer
		delta := saver.full[node.ID()] != nil && graph.CanDelta(node.ID())
		if err := graph.SnapshotNode(node.ID(), &buffer, delta); err != nil {
			t.Fatal(err)
		}
		if delta {
			saver.deltas[node.ID()] = append(saver.deltas[node.ID()], buffer.Bytes())
		} else {
			saver.full[node.ID()], saver.deltas[node.ID()] = buffer.Bytes(), nil
		}
		graph.Snapshotted(node.ID())
	}
}

func (saver *snapshotter) restore(t *testing.T, graph *dataflow.Graph) {
	t.Helper()
	for _, node := range graph.Nodes() {
		if full, ok := saver.full[node.ID()]; ok {
			if err := graph.RestoreNode(node.ID(), node.Label(), full, saver.deltas[node.ID()]...); err != nil {
				t.Fatal(err)
			}
		}
	}
}

// TestWatermarkRestart stops a run half-way, restores its checkpoint into
// a new graph and goes on: the watermark and the dropped groups come back
// as they were, so the end is the same as a run that never stopped.
func TestWatermarkRestart(t *testing.T) {
	source := &memSource{name: "events", schema: schema("ts timestamp, page string, n int")}
	prog := compileT(t, clicksPipeline(source))
	batches := make([]Batch, 120)
	random := rand.New(rand.NewPCG(3, 4))
	for epoch := range batches {
		batches[epoch] = clickBatch(source.schema, random, epoch)
	}
	whole := newRunner(t, prog)
	for _, batch := range batches {
		whole.mustStep(map[string]Batch{"events": batch})
	}

	first := newRunner(t, prog)
	var saver snapshotter
	for _, batch := range batches[:60] {
		first.mustStep(map[string]Batch{"events": batch})
		saver.save(t, first.g)
	}
	second := newRunner(t, prog)
	saver.restore(t, second.g)
	second.state = first.state
	if got, want := stateOf(second.g, "group"), stateOf(first.g, "group"); got != want {
		t.Fatalf("restored aggregate holds %d groups, the saved one %d", got, want)
	}
	for _, batch := range batches[60:] {
		second.mustStep(map[string]Batch{"events": batch})
	}
	for _, table := range []string{"clicks", "per_hour"} {
		if got, want := second.rows(table), whole.rows(table); !slices.Equal(got, want) {
			t.Errorf("%s after a restart differs:\ngot  %v\nwant %v", table, got, want)
		}
	}
}

// TestWatermarkInPieces runs one epoch as several rounds, as the engine
// does for a large file: rows are judged against the watermark the epoch
// began with, so the pieces give what one Step gives.
func TestWatermarkInPieces(t *testing.T) {
	source := &memSource{name: "events", schema: schema("ts timestamp, page string, n int")}
	prog := compileT(t, clicksPipeline(source))
	timeAt := func(minutes int) row.Value {
		return row.Timestamp(watermarkStart.Add(time.Duration(minutes) * time.Minute))
	}
	opening := ins(source.schema, row.Make(timeAt(0), row.String("a"), row.Int(1)))
	pieces := []Batch{
		ins(source.schema, row.Make(timeAt(120), row.String("a"), row.Int(1))),
		ins(source.schema, row.Make(timeAt(30), row.String("b"), row.Int(2))),
	}
	once := newRunner(t, prog)
	once.mustStep(map[string]Batch{"events": opening})
	once.mustStep(map[string]Batch{"events": ins(source.schema, pieces[0].Rows[0].Row, pieces[1].Rows[0].Row)})

	split := newRunner(t, prog)
	split.mustStep(map[string]Batch{"events": opening})
	sourceID := split.sources["events"]
	rounds := split.g.StartSplit(map[dataflow.NodeID]bool{sourceID: true})
	for index, piece := range append(pieces, Batch{}) {
		last := index == len(pieces)
		result, err := rounds.Round(context.Background(), map[dataflow.NodeID]any{sourceID: piece}, last)
		if err != nil {
			t.Fatal(err)
		}
		for name, nodeID := range split.tables {
			if out, ok := result.Output(nodeID).(Batch); ok {
				for _, change := range out.Rows {
					split.state[name][change.Row] += change.Weight
				}
			}
		}
	}
	if got, want := split.rows("clicks"), once.rows("clicks"); len(want) != 3 || !slices.Equal(got, want) {
		t.Fatalf("in pieces the table kept\n%v\nwant, as in one Step,\n%v", got, want)
	}
}

// paymentsPipeline joins orders with the payments made within an hour of
// them; both streams carry a watermark five minutes behind.
func paymentsPipeline(t *testing.T) (*Program, *memSource, *memSource) {
	orderSource := &memSource{name: "order_feed", schema: schema("id int, ordered_at timestamp")}
	paymentSource := &memSource{name: "payment_feed", schema: schema("order_id int, paid_at timestamp, amount int")}
	orders := &Table{Name: "orders", Kind: StreamingTable, Query: Scan{Source: orderSource},
		Watermark: &Watermark{Column: "ordered_at", Delay: 5 * time.Minute}}
	payments := &Table{Name: "payments", Kind: StreamingTable, Query: Scan{Source: paymentSource},
		Watermark: &Watermark{Column: "paid_at", Delay: 5 * time.Minute}}
	orderedAt, paidAt := Col{Table: "o", Name: "ordered_at"}, Col{Table: "p", Name: "paid_at"}
	paid := mv("paid", Project{
		Input: Join{Kind: InnerJoin, Left: Scan{Table: "orders", Alias: "o"}, Right: Scan{Table: "payments", Alias: "p"},
			On: And(Eq(Col{Table: "o", Name: "id"}, Col{Table: "p", Name: "order_id"}),
				Between{X: paidAt, Lo: orderedAt, Hi: Add(orderedAt, Interval{Length: time.Hour})})},
		Items: []Item{{Expr: Col{Table: "o", Name: "id"}}, {Expr: Col{Table: "p", Name: "amount"}}}})
	return compileT(t, pipe(orders, payments, paid)), orderSource, paymentSource
}

// paymentBatch returns one minute of orders and payments.
func paymentBatch(orderSource, paymentSource *memSource, random *rand.Rand, epoch int) map[string]Batch {
	now := watermarkStart.Add(time.Duration(epoch) * time.Minute)
	var orderRows, paymentRows []row.Row
	for index := range 5 {
		orderID := int64(epoch*5 + index)
		orderRows = append(orderRows, row.Make(row.Int(orderID), row.Timestamp(now)))
		// A payment arrives in time order, for an order of the last
		// ninety minutes: two in three within the hour.
		paid := orderID - int64(5*random.IntN(90))
		paymentRows = append(paymentRows, row.Make(row.Int(max(paid, 0)), row.Timestamp(now), row.Int(int64(random.IntN(50)))))
	}
	return map[string]Batch{"order_feed": ins(orderSource.schema, orderRows...),
		"payment_feed": ins(paymentSource.schema, paymentRows...)}
}

// TestWatermarkJoinRestart restores a join that has dropped rows from its
// saved full state and deltas, and goes on as if it had never stopped.
func TestWatermarkJoinRestart(t *testing.T) {
	prog, orderSource, paymentSource := paymentsPipeline(t)
	batches := make([]map[string]Batch, 200)
	random := rand.New(rand.NewPCG(9, 10))
	for epoch := range batches {
		batches[epoch] = paymentBatch(orderSource, paymentSource, random, epoch)
	}
	whole := newRunner(t, prog)
	for _, batch := range batches {
		whole.mustStep(batch)
	}
	first := newRunner(t, prog)
	var saver snapshotter
	for _, batch := range batches[:120] {
		first.mustStep(batch)
		saver.save(t, first.g)
	}
	second := newRunner(t, prog)
	saver.restore(t, second.g)
	second.state = first.state
	if got, want := stateOf(second.g, "join"), stateOf(first.g, "join"); got != want {
		t.Fatalf("restored join holds %d keys, the saved one %d", got, want)
	}
	for _, batch := range batches[120:] {
		second.mustStep(batch)
	}
	if got, want := second.rows("paid"), whole.rows("paid"); !slices.Equal(got, want) {
		t.Fatalf("paid after a restart differs: %d rows, want %d", len(got), len(want))
	}
}

// TestWatermarkBoundsAnIntervalJoin joins orders with the payments made
// within an hour of them. Both streams carry a watermark, so the join
// drops an order once no payment can come for it, and a payment once no
// order can.
func TestWatermarkBoundsAnIntervalJoin(t *testing.T) {
	prog, orderSource, paymentSource := paymentsPipeline(t)
	if states := prog.Table("paid").State; len(states) != 1 || states[0].BoundBy != "payments.paid_at, orders.ordered_at" || states[0].GrowsWithInput {
		t.Errorf("the join's state is %+v, want it bounded by both watermarks", states)
	}
	run := newRunner(t, prog)
	random := rand.New(rand.NewPCG(5, 6))
	largest := 0
	var expired int64
	for epoch := range 300 {
		run.mustStep(paymentBatch(orderSource, paymentSource, random, epoch))
		largest = max(largest, stateOf(run.g, "join"))
		for _, node := range run.g.Nodes() {
			expired += run.last.Stats(node.ID()).State.Expired
		}
	}
	t.Logf("largest %d keys, %d rows dropped, %d pairs", largest, expired, len(run.state["paid"]))
	// The orders of the last 65 minutes and the payments of the last 5,
	// at five a minute.
	if largest > 400 {
		t.Errorf("the join held up to %d keys, want it bounded", largest)
	}
	if expired == 0 {
		t.Error("the join dropped no rows")
	}
	want := map[row.Row]int64{}
	for order, orderWeight := range run.state["orders"] {
		for payment, paymentWeight := range run.state["payments"] {
			if order.Get(0) != payment.Get(0) {
				continue
			}
			from, paidAt := order.Get(1).Time(), payment.Get(1).Time()
			if !paidAt.Before(from) && !paidAt.After(from.Add(time.Hour)) {
				want[row.Make(order.Get(0), payment.Get(2))] += orderWeight * paymentWeight
			}
		}
	}
	if got, wantRows := run.rows("paid"), bagText(want); !slices.Equal(got, wantRows) {
		t.Fatalf("paid differs from a full recompute (%d rows, want %d)", len(got), len(wantRows))
	}
}

// TestWatermarkBoundsDistinct keeps the distinct (minute, user) pairs of a
// stream: a pair whose minute the watermark has passed cannot come again.
func TestWatermarkBoundsDistinct(t *testing.T) {
	source := &memSource{name: "events", schema: schema("ts timestamp, page string, n int")}
	clicks := &Table{Name: "clicks", Kind: StreamingTable, Query: Scan{Source: source},
		Watermark: &Watermark{Column: "ts", Delay: 10 * time.Minute}}
	visits := mv("visits", Distinct{Input: Project{Input: Scan{Table: "clicks"},
		Items: []Item{{Expr: Fn("date_trunc", V("minute"), C("ts")), Name: "minute"}, {Expr: C("page")}}}})
	run := newRunner(t, compileT(t, pipe(clicks, visits)))
	random := rand.New(rand.NewPCG(7, 8))
	largest := 0
	for epoch := range 300 {
		run.mustStep(map[string]Batch{"events": clickBatch(source.schema, random, epoch)})
		largest = max(largest, stateOf(run.g, "distinct"))
	}
	t.Logf("largest %d rows, %d visits", largest, len(run.state["visits"]))
	if largest > 4*30 {
		t.Errorf("DISTINCT held up to %d rows, want at most %d", largest, 4*30)
	}
	want := map[string]bool{}
	for click := range run.state["clicks"] {
		minute := row.Timestamp(click.Get(0).Time().Truncate(time.Minute))
		want[row.Make(minute, click.Get(1)).String()] = true
	}
	got := run.rows("visits")
	if wantRows := slices.Sorted(maps.Keys(want)); !slices.Equal(got, wantRows) {
		t.Fatalf("visits differs from a full recompute (%d rows, want %d)", len(got), len(wantRows))
	}
}

func TestWatermarkErrors(t *testing.T) {
	source := &memSource{name: "events", schema: schema("ts timestamp, page string, n int")}
	cases := []struct {
		table *Table
		want  string
	}{
		{&Table{Name: "t", Kind: StreamingTable, Query: Scan{Source: source}, Watermark: &Watermark{Column: "page"}},
			"the column is STRING, want TIMESTAMP or DATE"},
		{&Table{Name: "t", Kind: StreamingTable, Query: Scan{Source: source}, Watermark: &Watermark{Column: "nope"}},
			"WATERMARK"},
		{&Table{Name: "t", Kind: MaterializedView, Query: Scan{Source: source}, Watermark: &Watermark{Column: "ts"}},
			"WATERMARK needs a streaming table"},
		{&Table{Name: "t", Kind: StreamingTable, Query: Scan{Source: source}, Watermark: &Watermark{Column: "ts", Delay: -time.Second}},
			"the delay is negative"},
	}
	for _, testCase := range cases {
		_, err := Compile(context.Background(), pipe(testCase.table))
		if err == nil || !strings.Contains(err.Error(), testCase.want) {
			t.Errorf("got %v, want an error with %q", err, testCase.want)
		}
	}
}

// TestLateRowsQuarantined holds the late rows of a table back for its
// quarantine table, judged against the watermark the epoch began with,
// before any expectation sees them.
func TestLateRowsQuarantined(t *testing.T) {
	source := &memSource{name: "events", schema: schema("ts timestamp, page string, n int")}
	clicks := &Table{Name: "clicks", Kind: StreamingTable, Query: Scan{Source: source},
		Watermark:    &Watermark{Column: "ts", Delay: 10 * time.Minute},
		Properties:   map[string]string{LateRowsProperty: "quarantine"},
		Expectations: []Expectation{{Name: "small", Cond: Lt(C("n"), V(int64(100))), Policy: dataflow.Fail}}}
	run := newRunner(t, compileT(t, pipe(clicks)))
	timeAt := func(minutes int) row.Value {
		return row.Timestamp(watermarkStart.Add(time.Duration(minutes) * time.Minute))
	}
	run.mustStep(map[string]Batch{"events": ins(source.schema, row.Make(timeAt(60), row.String("a"), row.Int(1)))})
	run.mustStep(map[string]Batch{"events": ins(source.schema,
		row.Make(timeAt(70), row.String("b"), row.Int(2)),
		row.Make(timeAt(49), row.String("late"), row.Int(500)),
		row.Make(row.Null(), row.String("null"), row.Int(4)))})
	var held []string
	for _, table := range run.g.Tables() {
		for _, heldRow := range table.Quarantined() {
			held = append(held, fmt.Sprint(heldRow.Rules))
		}
	}
	if !slices.Equal(held, []string{"[watermark]", "[watermark]"}) {
		t.Errorf("held back %v, want the two late rows under the rule watermark", held)
	}
	if got := run.rows("clicks"); len(got) != 2 {
		t.Errorf("clicks = %v, want the two rows in time", got)
	}
}

func TestLateRowsErrors(t *testing.T) {
	source := &memSource{name: "events", schema: schema("ts timestamp, page string, n int")}
	cases := []struct {
		table *Table
		want  string
	}{
		{&Table{Name: "t", Kind: StreamingTable, Query: Scan{Source: source},
			Properties: map[string]string{LateRowsProperty: "quarantine"}}, "needs a WATERMARK FOR"},
		{&Table{Name: "t", Kind: StreamingTable, Query: Scan{Source: source}, Watermark: &Watermark{Column: "ts"},
			Properties: map[string]string{LateRowsProperty: "keep"}}, "want drop or quarantine"},
		{&Table{Name: "t", Kind: StreamingTable, Query: Scan{Source: source}, Watermark: &Watermark{Column: "ts"},
			Properties:   map[string]string{LateRowsProperty: "quarantine"},
			Expectations: []Expectation{{Name: "watermark", Cond: IsNotNull(C("page")), Policy: dataflow.Drop}}}, "choose another"},
		{&Table{Name: "t", Kind: StreamingTable, Query: Scan{Source: source}, Watermark: &Watermark{Column: "ts"},
			Properties: map[string]string{LateRowsProperty: "quarantine"},
			Gates:      []Gate{{Name: "watermark", Cond: Call{Name: "range", Args: []Expr{C("n"), Lit{Value: row.Int(0)}, Lit{Value: row.Int(9)}}}, Grading: FailOnly()}}}, "choose another"},
	}
	for _, testCase := range cases {
		_, err := Compile(context.Background(), pipe(testCase.table))
		if err == nil || !strings.Contains(err.Error(), testCase.want) {
			t.Errorf("got %v, want an error with %q", err, testCase.want)
		}
	}
}
