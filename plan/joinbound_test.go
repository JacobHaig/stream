package plan

import (
	"math/rand/v2"
	"slices"
	"testing"
	"time"

	"github.com/uhstray-io/stream/row"
)

// boundedJoin is one join of orders and payments that a watermark bounds.
type boundedJoin struct {
	name string
	kind JoinKind
	// within says the join pairs an order with the payments made in the
	// hour after it (a range, kept as a residual). Otherwise it pairs an
	// order with the payments made in the same minute (an equality of
	// keys, with no residual).
	within bool
}

// matches is the join condition of the case, for the full recompute.
func (joining boundedJoin) matches(order, payment row.Row) bool {
	if order.Get(0).IsNull() || order.Get(0) != payment.Get(0) {
		return false
	}
	orderedAt, paidAt := order.Get(1).Time(), payment.Get(1).Time()
	if joining.within {
		return !paidAt.Before(orderedAt) && !paidAt.After(orderedAt.Add(time.Hour))
	}
	return orderedAt.Truncate(time.Minute).Equal(paidAt.Truncate(time.Minute))
}

// pipeline returns the orders and payments streams, each with a watermark
// five minutes behind, and the join over them as a materialized view.
func (joining boundedJoin) pipeline(t *testing.T) (*Program, *memSource, *memSource) {
	orderSource := &memSource{name: "order_feed", schema: schema("id int, ordered_at timestamp")}
	paymentSource := &memSource{name: "payment_feed", schema: schema("order_id int, paid_at timestamp, amount int")}
	orders := &Table{Name: "orders", Kind: StreamingTable, Query: Scan{Source: orderSource},
		Watermark: &Watermark{Column: "ordered_at", Delay: 5 * time.Minute}}
	payments := &Table{Name: "payments", Kind: StreamingTable, Query: Scan{Source: paymentSource},
		Watermark: &Watermark{Column: "paid_at", Delay: 5 * time.Minute}}
	orderedAt, paidAt := Col{Table: "o", Name: "ordered_at"}, Col{Table: "p", Name: "paid_at"}
	on := And(Eq(Col{Table: "o", Name: "id"}, Col{Table: "p", Name: "order_id"}),
		Eq(Fn("date_trunc", V("minute"), orderedAt), Fn("date_trunc", V("minute"), paidAt)))
	if joining.within {
		on = And(Eq(Col{Table: "o", Name: "id"}, Col{Table: "p", Name: "order_id"}),
			Between{X: paidAt, Lo: orderedAt, Hi: Add(orderedAt, Interval{Length: time.Hour})})
	}
	join := Join{Kind: joining.kind, Left: Scan{Table: "orders", Alias: "o"}, Right: Scan{Table: "payments", Alias: "p"}, On: on}
	return compileT(t, pipe(orders, payments, mv("joined", join))), orderSource, paymentSource
}

// recompute joins the orders and payments the tables kept, from scratch.
func (joining boundedJoin) recompute(orders, payments map[row.Row]int64) []string {
	out := map[row.Row]int64{}
	nulls := func(width int) row.Row {
		values := make([]row.Value, width)
		for index := range values {
			values[index] = row.Null()
		}
		return row.Make(values...)
	}
	matchedPayments := map[row.Row]bool{}
	for order, orderWeight := range orders {
		matched := false
		for payment, paymentWeight := range payments {
			if !joining.matches(order, payment) {
				continue
			}
			matched = true
			matchedPayments[payment] = true
			if joining.kind != SemiJoin && joining.kind != AntiJoin {
				out[row.Concat(order, 2, payment)] += orderWeight * paymentWeight
			}
		}
		switch {
		case joining.kind == SemiJoin && matched, joining.kind == AntiJoin && !matched:
			out[order] += orderWeight
		case !matched && (joining.kind == LeftJoin || joining.kind == FullJoin):
			out[row.Concat(order, 2, nulls(3))] += orderWeight
		}
	}
	if joining.kind == RightJoin || joining.kind == FullJoin {
		for payment, paymentWeight := range payments {
			if !matchedPayments[payment] {
				out[row.Concat(nulls(2), 2, payment)] += paymentWeight
			}
		}
	}
	return bagText(out)
}

// boundedJoinBatch returns one minute of orders and payments. A payment is
// for an order of the last ninety minutes, made now, so about two in three
// of them fall within the hour; some are for an order of this minute.
func boundedJoinBatch(orderSource, paymentSource *memSource, random *rand.Rand, epoch int) map[string]Batch {
	now := watermarkStart.Add(time.Duration(epoch) * time.Minute)
	var orderRows, paymentRows []row.Row
	for index := range 4 {
		orderID := int64(epoch*4 + index)
		orderRows = append(orderRows, row.Make(row.Int(orderID), row.Timestamp(now)))
		back := 4 * random.IntN(90)
		if random.IntN(3) == 0 {
			back = 0
		}
		paymentRows = append(paymentRows, row.Make(row.Int(max(orderID-int64(back), 0)), row.Timestamp(now.Add(time.Duration(random.IntN(30))*time.Second)), row.Int(int64(random.IntN(50)))))
	}
	return map[string]Batch{"order_feed": ins(orderSource.schema, orderRows...),
		"payment_feed": ins(paymentSource.schema, paymentRows...)}
}

var boundedJoins = []boundedJoin{
	{"left within an hour", LeftJoin, true},
	{"right within an hour", RightJoin, true},
	{"full within an hour", FullJoin, true},
	{"semi within an hour", SemiJoin, true},
	{"anti within an hour", AntiJoin, true},
	{"left in the same minute", LeftJoin, false},
	{"full in the same minute", FullJoin, false},
	{"semi in the same minute", SemiJoin, false},
	{"anti in the same minute", AntiJoin, false},
}

// TestWatermarkBoundsOuterJoins runs each outer, semi and anti join over
// a long stream and compares it with a full recompute of the rows the
// tables kept, all along. The state stays bounded.
func TestWatermarkBoundsOuterJoins(t *testing.T) {
	for _, joining := range boundedJoins {
		t.Run(joining.name, func(t *testing.T) {
			prog, orderSource, paymentSource := joining.pipeline(t)
			if states := prog.Table("joined").State; len(states) != 1 || states[0].BoundBy == "" || states[0].GrowsWithInput {
				t.Errorf("the join's state is %+v, want it bounded by both watermarks", states)
			}
			run := newRunner(t, prog)
			random := rand.New(rand.NewPCG(21, uint64(joining.kind)))
			largest := 0
			var expired int64
			for epoch := range 240 {
				run.mustStep(boundedJoinBatch(orderSource, paymentSource, random, epoch))
				size := 0
				for _, node := range run.g.Nodes() {
					expired += run.last.Stats(node.ID()).State.Expired
					size += stateOf(run.g, node.Label())
				}
				largest = max(largest, size)
				if epoch%40 == 39 {
					if got, want := run.rows("joined"), joining.recompute(run.state["orders"], run.state["payments"]); !slices.Equal(got, want) {
						t.Fatalf("epoch %d: the join differs from a full recompute (%d rows, want %d)\ngot  %v\nwant %v", epoch, len(got), len(want), got, want)
					}
				}
			}
			t.Logf("largest state %d, %d rows dropped, %d rows out", largest, expired, len(run.state["joined"]))
			if expired == 0 {
				t.Error("the join dropped no rows")
			}
			// Orders of the last 65 minutes, payments of the last 5, at
			// four a minute each, counted more than once by stateOf.
			if largest > 4000 {
				t.Errorf("the state reached %d, want it bounded", largest)
			}
		})
	}
}

// TestWatermarkOuterJoinRestart restores a full join that has dropped rows
// and held some back, and goes on as if it had never stopped.
func TestWatermarkOuterJoinRestart(t *testing.T) {
	for _, joining := range []boundedJoin{{"full", FullJoin, true}, {"anti", AntiJoin, true}} {
		t.Run(joining.name, func(t *testing.T) {
			prog, orderSource, paymentSource := joining.pipeline(t)
			batches := make([]map[string]Batch, 200)
			random := rand.New(rand.NewPCG(23, 24))
			for epoch := range batches {
				batches[epoch] = boundedJoinBatch(orderSource, paymentSource, random, epoch)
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
			for _, batch := range batches[120:] {
				second.mustStep(batch)
			}
			if got, want := second.rows("joined"), whole.rows("joined"); !slices.Equal(got, want) {
				t.Fatalf("joined after a restart differs: %d rows, want %d", len(got), len(want))
			}
		})
	}
}

// A WHERE over an outer join filters the null-padded rows too, so it gives
// the join no bound.
func TestOuterJoinTakesNoBoundFromWhere(t *testing.T) {
	orderSource := &memSource{name: "order_feed", schema: schema("id int, ordered_at timestamp")}
	paymentSource := &memSource{name: "payment_feed", schema: schema("order_id int, paid_at timestamp, amount int")}
	orders := &Table{Name: "orders", Kind: StreamingTable, Query: Scan{Source: orderSource},
		Watermark: &Watermark{Column: "ordered_at", Delay: 5 * time.Minute}}
	payments := &Table{Name: "payments", Kind: StreamingTable, Query: Scan{Source: paymentSource},
		Watermark: &Watermark{Column: "paid_at", Delay: 5 * time.Minute}}
	orderedAt, paidAt := Col{Table: "o", Name: "ordered_at"}, Col{Table: "p", Name: "paid_at"}
	join := Join{Kind: LeftJoin, Left: Scan{Table: "orders", Alias: "o"}, Right: Scan{Table: "payments", Alias: "p"},
		On: Eq(Col{Table: "o", Name: "id"}, Col{Table: "p", Name: "order_id"})}
	where := Filter{Input: join, Cond: Between{X: paidAt, Lo: orderedAt, Hi: Add(orderedAt, Interval{Length: time.Hour})}}
	prog := compileT(t, pipe(orders, payments, mv("joined", where)))
	if states := prog.Table("joined").State; len(states) != 1 || states[0].BoundBy != "" || !states[0].GrowsWithInput {
		t.Errorf("the join's state is %+v, want it unbounded", states)
	}
}

// TestWatermarkBoundsJoinsOnDisk runs an inner and a full join with their
// state on disk: they drop the rows the watermark has passed as the
// in-memory joins do, now and then rather than every epoch, and give the
// same rows.
func TestWatermarkBoundsJoinsOnDisk(t *testing.T) {
	for _, joining := range []boundedJoin{{"inner", InnerJoin, true}, {"full", FullJoin, true}, {"left in the same minute", LeftJoin, false}} {
		t.Run(joining.name, func(t *testing.T) {
			prog, orderSource, paymentSource := joining.pipeline(t)
			run := newRunner(t, prog)
			if err := run.g.UseSpine(t.TempDir(), 64<<20); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { run.g.Close() })
			random := rand.New(rand.NewPCG(25, 26))
			var expired int64
			largest := 0
			for epoch := range 240 {
				run.mustStep(boundedJoinBatch(orderSource, paymentSource, random, epoch))
				for _, node := range run.g.Nodes() {
					expired += run.last.Stats(node.ID()).State.Expired
				}
				if epoch > 100 {
					largest = max(largest, stateOf(run.g, "join")+stateOf(run.g, "full_join")+stateOf(run.g, "left_join"))
				}
			}
			t.Logf("largest %d keys after the first 100 epochs, %d rows dropped", largest, expired)
			if run.g.SpineStats().Adds == 0 {
				t.Fatal("the join did not keep its state on disk")
			}
			if expired == 0 {
				t.Fatal("the join on disk dropped no rows")
			}
			if largest > 600 {
				t.Errorf("the join on disk held up to %d keys, want it bounded", largest)
			}
			if got, want := run.rows("joined"), joining.recompute(run.state["orders"], run.state["payments"]); !slices.Equal(got, want) {
				t.Fatalf("the join on disk differs from a full recompute (%d rows, want %d)", len(got), len(want))
			}
		})
	}
}
