package partitionexec

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/uhstray-io/stream/internal/dataflow"
	"github.com/uhstray-io/stream/plan"
	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/zset"
)

// TestPartitionsMatchOneGraph runs random epochs with retractions on one
// graph, as the engine does, and on several layouts. Every delta of every
// table must be the same Z-set as that of the one graph, and the same bytes
// in every layout.
func TestPartitionsMatchOneGraph(t *testing.T) {
	for seed := range uint64(10) {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			sources := newWorld(seed, 9, 14)
			pipeline := sources.pipeline("")
			one := newSingle(t, pipeline)
			random := rand.New(rand.NewPCG(seed, 3))
			layouts := []Layout{mustEven(t, 1, 1), mustEven(t, 4, 1), mustEven(t, 4, 3), mustEven(t, 16, 8), shuffled(random, 7, 3)}
			executors := make([]*Executor, len(layouts))
			for index, layout := range layouts {
				executors[index] = mustNew(t, pipeline, layout)
			}
			for epoch := range 9 {
				want := one.step(t, sources.epoch(epoch))
				var first *Result
				for index, executor := range executors {
					result, err := executor.Step(t.Context(), sources.epoch(epoch))
					if err != nil {
						t.Fatal(err)
					}
					if first == nil {
						first = result
					}
					for place, delta := range result.Deltas {
						where := fmt.Sprintf("epoch %d, table %s, layout %v", epoch, delta.Table, layouts[index])
						plain := want[delta.Table]
						if !zset.Equal(delta.Rows, plain.Rows) {
							t.Fatalf("%s: not the delta of one graph: %s", where, difference(delta.Rows, plain.Rows))
						}
						if !slices.Equal(delta.Rows, first.Deltas[place].Rows) {
							t.Fatalf("%s: other bytes than layout %v: %s", where, layouts[0], difference(delta.Rows, first.Deltas[place].Rows))
						}
						if !delta.Schema.Equal(plain.Schema) {
							t.Fatalf("%s: schema %v, want %v", where, delta.Schema, plain.Schema)
						}
						if !slices.Equal(delta.Expectations, one.counts[delta.Table]) {
							t.Fatalf("%s: expectations %v, want %v", where, delta.Expectations, one.counts[delta.Table])
						}
					}
				}
			}
		})
	}
}

// TestStreamsKeepTheirOrder checks that a streaming table of rows that met
// no keyed operator is written in the very order of one graph.
func TestStreamsKeepTheirOrder(t *testing.T) {
	sources := newWorld(5, 6, 60)
	pipeline := sources.pipeline("")
	one, parts := newSingle(t, pipeline), mustNew(t, pipeline, mustEven(t, 5, 2))
	checked := map[string]bool{"events": false, "twice": false, "by_name": false}
	for epoch := range 6 {
		want := one.step(t, sources.epoch(epoch))
		result, err := parts.Step(t.Context(), sources.epoch(epoch))
		if err != nil {
			t.Fatal(err)
		}
		for _, delta := range result.Deltas {
			if _, ordered := checked[delta.Table]; !ordered {
				continue
			}
			if !slices.Equal(delta.Rows, want[delta.Table].Rows) {
				t.Fatalf("epoch %d, table %s: %s", epoch, delta.Table, difference(delta.Rows, want[delta.Table].Rows))
			}
			checked[delta.Table] = checked[delta.Table] || len(delta.Rows) > 1
		}
	}
	for name, seen := range checked {
		if !seen {
			t.Errorf("table %s had no rows to put in order", name)
		}
	}
}

// TestPartitionsMatchFromScratch compares what the tables hold after many
// small epochs with retractions with one graph that reads what is left of
// the input in one epoch.
func TestPartitionsMatchFromScratch(t *testing.T) {
	sources := newWorld(21, 12, 20)
	pipeline := sources.pipeline("")
	parts := mustNew(t, pipeline, mustEven(t, 6, 3))
	held := map[string]map[row.Row]int64{}
	whole := map[string]plan.Batch{}
	for epoch := range 12 {
		batches := sources.epoch(epoch)
		result, err := parts.Step(t.Context(), batches)
		if err != nil {
			t.Fatal(err)
		}
		for _, delta := range result.Deltas {
			if held[delta.Table] == nil {
				held[delta.Table] = map[row.Row]int64{}
			}
			zset.Integrate(held[delta.Table], delta.Rows)
		}
		for name, batch := range batches {
			whole[name] = plan.Batch{Schema: batch.Schema, Rows: zset.Concat(whole[name].Rows, batch.Rows)}
		}
	}
	for _, source := range sources.all() {
		if source.changes { // events are not added together: their order counts
			whole[source.name] = plan.Batch{Schema: source.schema, Rows: zset.Consolidate(whole[source.name].Rows)}
		}
	}
	for name, batch := range newSingle(t, pipeline).step(t, whole) {
		if name == "looked_up" {
			continue // it joins with the people there were in each epoch
		}
		want := zset.ToMap(batch.Rows)
		if len(zset.Diff(held[name], want)) > 0 || len(want) == 0 {
			t.Errorf("table %s: %d rows after the epochs, %d from scratch: %v", name, len(held[name]), len(want), zset.Diff(want, held[name]))
		}
	}
}

// TestRowsOfAGroupComeInOneOrder checks that an aggregate over the output of
// another keyed operator adds up the rows of a group in the same order in
// every layout, also with another number of slots. The sum of floating-point
// numbers depends on it, which integers do not show, so a function in the
// aggregate writes the order down.
func TestRowsOfAGroupComeInOneOrder(t *testing.T) {
	sources := newWorld(12, 5, 60)
	var mutex sync.Mutex
	var heard map[string][]string
	listen := &plan.Func{Name: "listen", Args: []row.Kind{row.KindInt, row.KindString, row.KindInt}, Result: row.KindInt,
		Call: func(arguments []row.Value) row.Value {
			mutex.Lock()
			defer mutex.Unlock()
			group := arguments[0].String()
			heard[group] = append(heard[group], fmt.Sprint(arguments[1], arguments[2]))
			return arguments[2]
		}}
	pipeline := &plan.Pipeline{Name: "order", Parallelism: 1, Tables: []*plan.Table{
		view("sums", grouped(plan.Scan{Source: sources.orders}, "person", sum("amount"), count("rows"))),
		view("again", grouped(plan.Scan{Table: "sums"}, "rows", plan.Agg{Func: plan.AggSum, Name: "total",
			Args: []plan.Expr{plan.UDF{Fn: listen, Args: []plan.Expr{plan.C("rows"), plan.C("person"), plan.C("total")}}}}))}}
	var first map[string][]string
	for _, layout := range []Layout{mustEven(t, 1, 1), mustEven(t, 4, 2), mustEven(t, 13, 3)} {
		heard = map[string][]string{}
		executor := mustNew(t, pipeline, layout)
		for epoch := range 5 {
			if _, err := executor.Step(t.Context(), batchesOf(epoch, sources.orders)); err != nil {
				t.Fatal(err)
			}
		}
		if first == nil {
			first = heard
		}
		if len(heard) < 3 || !maps.EqualFunc(heard, first, slices.Equal) {
			t.Errorf("layout %v: the rows of a group came in another order:\n%v\n%v", layout, heard, first)
		}
	}
}

// TestAssignBetweenEpochs changes the number of partitions and the slots of
// each before every epoch.
func TestAssignBetweenEpochs(t *testing.T) {
	sources := newWorld(8, 10, 30)
	pipeline := sources.pipeline("")
	fixed, moving := mustNew(t, pipeline, mustEven(t, 9, 1)), mustNew(t, pipeline, mustEven(t, 9, 2))
	random := rand.New(rand.NewPCG(1, 1))
	for epoch := range 10 {
		layout := shuffled(random, 9, 1+random.IntN(6))
		if err := moving.Assign(layout); err != nil {
			t.Fatal(err)
		}
		want, err := fixed.Step(t.Context(), sources.epoch(epoch))
		if err != nil {
			t.Fatal(err)
		}
		got, err := moving.Step(t.Context(), sources.epoch(epoch))
		if err != nil {
			t.Fatal(err)
		}
		for place, delta := range got.Deltas {
			if !slices.Equal(delta.Rows, want.Deltas[place].Rows) {
				t.Fatalf("epoch %d, table %s, layout %v: %s", epoch, delta.Table, layout, difference(delta.Rows, want.Deltas[place].Rows))
			}
		}
	}
	if err := moving.Assign(mustEven(t, 8, 2)); !errors.Is(err, ErrLayout) {
		t.Errorf("another number of slots gave %v", err)
	}
}

// TestLargeBatchesOnAnyCores uses batches large enough for the operators to
// split their own work too, on one core and on two.
func TestLargeBatchesOnAnyCores(t *testing.T) {
	const rows = 36_000
	sources := newWorld(2, 2, rows)
	// Without the joins of everything with everything, which are too large.
	keep := []string{"inner", "per_person", "pairs", "events", "current", "histogram", "twice"}
	pipeline := sources.pipeline("")
	pipeline.Tables = slices.DeleteFunc(pipeline.Tables, func(table *plan.Table) bool { return !slices.Contains(keep, table.Name) })
	one := newSingle(t, pipeline)
	plain := []map[string]plan.Batch{one.step(t, sources.epoch(0)), one.step(t, sources.epoch(1))}
	var first []*Result
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(0))
	for _, cores := range []int{1, 2} {
		runtime.GOMAXPROCS(cores)
		for _, layout := range []Layout{mustEven(t, 1, 1), mustEven(t, 4, 2)} {
			executor := mustNew(t, pipeline, layout)
			for epoch := range 2 {
				result, err := executor.Step(t.Context(), sources.epoch(epoch))
				if err != nil {
					t.Fatal(err)
				}
				if len(first) == epoch {
					first = append(first, result)
				}
				for place, delta := range result.Deltas {
					if !slices.Equal(delta.Rows, first[epoch].Deltas[place].Rows) {
						t.Errorf("%d cores, layout %v, table %s: other bytes", cores, layout, delta.Table)
					}
					if !zset.Equal(delta.Rows, plain[epoch][delta.Table].Rows) {
						t.Errorf("%d cores, layout %v, table %s: not the delta of one graph", cores, layout, delta.Table)
					}
				}
			}
		}
	}
}

// TestRowsReachEverySlot checks that the work is really divided: every slot
// of a pipeline with many keys holds state, and none holds most of it.
func TestRowsReachEverySlot(t *testing.T) {
	sources := newWorld(4, 1, 4000)
	pipeline := &plan.Pipeline{Name: "spread", Parallelism: 1, Tables: []*plan.Table{
		view("sums", grouped(plan.Scan{Source: sources.orders}, "person", sum("amount")))}}
	executor := mustNew(t, pipeline, mustEven(t, 8, 2))
	result, err := executor.Step(t.Context(), batchesOf(0, sources.orders))
	if err != nil {
		t.Fatal(err)
	}
	total := 0
	for slot, graph := range executor.slots {
		for _, node := range graph.Nodes() {
			if !node.Stateful() {
				continue
			}
			size := node.(dataflow.StateSizer).StateSize()
			total += size
			if size < 100 || size > 400 {
				t.Errorf("slot %d holds %d groups of about 1700", slot, size)
			}
		}
	}
	if total != len(result.Deltas[0].Rows) {
		t.Errorf("the slots hold %d groups, and the table has %d", total, len(result.Deltas[0].Rows))
	}
	if sent := result.Work[0].Sent + result.Work[1].Sent; sent != int64(len(sources.orders.batches[0].Rows)) {
		t.Errorf("%d rows were sent, want each row once", sent)
	}
}

// TestFailedEpoch checks that an epoch that fails in one slot ends in all of
// them, and that the executor is not used after it.
func TestFailedEpoch(t *testing.T) {
	sources := newWorld(1, 2, 40)
	feed := plan.Scan{Source: sources.feed}
	boom := &plan.Func{Name: "boom", Args: []row.Kind{row.KindString}, Result: row.KindString,
		Call: func(arguments []row.Value) row.Value { panic("no " + arguments[0].String()) }}
	tables := map[string]*plan.Table{
		"rule": streaming("strict", feed, plan.Expectation{Name: "never", Cond: plan.Ne(plan.C("city"), plan.V("city-1")), Policy: plan.Fail}),
		"key panics": view("strict", plan.Aggregate{Input: feed, Aggs: []plan.Agg{count("rows")},
			Keys: []plan.Item{{Expr: plan.UDF{Fn: boom, Args: []plan.Expr{plan.C("city")}}, Name: "key"}}}),
		"row panics": view("strict", plan.Project{Input: feed, Items: []plan.Item{{Expr: plan.UDF{Fn: boom, Args: []plan.Expr{plan.C("city")}}, Name: "city"}}}),
	}
	for name, table := range tables {
		t.Run(name, func(t *testing.T) {
			pipeline := &plan.Pipeline{Name: "fails", Parallelism: 1, Tables: []*plan.Table{table,
				view("beside", grouped(plan.Scan{Source: sources.orders}, "person", count("rows")))}}
			executor := mustNew(t, pipeline, mustEven(t, 8, 4))
			_, err := executor.Step(t.Context(), batchesOf(0, sources.orders, sources.feed))
			if err == nil {
				t.Fatal("the epoch did not fail")
			}
			var broken *dataflow.ExpectationError
			if name == "rule" && (!errors.As(err, &broken) || broken.Expectation != "never") {
				t.Errorf("the error is %v", err)
			}
			if name != "rule" && !strings.Contains(err.Error(), "panic: no city-") {
				t.Errorf("the error is %v", err)
			}
			if _, err := executor.Step(t.Context(), batchesOf(1, sources.orders, sources.feed)); !errors.Is(err, ErrBroken) {
				t.Errorf("the next epoch gave %v", err)
			}
		})
	}
	t.Run("canceled", func(t *testing.T) {
		executor := mustNew(t, sources.pipeline(""), mustEven(t, 8, 4))
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		if _, err := executor.Step(ctx, sources.epoch(0)); !errors.Is(err, context.Canceled) {
			t.Errorf("a canceled epoch gave %v", err)
		}
	})
	t.Run("unknown source", func(t *testing.T) {
		executor := mustNew(t, sources.pipeline(""), mustEven(t, 2, 1))
		if _, err := executor.Step(t.Context(), map[string]plan.Batch{"nobody": {}}); err == nil {
			t.Error("a batch of an unknown source was taken")
		}
		if _, err := executor.Step(t.Context(), sources.epoch(0)); err != nil {
			t.Errorf("nothing ran, but the next epoch gave %v", err)
		}
	})
}

// TestUnsupported checks that what would give a wrong answer is refused, and
// that the harmless neighbour of each is not.
func TestUnsupported(t *testing.T) {
	sources := newWorld(1, 1, 1)
	feed, orders, people := plan.Scan{Source: sources.feed}, plan.Scan{Source: sources.orders}, plan.Scan{Source: sources.people}
	today := plan.Fn("current_date")
	unsteady := plan.UDF{Fn: &plan.Func{Name: "dice", Result: row.KindInt, Volatile: true, Call: func([]row.Value) row.Value { return row.Int(4) }}}
	byKey := func(key plan.Expr) plan.Node {
		return plan.Aggregate{Input: orders, Keys: []plan.Item{{Expr: key, Name: "key"}}, Aggs: []plan.Agg{count("rows")}}
	}
	changes := func(query plan.Node) *plan.Table {
		return &plan.Table{Name: "out", Kind: plan.AutoCDC, Query: query, CDC: &plan.CDC{Keys: []string{"person"}, Sequence: plan.C("place")}}
	}
	gated := view("out", orders)
	gated.Gates = []plan.Gate{{Name: "some", Cond: plan.Gt(plan.Fn("row_count"), plan.V(0)), Policy: plan.Fail}}
	contracted := view("out", orders)
	contracted.Contract = &plan.Contract{}
	exported := view("out", orders)
	exported.Sinks = []plan.Sink{nowhere{}}
	refused := map[string]*plan.Table{
		"gate": gated, "contract": contracted, "sink": exported,
		"quarantine":         streaming("out", feed, plan.Expectation{Name: "some", Cond: plan.IsNotNull(plan.C("city")), Policy: plan.Quarantine}),
		"volatile group":     view("out", byKey(today)),
		"volatile in case":   view("out", byKey(plan.Case{Whens: []plan.When{{Cond: plan.IsNull(plan.C("city")), Then: plan.Fn("NOW")}}})),
		"volatile function":  view("out", &plan.Filter{Input: byKey(plan.Add(plan.C("amount"), unsteady)), Cond: plan.Gt(plan.C("rows"), plan.V(1))}),
		"volatile join":      view("out", plan.Join{Left: orders, Right: people, Kind: plan.InnerJoin, On: plan.And(plan.Eq(plan.C("orders.person"), plan.C("people.person")), plan.Eq(plan.C("orders.amount"), unsteady))}),
		"changes after join": changes(plan.Join{Left: feed, Right: people, Kind: plan.InnerJoin, Lookup: true, On: plan.Eq(plan.C("feed.person"), plan.C("people.person"))}),
	}
	// The join gives two columns named person, so it is cut down to one.
	refused["changes after join"].Query = plan.Project{Input: refused["changes after join"].Query, Items: []plan.Item{column("feed.person"), column("feed.place")}}
	for name, table := range refused {
		t.Run(name, func(t *testing.T) {
			_, err := New(t.Context(), &plan.Pipeline{Name: "refused", Tables: []*plan.Table{table}}, mustEven(t, 4, 2))
			if !errors.Is(err, ErrUnsupported) {
				t.Errorf("New gave %v", err)
			}
		})
	}
	allowed := view("out", plan.Project{Input: orders, Items: []plan.Item{column("person"), {Expr: today, Name: "today"}}})
	if _, err := New(t.Context(), &plan.Pipeline{Name: "allowed", Tables: []*plan.Table{allowed}}, mustEven(t, 4, 2)); err != nil {
		t.Errorf("a volatile column that is no key is refused: %v", err)
	}
}

type nowhere struct{}

func (nowhere) Name() string                                     { return "nowhere" }
func (nowhere) Commit(context.Context, uint64, plan.Batch) error { return nil }
