package partitionexec

import (
	"context"
	"fmt"
	"math/rand/v2"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/uhstray-io/stream/internal/dataflow"
	"github.com/uhstray-io/stream/plan"
	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/zset"
)

// scripted is a source with a fixed list of batches. An offset is how many
// of them have been read, and one epoch reads one of them.
type scripted struct {
	name    string
	schema  *row.Schema
	changes bool // it can retract
	greedy  bool // one epoch reads all that is there
	batches []plan.Batch
	arrived int // how many of them are there
}

func (source *scripted) Name() string                                { return source.name }
func (source *scripted) Schema(context.Context) (*row.Schema, error) { return source.schema, nil }
func (source *scripted) AppendOnly() bool                            { return !source.changes }

func position(offset []byte) int {
	count, _ := strconv.Atoi(string(offset))
	return count
}

func (source *scripted) Latest(_ context.Context, from []byte) ([]byte, error) {
	if position(from) >= source.arrived {
		return from, nil
	}
	if source.greedy {
		return []byte(strconv.Itoa(source.arrived)), nil
	}
	return []byte(strconv.Itoa(position(from) + 1)), nil
}

func (source *scripted) Read(_ context.Context, from, upto []byte) (plan.Batch, error) {
	whole := plan.Batch{Schema: source.schema}
	for _, batch := range source.batches[position(from):position(upto)] {
		whole.Rows = append(whole.Rows, batch.Rows...)
	}
	return whole, nil
}

func schemaOf(columns string) *row.Schema {
	var made []row.Column
	for index, column := range strings.Split(columns, ", ") {
		name, kind, _ := strings.Cut(column, " ")
		parsed, err := row.ParseKind(kind)
		if err != nil {
			panic(err)
		}
		made = append(made, row.Column{ID: index + 1, Name: name, Kind: parsed, Nullable: true})
	}
	return row.MustSchema(made...)
}

func rowOf(values ...any) row.Row {
	made := make([]row.Value, len(values))
	for index, value := range values {
		made[index] = plan.V(value).Value
	}
	return row.Make(made...)
}

// world is the sources of a test: two that retract, and a feed of events.
type world struct{ orders, people, feed *scripted }

// newWorld makes random epochs. Every number is an integer, so that sums do
// not depend on the order they are added up in. Keys are few, so that joins
// and groups meet, and some of them are NULL.
func newWorld(seed uint64, epochs, rows int) *world {
	made := &world{
		orders: &scripted{name: "orders", changes: true, schema: schemaOf("id bigint, person string, city string, amount bigint")},
		people: &scripted{name: "people", changes: true, schema: schemaOf("person string, city string, level bigint")},
		feed:   &scripted{name: "feed", schema: schemaOf("person string, place bigint, city string, gone boolean")},
	}
	random := rand.New(rand.NewPCG(seed, 11))
	names := max(rows/2, 5)
	maybe := func(value any) any {
		if random.IntN(12) == 0 {
			return nil
		}
		return value
	}
	person := func() any { return maybe("person-" + strconv.Itoa(random.IntN(names))) }
	city := func() any { return maybe("city-" + strconv.Itoa(random.IntN(4))) }
	// delta is a batch that adds rows and takes back some that are there,
	// now and then in the same batch.
	delta := func(source *scripted, live *[]row.Row, count int, fresh func() row.Row) {
		batch := plan.Batch{Schema: source.schema}
		for range count {
			if held := *live; len(held) > 0 && random.IntN(3) == 0 {
				place := random.IntN(len(held))
				batch.Rows = append(batch.Rows, zset.Change[row.Row]{Row: held[place], Weight: -1})
				*live = slices.Delete(held, place, place+1)
				continue
			}
			added := fresh()
			copies := 1 + random.IntN(8)/7
			batch.Rows = append(batch.Rows, zset.Change[row.Row]{Row: added, Weight: int64(copies)})
			for range copies {
				*live = append(*live, added)
			}
		}
		source.batches = append(source.batches, batch)
	}
	var orders, people []row.Row
	for epoch := range epochs {
		// Now and then one source is silent.
		count := rows * min(random.IntN(6), 1)
		delta(made.orders, &orders, rows, func() row.Row {
			return rowOf(random.IntN(rows*3), person(), city(), maybe(random.IntN(50)-10))
		})
		delta(made.people, &people, count, func() row.Row { return rowOf(person(), city(), maybe(random.IntN(3))) })
		events := plan.Batch{Schema: made.feed.schema}
		for range rows {
			// Places repeat, so that which event came first counts.
			events.Rows = append(events.Rows, zset.Change[row.Row]{Weight: 1,
				Row: rowOf(person(), epoch*10+random.IntN(15), city(), random.IntN(9) == 0)})
		}
		made.feed.batches = append(made.feed.batches, events)
	}
	made.arrive(epochs)
	return made
}

// arrive makes the first count batches of every source there.
func (sources *world) arrive(count int) {
	for _, source := range sources.all() {
		source.arrived = count
	}
}

func (sources *world) all() []*scripted {
	return []*scripted{sources.orders, sources.people, sources.feed}
}

// epoch returns the batches of one epoch by source.
func (sources *world) epoch(index int) map[string]plan.Batch {
	return batchesOf(index, sources.all()...)
}

func batchesOf(index int, sources ...*scripted) map[string]plan.Batch {
	batches := map[string]plan.Batch{}
	for _, source := range sources {
		if len(source.batches[index].Rows) > 0 {
			batches[source.name] = source.batches[index]
		}
	}
	return batches
}

func view(name string, query plan.Node) *plan.Table {
	return &plan.Table{Name: name, Kind: plan.MaterializedView, Query: query}
}

func streaming(name string, query plan.Node, rules ...plan.Expectation) *plan.Table {
	return &plan.Table{Name: name, Kind: plan.StreamingTable, Query: query, Expectations: rules}
}

func column(name string) plan.Item { return plan.Item{Expr: plan.C(name)} }

func sum(column string) plan.Agg {
	return plan.Agg{Func: plan.AggSum, Args: []plan.Expr{plan.C(column)}, Name: "total"}
}

func count(name string) plan.Agg { return plan.Agg{Func: plan.AggCount, Name: name} }

func grouped(input plan.Node, key string, parts ...plan.Agg) plan.Node {
	return plan.Aggregate{Input: input, Keys: []plan.Item{column(key)}, Aggs: parts}
}

// tables returns a pipeline with every operator that has a key, on its own
// and over the output of others, and the stateless ones around them.
func (sources *world) tables() []*plan.Table {
	orders := plan.Scan{Source: sources.orders, Alias: "ord"}
	people := plan.Scan{Source: sources.people, Alias: "per"}
	feed := plan.Scan{Source: sources.feed}
	samePerson := plan.Eq(plan.C("ord.person"), plan.C("per.person"))
	sameCity := plan.Eq(plan.C("per.city"), plan.C("ord.city"))
	join := func(kind plan.JoinKind, condition plan.Expr) plan.Node {
		return plan.Join{Left: orders, Right: people, Kind: kind, On: condition}
	}
	changes := func(name string, kind plan.TableKind, query plan.Node, except ...string) *plan.Table {
		return &plan.Table{Name: name, Kind: kind, Query: query,
			CDC: &plan.CDC{Keys: []string{"person"}, Sequence: plan.C("place"), DeleteWhen: plan.C("gone"), Except: except}}
	}
	late := plan.Filter{Input: feed, Cond: plan.Gt(plan.C("place"), plan.V(20))}
	made := []*plan.Table{
		view("inner", join(plan.InnerJoin, samePerson)),
		view("inner_two_keys", join(plan.InnerJoin, plan.And(samePerson, sameCity))),
		view("inner_computed", join(plan.InnerJoin, plan.Eq(plan.Fn("upper", plan.C("ord.person")), plan.Fn("upper", plan.C("per.person"))))),
		view("left", join(plan.LeftJoin, samePerson)),
		view("right", join(plan.RightJoin, samePerson)),
		view("full", join(plan.FullJoin, plan.And(samePerson, sameCity))),
		view("semi", join(plan.SemiJoin, samePerson)),
		view("anti", join(plan.AntiJoin, samePerson)),
		view("left_residual", join(plan.LeftJoin, plan.And(samePerson, plan.Lt(plan.C("per.level"), plan.C("ord.amount"))))),
		view("anti_residual", join(plan.AntiJoin, plan.And(samePerson, plan.Lt(plan.C("per.level"), plan.C("ord.amount"))))),
		view("no_key", plan.Join{Left: plan.Filter{Input: orders, Cond: plan.Gt(plan.C("amount"), plan.V(30))}, Right: people,
			Kind: plan.LeftJoin, On: plan.Lt(plan.C("ord.amount"), plan.C("per.level"))}),
		view("per_person", plan.Aggregate{Input: orders, Keys: []plan.Item{column("person")}, Aggs: []plan.Agg{
			sum("amount"), count("rows"),
			{Func: plan.AggMin, Args: []plan.Expr{plan.C("amount")}, Name: "least"},
			{Func: plan.AggMax, Args: []plan.Expr{plan.C("city")}, Name: "most"},
			{Func: plan.AggAvg, Args: []plan.Expr{plan.C("amount")}, Name: "mean"},
			{Func: plan.AggCount, Args: []plan.Expr{plan.C("city")}, Distinct: true, Name: "cities"}}}),
		view("per_pair", plan.Aggregate{Input: orders, Keys: []plan.Item{column("city"), column("person")}, Aggs: []plan.Agg{sum("amount")}}),
		view("everything", plan.Aggregate{Input: orders, Aggs: []plan.Agg{sum("amount"), count("rows")}}),
		view("pairs", plan.Distinct{Input: plan.Project{Input: orders, Items: []plan.Item{column("person"), column("city")}}}),
		// Over the output of keyed operators: another key, no key, and the
		// key dropped, so that equal rows come out of several slots.
		view("per_level", grouped(join(plan.FullJoin, samePerson), "per.level", sum("ord.amount"), count("rows"))),
		view("histogram", grouped(plan.Scan{Table: "per_person"}, "rows", count("people"))),
		view("levels", plan.Project{Input: join(plan.InnerJoin, samePerson), Items: []plan.Item{column("per.level")}}),
		view("rich", plan.Filter{Input: plan.Scan{Table: "per_person"}, Cond: plan.Gt(plan.C("total"), plan.V(20))}),
		view("both", plan.Union{Inputs: []plan.Node{
			plan.Project{Input: plan.Scan{Table: "per_person"}, Items: []plan.Item{column("person"), column("rows")}},
			plan.Project{Input: people, Items: []plan.Item{column("person"), column("level")}}}}),
		view("three", plan.Join{Left: plan.Scan{Table: "per_person", Alias: "sums"}, Right: plan.Scan{Table: "inner", Alias: "pairs"},
			Kind: plan.LeftJoin, On: plan.Eq(plan.C("sums.rows"), plan.C("pairs.level"))}),
		// Without a keyed operator, and with equal rows in several slots.
		view("cities", plan.Project{Input: orders, Items: []plan.Item{column("city")}}),
		view("per_city", grouped(plan.Scan{Table: "cities"}, "city", count("rows"))),
		// Streams.
		streaming("events", feed,
			plan.Expectation{Name: "has_person", Cond: plan.IsNotNull(plan.C("person")), Policy: plan.Drop},
			plan.Expectation{Name: "has_city", Cond: plan.IsNotNull(plan.C("city")), Policy: plan.Warn}),
		streaming("twice", plan.Union{Inputs: []plan.Node{late, feed}}),
		streaming("by_name", plan.Union{ByName: true, Inputs: []plan.Node{
			plan.Project{Input: late, Items: []plan.Item{column("city"), column("place")}}, plan.Scan{Table: "events"}}}),
		streaming("looked_up", plan.Join{Left: plan.Scan{Table: "events", Alias: "eve"}, Right: people,
			Kind: plan.InnerJoin, Lookup: true, On: plan.Eq(plan.C("eve.person"), plan.C("per.person"))}),
		streaming("met", plan.Join{Left: plan.Scan{Table: "events", Alias: "one"}, Right: plan.Filter{Input: plan.Scan{Table: "events", Alias: "two"}, Cond: plan.C("gone")},
			Kind: plan.InnerJoin, On: plan.Eq(plan.C("one.person"), plan.C("two.person"))}),
		changes("current", plan.AutoCDC, feed),
		changes("current_narrow", plan.AutoCDC, plan.Scan{Table: "events"}, "gone", "place"),
		changes("current_union", plan.AutoCDC, plan.Union{Inputs: []plan.Node{late, feed}}),
		changes("history", plan.AutoCDCHistory, feed),
		view("now_in", grouped(plan.Scan{Table: "current"}, "city", count("people"))),
	}
	return made
}

func (sources *world) pipeline(storage string) *plan.Pipeline {
	return &plan.Pipeline{Name: "parts", Storage: storage, Parallelism: 1, Tables: sources.tables()}
}

// single is the pipeline on one graph, as the engine runs it.
type single struct {
	graph  *dataflow.Graph
	counts map[string][]dataflow.ExpectationResult
}

func newSingle(test testing.TB, pipeline *plan.Pipeline) *single {
	test.Helper()
	program, err := plan.Compile(test.Context(), pipeline)
	if err != nil {
		test.Fatal(err)
	}
	return &single{graph: program.NewGraph()}
}

// step runs one epoch and returns the delta of each table.
func (one *single) step(test testing.TB, batches map[string]plan.Batch) map[string]plan.Batch {
	test.Helper()
	given := map[dataflow.NodeID]any{}
	for _, source := range one.graph.Sources() {
		if batch, ok := batches[source.Name()]; ok {
			given[source.ID()] = batch
		}
	}
	result, err := one.graph.Exec(test.Context(), given)
	if err != nil {
		test.Fatal(err)
	}
	deltas := map[string]plan.Batch{}
	one.counts = map[string][]dataflow.ExpectationResult{}
	for _, table := range one.graph.Tables() {
		deltas[table.Name()], _ = result.Output(table.ID()).(plan.Batch)
		one.counts[table.Name()] = table.Expectations()
	}
	return deltas
}

func mustEven(test testing.TB, slots, partitions int) Layout {
	test.Helper()
	layout, err := Even(slots, partitions)
	if err != nil {
		test.Fatal(err)
	}
	return layout
}

// shuffled returns a layout whose partitions own slots that are not next to
// each other.
func shuffled(random *rand.Rand, slots, partitions int) Layout {
	layout := Layout{Slots: slots, Owners: make([][]int, partitions)}
	for _, slot := range random.Perm(slots) {
		owner := random.IntN(partitions)
		layout.Owners[owner] = append(layout.Owners[owner], slot)
	}
	return layout
}

func mustNew(test testing.TB, pipeline *plan.Pipeline, layout Layout) *Executor {
	test.Helper()
	executor, err := New(test.Context(), pipeline, layout)
	if err != nil {
		test.Fatal(err)
	}
	return executor
}

// difference describes how two batches of rows differ, for a message.
func difference(got, want zset.Batch[row.Row]) string {
	for index := range max(len(got), len(want)) {
		if index >= len(got) || index >= len(want) || got[index] != want[index] {
			show := func(rows zset.Batch[row.Row]) string {
				if index >= len(rows) {
					return "nothing"
				}
				return fmt.Sprintf("%v %+d", rows[index].Row, rows[index].Weight)
			}
			return fmt.Sprintf("%d and %d changes, first at %d: %s and %s", len(got), len(want), index, show(got), show(want))
		}
	}
	return "nothing"
}
