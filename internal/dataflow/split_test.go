package dataflow

import (
	"context"
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/uhstray-io/stream/zset"
)

type splitEvent struct{ Key, Seq, Value int64 }

func splitEventKey(event splitEvent) int64 { return event.Key }
func splitEventSeq(event splitEvent) int64 { return event.Seq }

// splitOrigin is a source that says whether it takes rows out.
type splitOrigin struct{ appendOnly bool }

func (origin splitOrigin) AppendOnly() bool { return origin.appendOnly }

// splitGraph is a graph with every kind of node over three sources, each
// ending in a table, and with nodes stacked on one another so that every
// way of passing a piece on feeds every other.
type splitGraph struct {
	*Graph
	sources [3]NodeID
}

func newSplitGraph(appendOnly [3]bool, parallelism int) splitGraph {
	graph := NewGraph("split", parallelism)
	built := splitGraph{Graph: graph}
	for index, name := range []string{"orders", "items", "rates"} {
		built.sources[index] = graph.Add(NewSource[splitEvent](name, nil, nil).WithOrigin(splitOrigin{appendOnly[index]}))
	}
	orders, items, rates := built.sources[0], built.sources[1], built.sources[2]
	number := 0
	expects := func() []Expectation[splitEvent] {
		return []Expectation[splitEvent]{
			{Name: "warned", Policy: Warn, Check: func(event splitEvent) bool { return event.Value%3 != 0 }},
			{Name: "dropped", Policy: Drop, Check: func(event splitEvent) bool { return event.Value%7 != 1 }},
			{Name: "kept_out", Policy: Quarantine, Check: func(event splitEvent) bool { return event.Value%11 != 2 }},
		}
	}
	view := func(input NodeID) NodeID {
		number++
		table := NewMaterializedView(TableConfig{Name: fmt.Sprintf("view_%d_%s", number, graph.Node(input).Label())}, input, expects())
		table.SetGates([]Gate[splitEvent]{
			RowCountGate[splitEvent]("rows", Warn, 1, 20, true, true),
			UniqueGate("one", Warn, []string{"key"}, func(event splitEvent) (string, bool) { return fmt.Sprintf("%04d", event.Key), true }, nil),
		})
		return graph.Add(table)
	}
	pair := func(left, right splitEvent) splitEvent {
		return splitEvent{left.Key, left.Seq, left.Value*1000 + right.Value}
	}
	same := func(event splitEvent) splitEvent { return event }
	join := func(mode JoinMode, left, right NodeID) NodeID {
		return graph.Add(NewJoin(mode, left, right, splitEventKey, splitEventKey, pair, same, same))
	}
	group := func(input NodeID) NodeID {
		return graph.Add(NewGroup(input, splitEventKey, SumAgg(func(event splitEvent) int64 { return event.Value }),
			func(key, total int64) splitEvent { return splitEvent{key, 0, total} }))
	}
	distinct := func(input NodeID) NodeID { return graph.Add(NewDistinct(input, splitEventKey)) }
	semi := func(anti bool, left, right NodeID) NodeID {
		return graph.Add(NewSemiJoin(anti, left, right, splitEventKey, splitEventKey))
	}
	lookup := func(left, right NodeID) NodeID {
		return graph.Add(NewLookupJoin(left, right, splitEventKey, splitEventKey, pair))
	}

	even := graph.Add(NewFilter(orders, func(event splitEvent) bool { return event.Value%2 == 0 }))
	mapped := graph.Add(NewMap(orders, func(event splitEvent) splitEvent { return splitEvent{event.Key % 4, event.Seq, event.Value} }))
	twice := graph.Add(NewFlatMap(items, func(event splitEvent) []splitEvent {
		return []splitEvent{event, {event.Key + 1, event.Seq, event.Value + 1}}
	}))
	both := graph.Add(NewUnion[splitEvent](even, twice))
	grouped := view(group(both))
	inner, leftOuter, full := view(join(InnerJoin, orders, items)), view(join(LeftJoin, orders, items)), view(join(FullJoin, orders, items))
	first := view(distinct(mapped))
	found, missing := view(semi(false, orders, items)), view(semi(true, orders, items))
	looked := view(lookup(orders, rates))
	// A table over each, and nodes fed by a mix of pieces and sums.
	view(join(InnerJoin, orders, grouped))
	view(join(LeftJoin, grouped, items))
	view(join(LeftJoin, orders, rates))
	view(join(InnerJoin, inner, rates))
	view(lookup(orders, grouped))
	view(lookup(grouped, items))
	view(group(graph.Add(NewUnion[splitEvent](leftOuter, full, mapped))))
	view(distinct(first))
	view(group(found))
	view(semi(false, missing, rates))
	view(semi(true, grouped, orders))
	if appendOnly[0] {
		// A lookup join never takes a pair back, so over a source that takes
		// rows out it can leave a row below zero, which no aggregate defines.
		view(group(looked))
		view(semi(false, missing, looked))
		isDelete := func(event splitEvent) bool { return event.Value%5 == 0 }
		current := graph.Add(NewCDCTable(AutoCDC, TableConfig{Name: "current"}, orders, expects(), SCD1Stage(splitEventKey, splitEventSeq, isDelete)))
		history := graph.Add(NewCDCTable(AutoCDCHistory, TableConfig{Name: "history"}, orders, expects(),
			SCD2Stage(splitEventKey, splitEventSeq, isDelete, func(event splitEvent, from, upto int64, latest bool) splitEvent {
				if latest {
					upto = -1
				}
				return splitEvent{event.Key, from*1000 + upto, event.Value}
			})))
		view(current)
		view(group(history))
		graph.Add(NewStreamingTable(TableConfig{Name: "stream"}, even, expects()))
	}
	return built
}

// epochBatch makes one epoch of a source. live is what the source has given
// so far, which is what it may take out again.
func epochBatch(random *rand.Rand, appendOnly bool, live *zset.Batch[splitEvent]) zset.Batch[splitEvent] {
	var batch zset.Batch[splitEvent]
	for range random.IntN(60) {
		if !appendOnly && len(*live) > 0 && random.IntN(3) == 0 {
			place := random.IntN(len(*live))
			batch = append(batch, zset.Change[splitEvent]{Row: (*live)[place].Row, Weight: -1})
			*live = slices.Delete(*live, place, place+1)
			continue
		}
		added := zset.Change[splitEvent]{Row: splitEvent{random.Int64N(12), random.Int64N(40), random.Int64N(50)}, Weight: 1}
		batch, *live = append(batch, added), append(*live, added)
	}
	return batch
}

// runInRounds runs one epoch with some sources read in pieces and returns
// each table's delta, the rows it kept out, and the run.
func runInRounds(t *testing.T, random *rand.Rand, graph splitGraph, batches [3]zset.Batch[splitEvent], split [3]bool) (map[string]zset.Batch[splitEvent], map[string][]Quarantined, *SplitRun) {
	t.Helper()
	outputs, held := map[string]zset.Batch[splitEvent]{}, map[string][]Quarantined{}
	pieces := map[NodeID]bool{}
	for index, inPieces := range split {
		pieces[graph.sources[index]] = inPieces
	}
	run := graph.StartSplit(pieces)
	round := func(sources map[NodeID]any, last bool) {
		result, err := run.Round(context.Background(), sources, last)
		if err != nil {
			t.Fatal(err)
		}
		for _, table := range graph.Tables() {
			delta, err := batchOf[splitEvent](result.Output(table.ID()))
			if err != nil {
				t.Fatal(err)
			}
			outputs[table.Name()] = append(outputs[table.Name()], delta...)
			if run.Ran(table.ID()) {
				held[table.Name()] = append(held[table.Name()], table.Quarantined()...)
			}
		}
	}
	first := map[NodeID]any{}
	for index, batch := range batches {
		if !split[index] {
			first[graph.sources[index]] = batch
		}
	}
	for index, left := range batches {
		for split[index] && len(left) > 0 {
			size := 1 + random.IntN(len(left))
			first[graph.sources[index]] = left[:size:size]
			left = left[size:]
			round(first, false)
			first = map[NodeID]any{}
		}
	}
	round(first, true)
	return outputs, held, run
}

// weightOf is how many rows a batch adds and takes out.
func weightOf(batch zset.Batch[splitEvent]) int64 {
	var total int64
	for _, change := range batch {
		total += max(change.Weight, -change.Weight)
	}
	return total
}

// heldRows is the rows a table kept out, each once with its weight.
func heldRows(held []Quarantined) zset.Batch[splitEvent] {
	var rows zset.Batch[splitEvent]
	for _, one := range held {
		rows = append(rows, zset.Change[splitEvent]{Row: one.Row.(splitEvent), Weight: one.Weight})
	}
	return zset.Consolidate(rows)
}

// What DISTINCT keeps of a key is its first row, and which of two sources
// comes first within one epoch is not promised, so the distinct nodes here
// read one source each.
//
// Property: an epoch that runs in rounds gives every table the delta that
// one Step over the whole input gives, leaves every node in a state from
// which the next epoch is right too, and, when nothing is ever taken out
// of the input, shows no expectation and no gate a value that the whole
// epoch does not have.
func TestRoundsAreOneEpoch(t *testing.T) {
	compared := 0
	for seed := range uint64(120) {
		random := rand.New(rand.NewPCG(seed, 5))
		appendOnly := [3]bool{true, true, true}
		if seed%3 == 2 {
			appendOnly = [3]bool{random.IntN(2) == 0, random.IntN(2) == 0, random.IntN(2) == 0}
		}
		addsOnly := appendOnly == [3]bool{true, true, true}
		atOnce, inRounds := newSplitGraph(appendOnly, 1), newSplitGraph(appendOnly, 1+int(seed%4))
		var live [3]zset.Batch[splitEvent]
		for epoch := range 4 {
			var batches [3]zset.Batch[splitEvent]
			var split [3]bool
			sources := map[NodeID]any{}
			for index := range batches {
				batches[index] = epochBatch(random, appendOnly[index], &live[index])
				split[index] = random.IntN(2) == 0
				sources[atOnce.sources[index]] = batches[index]
			}
			want, err := atOnce.Exec(t.Context(), sources)
			if err != nil {
				t.Fatal(err)
			}
			got, held, run := runInRounds(t, random, inRounds, batches, split)
			for index, table := range atOnce.Tables() {
				where := fmt.Sprintf("seed %d epoch %d split %v %s", seed, epoch, split, table.Name())
				delta, err := batchOf[splitEvent](want.Output(table.ID()))
				if err != nil {
					t.Fatal(err)
				}
				if !zset.Equal(zset.Consolidate(got[table.Name()]), zset.Consolidate(delta)) {
					t.Fatalf("%s:\n got %v\nwant %v", where, zset.Consolidate(got[table.Name()]), zset.Consolidate(delta))
				}
				other := inRounds.Tables()[index]
				if !slices.Equal(other.Gates(), table.Gates()) {
					t.Fatalf("%s: gates\n got %v\nwant %v", where, other.Gates(), table.Gates())
				}
				// One Step of a join over changing inputs can say +x and -x
				// in one batch, which counts x; the rounds may add those up
				// first. The counts are the same wherever nothing cancels.
				entering, err := batchOf[splitEvent](want.Output(table.Inputs()[0]))
				if err != nil {
					t.Fatal(err)
				}
				if !addsOnly || weightOf(entering) != weightOf(zset.Consolidate(entering)) {
					continue
				}
				compared++
				if !slices.Equal(other.Expectations(), table.Expectations()) {
					t.Fatalf("%s: expectations\n got %v\nwant %v", where, other.Expectations(), table.Expectations())
				}
				if other.DroppedRows() != table.DroppedRows() || other.QuarantinedRows() != table.QuarantinedRows() {
					t.Fatalf("%s: dropped %d and held %d, want %d and %d", where, other.DroppedRows(), other.QuarantinedRows(), table.DroppedRows(), table.QuarantinedRows())
				}
				if got, want := heldRows(held[table.Name()]), heldRows(table.Quarantined()); !zset.Equal(got, want) {
					t.Fatalf("%s: rows held\n got %v\nwant %v", where, got, want)
				}
			}
			for index, batch := range batches {
				if rows := run.Result().Rows(inRounds.sources[index]); rows != len(batch) {
					t.Fatalf("source %d counted %d rows, want %d", index, rows, len(batch))
				}
			}
		}
	}
	if compared < 2000 {
		t.Fatalf("only %d tables had their expectations compared", compared)
	}
}

// An expectation that fails an epoch looks at what the table is given, so
// it must not see a sum that is not finished: every group here ends at 10
// and none of the pieces does.
func TestExpectationsNeverSeeHalfAnEpoch(t *testing.T) {
	graph := NewGraph("halves", 1)
	source := graph.Add(NewSource[splitEvent]("events", nil, nil))
	total := graph.Add(NewGroup(source, splitEventKey, SumAgg(func(event splitEvent) int64 { return event.Value }),
		func(key, sum int64) splitEvent { return splitEvent{key, 0, sum} }))
	table := graph.Add(NewStreamingTable(TableConfig{Name: "totals"}, total, []Expectation[splitEvent]{
		{Name: "is_ten", Policy: Fail, Check: func(event splitEvent) bool { return event.Value == 10 }}}))
	run := graph.StartSplit(map[NodeID]bool{source: true})
	for range 5 {
		result, err := run.Round(t.Context(), map[NodeID]any{source: zset.Insert(splitEvent{1, 0, 2}, splitEvent{2, 0, 2})}, false)
		if err != nil {
			t.Fatal(err)
		}
		if given := lenOf(result.Output(table)); given != 0 {
			t.Fatalf("the table got %d rows before the epoch was whole", given)
		}
	}
	result, err := run.Round(t.Context(), nil, true)
	if err != nil {
		t.Fatal(err)
	}
	want := zset.Insert(splitEvent{1, 0, 10}, splitEvent{2, 0, 10})
	if got, _ := batchOf[splitEvent](result.Output(table)); !zset.Equal(got, want) {
		t.Fatalf("the table got %v, want %v", got, want)
	}
	if got := graph.Tables()[0].Expectations()[0]; got.Passed != 2 || got.Failed != 0 {
		t.Fatalf("expectation = %+v, want 2 passed", got)
	}
}
