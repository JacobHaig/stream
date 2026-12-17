package dataflow

import (
	"context"
	"fmt"
	"reflect"
	"strings"
	"testing"

	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/zset"
)

// The rows of these tests carry their own offset and the number of their
// file as columns, so a held row says itself where it has to come from.

var originSchema = row.MustSchema(
	row.Column{Name: "file", Kind: row.KindInt},
	row.Column{Name: "offset", Kind: row.KindInt},
	row.Column{Name: "amount", Kind: row.KindInt},
)

func originBatch(file, first, count int) RowBatch {
	batch := RowBatch{Schema: originSchema}
	from := &SourceFile{Source: "orders", Key: fmt.Sprintf("%d.json", file)}
	for index := first; index < first+count; index++ {
		values := row.Make(row.Int(int64(file)), row.Int(int64(index)), row.Int(int64(index%7)))
		batch.Rows = append(batch.Rows, zset.Change[row.Row]{Row: values, Weight: 1})
		batch.Origins = append(batch.Origins, Origin{File: from, Offset: int64(index)})
	}
	return batch
}

func addOriginSource(graph *Graph, name string, appendOnly bool) NodeID {
	return graph.Add(NewRowSource(name, originSchema, splitOrigin{appendOnly: appendOnly}, nil, nil))
}

func sameSchema(schemas []*row.Schema) *row.Schema { return schemas[0] }

func addRowNode(graph *Graph, inner Node) NodeID {
	bound := make([]*row.Schema, len(inner.Inputs()))
	for index := range bound {
		bound[index] = originSchema
	}
	return graph.Add(NewRowNode(inner, bound, sameSchema, ""))
}

func amountIsNot(amount int64) func(row.Row) bool {
	return func(values row.Row) bool { return values.Get(2).Int() != amount }
}

func addOriginTable(graph *Graph, name string, input NodeID, policy Policy) *RowTable {
	inner := NewStreamingTable(TableConfig{Name: name}, input,
		[]Expectation[row.Row]{{Name: "not_three", Policy: policy, Check: amountIsNot(3)}})
	table := NewRowTable(inner, []*row.Schema{originSchema}, originSchema, sameSchema, "")
	graph.Add(table)
	return table
}

func noTable(string) bool { return false }

func execOrigins(t *testing.T, graph *Graph, sources map[NodeID]any) *Result {
	t.Helper()
	result, err := graph.Exec(context.Background(), sources)
	if err != nil {
		t.Fatal(err)
	}
	return result
}

// checkHeld fails unless every held row has the origin its columns name.
func checkHeld(t *testing.T, held []Quarantined, count int) {
	t.Helper()
	if len(held) != count {
		t.Fatalf("held %d rows, want %d", len(held), count)
	}
	for _, one := range held {
		values := one.Row.(row.Row)
		if one.Origin.File == nil {
			t.Fatalf("row %v has no origin", values)
		}
		key := fmt.Sprintf("%d.json", values.Get(0).Int())
		if one.Origin.File.Key != key || one.Origin.Offset != values.Get(1).Int() {
			t.Fatalf("row %v has the origin %s at %d", values, one.Origin.File.Key, one.Origin.Offset)
		}
	}
}

func countAmount(batches ...RowBatch) int {
	total := 0
	for _, batch := range batches {
		for _, change := range batch.Rows {
			if change.Row.Get(2).Int() == 3 {
				total++
			}
		}
	}
	return total
}

// A filter, a projection and both unions keep a row one record. The batch
// is large enough for a filter to work in parts on a machine with cores.
func TestOriginsFollowTheRows(t *testing.T) {
	graph := NewGraph("origins", 2)
	first, second := addOriginSource(graph, "first", true), addOriginSource(graph, "second", true)
	filtered := addRowNode(graph, NewFilter(first, amountIsNot(5)))
	mapped := addRowNode(graph, NewMap(filtered, func(values row.Row) row.Row { return values }))
	all := addRowNode(graph, NewUnion[row.Row](mapped, second))
	byName := graph.Add(NewRowUnionByName([]NodeID{all, second}, []*row.Schema{originSchema, originSchema}, originSchema, false, nil))
	table := addOriginTable(graph, "held", byName, Quarantine)
	graph.TrackOrigins(noTable)

	left, right := originBatch(1, 0, 3*minChunk), originBatch(2, 100, 50)
	execOrigins(t, graph, map[NodeID]any{first: left, second: right})
	checkHeld(t, table.Quarantined(), countAmount(left, right, right))

	// The next epoch starts over, also with a filter that keeps every row.
	small := originBatch(3, 0, 4)
	execOrigins(t, graph, map[NodeID]any{first: small, second: RowBatch{}})
	checkHeld(t, table.Quarantined(), 1)
}

// Equal rows are told apart by where they are, and so are the rows of an
// input that gives no origins in a union with one that does.
func TestOriginsOfEqualAndUnknownRows(t *testing.T) {
	for _, knownFirst := range []bool{true, false} {
		graph := NewGraph("origins", 1)
		known, unknown := addOriginSource(graph, "known", true), addOriginSource(graph, "unknown", true)
		inputs := []NodeID{known, unknown}
		if !knownFirst {
			inputs = []NodeID{unknown, known}
		}
		plain := addOriginTable(graph, "plain", addRowNode(graph, NewUnion[row.Row](inputs...)), Quarantine)
		named := addOriginTable(graph, "named", graph.Add(NewRowUnionByName(inputs, []*row.Schema{originSchema, originSchema},
			originSchema, false, nil)), Quarantine)
		graph.TrackOrigins(noTable)

		same := row.Make(row.Int(1), row.Int(1), row.Int(3))
		file := &SourceFile{Source: "known", Key: "1.json"}
		batch := RowBatch{Schema: originSchema,
			Rows:    zset.Batch[row.Row]{{Row: same, Weight: 1}, {Row: same, Weight: 1}},
			Origins: []Origin{{File: file, Offset: 0}, {File: file, Offset: 40}}}
		other := RowBatch{Schema: originSchema, Rows: zset.Batch[row.Row]{{Row: same, Weight: 1}}}
		execOrigins(t, graph, map[NodeID]any{known: batch, unknown: other})
		want := []Origin{{File: file, Offset: 0}, {File: file, Offset: 40}, {}}
		if !knownFirst {
			want = []Origin{{}, {File: file, Offset: 0}, {File: file, Offset: 40}}
		}
		for _, table := range []*RowTable{plain, named} {
			var got []Origin
			for _, one := range table.Quarantined() {
				got = append(got, one.Origin)
			}
			if !reflect.DeepEqual(got, want) {
				t.Errorf("table %s, known first %v: origins %v, want %v", table.Name(), knownFirst, got, want)
			}
		}
	}
}

// A row made of several, or read from a table, claims no origin.
func TestOriginsEndAtComputedRows(t *testing.T) {
	whole := func(values row.Row) row.Row { return values }
	for name, compute := range map[string]func(graph *Graph, source NodeID) NodeID{
		"distinct": func(graph *Graph, source NodeID) NodeID {
			return addRowNode(graph, NewDistinct(source, whole))
		},
		"join": func(graph *Graph, source NodeID) NodeID {
			return addRowNode(graph, NewJoin(InnerJoin, source, source, whole, whole,
				func(left, _ row.Row) row.Row { return left }, nil, nil))
		},
		"table": func(graph *Graph, source NodeID) NodeID {
			return addOriginTable(graph, "between", source, Warn).ID()
		},
	} {
		t.Run(name, func(t *testing.T) {
			graph := NewGraph("origins", 1)
			source := addOriginSource(graph, "orders", true)
			table := addOriginTable(graph, "held", compute(graph, source), Quarantine)
			graph.TrackOrigins(noTable)
			if graph.Node(source).(*RowSourceNode).TracksOrigins() {
				t.Error("the source is asked for origins nothing can use")
			}
			execOrigins(t, graph, map[NodeID]any{source: originBatch(1, 0, 14)})
			if len(table.Quarantined()) != 2 {
				t.Fatalf("held %d rows, want 2", len(table.Quarantined()))
			}
			for _, one := range table.Quarantined() {
				if one.Origin != (Origin{}) {
					t.Errorf("row %v claims the origin %v", one.Row, one.Origin)
				}
			}
		})
	}
}

// A graph that holds no row back carries no origins, even if a source
// gives them.
func TestUntrackedGraphCarriesNoOrigins(t *testing.T) {
	graph := NewGraph("origins", 1)
	source := addOriginSource(graph, "orders", true)
	filtered := addRowNode(graph, NewFilter(source, amountIsNot(5)))
	table := addOriginTable(graph, "dropped", filtered, Drop)
	graph.TrackOrigins(noTable)
	result := execOrigins(t, graph, map[NodeID]any{source: originBatch(1, 0, 20)})
	for _, nodeID := range []NodeID{source, filtered, table.ID()} {
		if batch := result.Output(nodeID).(RowBatch); batch.Origins != nil {
			t.Errorf("node %d carries origins", nodeID)
		}
	}
	if graph.Node(source).(*RowSourceNode).TracksOrigins() || table.SetsAside() {
		t.Error("the graph tracks origins")
	}
}

func TestOriginsMustMatchTheRows(t *testing.T) {
	graph := NewGraph("origins", 1)
	source := addOriginSource(graph, "orders", true)
	addOriginTable(graph, "held", source, Quarantine)
	graph.TrackOrigins(noTable)
	batch := originBatch(1, 0, 3)
	batch.Origins = batch.Origins[:2]
	_, err := graph.Exec(context.Background(), map[NodeID]any{source: batch})
	if err == nil || !strings.Contains(err.Error(), "3 changes has 2 origins") {
		t.Fatalf("got the error %v", err)
	}
}

// What a table gives to TakeEntered is what its expectations let in, with
// origins, once.
func TestTakeEntered(t *testing.T) {
	for _, policy := range []Policy{Warn, Drop, Quarantine} {
		graph := NewGraph("origins", 1)
		source := addOriginSource(graph, "orders", true)
		table := addOriginTable(graph, "contracted", source, policy)
		graph.TrackOrigins(func(name string) bool { return name == "contracted" })
		if !table.SetsAside() {
			t.Fatal("the table does not keep its rows")
		}
		for _, count := range []int{30, 2, 11} {
			execOrigins(t, graph, map[NodeID]any{source: originBatch(1, 0, count)})
			entered := table.TakeEntered()
			want := 0
			for index := range count {
				if policy == Warn || index%7 != 3 {
					want++
				}
			}
			if len(entered.Rows) != want || len(entered.Origins) != want {
				t.Fatalf("policy %v: %d rows with %d origins entered, want %d", policy, len(entered.Rows), len(entered.Origins), want)
			}
			for index, change := range entered.Rows {
				if entered.Origins[index].Offset != change.Row.Get(1).Int() {
					t.Fatalf("policy %v: row %v has the offset %d", policy, change.Row, entered.Origins[index].Offset)
				}
			}
			if again := table.TakeEntered(); len(again.Rows) != 0 {
				t.Fatalf("a second call returned %d rows", len(again.Rows))
			}
		}
	}
}

// A table whose input can take rows back cannot decide on a row for good.
func TestRetractingInputIsNotSetAside(t *testing.T) {
	graph := NewGraph("origins", 1)
	source := addOriginSource(graph, "orders", false)
	table := addOriginTable(graph, "contracted", source, Warn)
	graph.TrackOrigins(func(string) bool { return true })
	if table.SetsAside() || graph.Node(source).(*RowSourceNode).TracksOrigins() {
		t.Error("the table sets rows aside that a later input can take back")
	}
}

// However an epoch is cut into pieces, the held rows and their origins are
// those of the whole epoch, also where a node waits for the last piece.
func TestOriginsInRounds(t *testing.T) {
	for _, size := range []int{1, 3, 64} {
		graph := NewGraph("origins", 2)
		pieces, whole := addOriginSource(graph, "pieces", true), addOriginSource(graph, "whole", false)
		all := addRowNode(graph, NewUnion[row.Row](addRowNode(graph, NewFilter(pieces, amountIsNot(5))), whole))
		table := addOriginTable(graph, "held", all, Quarantine)
		graph.TrackOrigins(noTable)

		left, right := originBatch(1, 0, 60), originBatch(2, 0, 20)
		run := graph.StartSplit(map[NodeID]bool{pieces: true})
		var held []Quarantined
		round := func(sources map[NodeID]any, last bool) {
			if _, err := run.Round(context.Background(), sources, last); err != nil {
				t.Fatal(err)
			}
			if run.Ran(table.ID()) {
				held = append(held, table.Quarantined()...)
			}
		}
		given := map[NodeID]any{whole: right}
		for first := 0; first < len(left.Rows); first += size {
			upto := min(first+size, len(left.Rows))
			given[pieces] = RowBatch{Schema: left.Schema, Rows: left.Rows[first:upto:upto], Origins: left.Origins[first:upto:upto]}
			round(given, false)
			given = map[NodeID]any{}
		}
		round(given, true)
		checkHeld(t, held, countAmount(left, right))
	}
}
