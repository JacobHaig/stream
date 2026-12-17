package dataflow_test

import (
	"context"
	"fmt"
	"runtime"
	"testing"

	"github.com/uhstray-io/stream/internal/dataflow"
	"github.com/uhstray-io/stream/plan"
	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/zset"
)

// keyedSource is a source that is only compiled against.
type keyedSource struct {
	name   string
	schema *row.Schema
	append bool
}

func (source *keyedSource) Name() string                                { return source.name }
func (source *keyedSource) Schema(context.Context) (*row.Schema, error) { return source.schema, nil }
func (source *keyedSource) AppendOnly() bool                            { return source.append }
func (source *keyedSource) Latest(context.Context, []byte) ([]byte, error) {
	return nil, nil
}
func (source *keyedSource) Read(context.Context, []byte, []byte) (plan.Batch, error) {
	return plan.Batch{}, nil
}

func column(position int, name string, kind row.Kind) row.Column {
	return row.Column{ID: position, Name: name, Kind: kind, Nullable: true}
}

// The two sides of the joins: the number is an int on the left and a double
// on the right, so a join key has to be the same for 2 and 2.0.
var (
	leftSource = &keyedSource{name: "left", schema: row.MustSchema(
		column(1, "word", row.KindString), column(2, "number", row.KindInt), column(3, "note", row.KindString))}
	rightSource = &keyedSource{name: "right", schema: row.MustSchema(
		column(1, "number", row.KindFloat), column(2, "word", row.KindString))}
	eventSource = &keyedSource{name: "event", append: true, schema: row.MustSchema(
		column(1, "word", row.KindString), column(2, "number", row.KindInt), column(3, "place", row.KindInt))}
)

// keyedGraph compiles one table and returns its graph.
func keyedGraph(t testing.TB, table *plan.Table) *dataflow.Graph {
	t.Helper()
	table.Name = "out"
	program, err := plan.Compile(t.Context(), &plan.Pipeline{Name: "keys", Parallelism: 1, Tables: []*plan.Table{table}})
	if err != nil {
		t.Fatal(err)
	}
	return program.NewGraph()
}

// onlyKeyed returns the key functions of the graph's one keyed node.
func onlyKeyed(t testing.TB, graph *dataflow.Graph) []func(row.Row) row.Row {
	t.Helper()
	var found []func(row.Row) row.Row
	for _, node := range graph.Nodes() {
		keys, keyed := dataflow.RowKeys(node)
		if keyed != node.Stateful() {
			t.Errorf("%s: keyed is %v, but stateful is %v", node.Label(), keyed, node.Stateful())
		}
		if !keyed {
			continue
		}
		if len(keys) != len(node.Inputs()) {
			t.Errorf("%s has %d key functions for %d inputs", node.Label(), len(keys), len(node.Inputs()))
		}
		if found != nil {
			t.Fatal("more than one keyed node")
		}
		found = keys
	}
	if found == nil {
		t.Fatal("no keyed node")
	}
	return found
}

func view(query plan.Node) *plan.Table {
	return &plan.Table{Kind: plan.MaterializedView, Query: query}
}

func joinOn(kind plan.JoinKind, lookup bool, condition plan.Expr) plan.Node {
	return plan.Join{Left: plan.Scan{Source: leftSource}, Right: plan.Scan{Source: rightSource}, Kind: kind, Lookup: lookup, On: condition}
}

func leftRow(word, number, note any) row.Row {
	return row.Make(plan.V(word).Value, plan.V(number).Value, plan.V(note).Value)
}

func rightRow(number, word any) row.Row {
	return row.Make(plan.V(number).Value, plan.V(word).Value)
}

// TestRowKeysOfJoins checks that the two sides of every kind of join agree
// on the key of rows that match, with keys of one column and of two, and
// that a NULL anywhere in a key keeps the row away from the other side.
func TestRowKeysOfJoins(t *testing.T) {
	sameNumber := plan.Eq(plan.C("left.number"), plan.C("right.number"))
	sameWord := plan.Eq(plan.C("left.word"), plan.C("right.word"))
	kinds := map[string]struct {
		kind   plan.JoinKind
		lookup bool
	}{
		"inner": {kind: plan.InnerJoin}, "left": {kind: plan.LeftJoin}, "right": {kind: plan.RightJoin},
		"full": {kind: plan.FullJoin}, "semi": {kind: plan.SemiJoin}, "anti": {kind: plan.AntiJoin},
		"lookup": {kind: plan.InnerJoin, lookup: true},
	}
	for name, join := range kinds {
		t.Run(name, func(t *testing.T) {
			// sides returns the keys of a left and a right row. A right
			// join is a left join with its inputs the other way round.
			sides := func(condition plan.Expr) (leftKey, rightKey func(row.Row) row.Row) {
				keys := onlyKeyed(t, keyedGraph(t, view(joinOn(join.kind, join.lookup, condition))))
				if join.kind == plan.RightJoin {
					return keys[1], keys[0]
				}
				return keys[0], keys[1]
			}

			leftKey, rightKey := sides(sameNumber)
			if leftKey(leftRow("a", 2, "x")) != rightKey(rightRow(2.0, "b")) {
				t.Error("2 and 2.0 are equal in SQL, but have two keys")
			}
			if leftKey(leftRow("a", 2, "x")) == leftKey(leftRow("a", 3, "x")) {
				t.Error("2 and 3 have one key")
			}
			if leftKey(leftRow("a", nil, "x")) == rightKey(rightRow(nil, "a")) {
				t.Error("NULL matches NULL across the sides")
			}

			leftKey, rightKey = sides(plan.And(sameNumber, sameWord))
			if leftKey(leftRow("a", 2, "x")) != rightKey(rightRow(2.0, "a")) {
				t.Error("equal rows have two composite keys")
			}
			if leftKey(leftRow("a", 2, "x")) == leftKey(leftRow("b", 2, "x")) {
				t.Error("the second column is not in the composite key")
			}
			// Every NULL key of a side is one key, so such rows have one
			// owner whichever column is the NULL.
			none := leftKey(leftRow(nil, nil, "x"))
			for _, partly := range []row.Row{leftRow("a", nil, "x"), leftRow(nil, 2, "x"), leftRow("z", nil, nil)} {
				if leftKey(partly) != none {
					t.Errorf("%v has another key than the other NULLs of its side", partly)
				}
				if leftKey(partly) == rightKey(rightRow(nil, nil)) {
					t.Errorf("%v matches NULL on the other side", partly)
				}
			}
		})
	}
}

// TestRowKeysOfGroups checks aggregates, DISTINCT and AUTO CDC: NULL is a
// value of its own there, and its place in a composite key counts.
func TestRowKeysOfGroups(t *testing.T) {
	both := []plan.Item{{Expr: plan.C("word")}, {Expr: plan.C("number")}}
	count := []plan.Agg{{Func: plan.AggCount}}
	feed := func(kind plan.TableKind, except ...string) *plan.Table {
		return &plan.Table{Kind: kind, Query: plan.Scan{Source: eventSource},
			CDC: &plan.CDC{Keys: []string{"word", "number"}, Sequence: plan.C("place"), Except: except}}
	}
	tables := map[string]*plan.Table{
		"aggregate": view(plan.Aggregate{Input: plan.Scan{Source: leftSource}, Keys: both, Aggs: count}),
		"distinct":  view(plan.Distinct{Input: plan.Project{Input: plan.Scan{Source: leftSource}, Items: both}}),
		"current":   feed(plan.AutoCDC),
		"projected": feed(plan.AutoCDC, "place"),
		"history":   feed(plan.AutoCDCHistory),
	}
	for name, table := range tables {
		t.Run(name, func(t *testing.T) {
			key := onlyKeyed(t, keyedGraph(t, table))[0]
			pair := func(word, number any) row.Row { return row.Make(plan.V(word).Value, plan.V(number).Value) }
			samples := []row.Row{pair("a", 1), pair("a", nil), pair(nil, 1), pair(nil, nil), pair("b", 1), pair("a", 2), pair("", 0)}
			seen := map[row.Row]row.Row{}
			for _, sample := range samples {
				got := key(sample)
				if got != sample {
					t.Errorf("key of %v is %v", sample, got)
				}
				if other, taken := seen[got]; taken {
					t.Errorf("%v and %v have one key", sample, other)
				}
				seen[got] = sample
			}
		})
	}

	t.Run("computed", func(t *testing.T) {
		key := onlyKeyed(t, keyedGraph(t, view(plan.Aggregate{Input: plan.Scan{Source: leftSource},
			Keys: []plan.Item{{Expr: plan.Fn("upper", plan.C("word")), Name: "upper"}}, Aggs: count})))[0]
		if key(leftRow("ab", 1, nil)) != key(leftRow("AB", 2, nil)) {
			t.Error("the key is not that of the expression")
		}
	})
	t.Run("no keys", func(t *testing.T) {
		key := onlyKeyed(t, keyedGraph(t, view(plan.Aggregate{Input: plan.Scan{Source: leftSource}, Aggs: count})))[0]
		if key(leftRow("a", 1, nil)) != key(leftRow("b", 2, "x")) {
			t.Error("an aggregate without keys has more than one group")
		}
	})
}

// TestRowKeysOfOtherNodes checks the nodes that have no row key.
func TestRowKeysOfOtherNodes(t *testing.T) {
	graph := keyedGraph(t, view(plan.Union{Inputs: []plan.Node{
		plan.Filter{Input: plan.Scan{Source: leftSource}, Cond: plan.IsNotNull(plan.C("word"))},
		plan.Project{Input: plan.Scan{Source: leftSource}, Items: []plan.Item{{Star: true}}},
	}}))
	for _, node := range graph.Nodes() {
		if _, keyed := dataflow.RowKeys(node); keyed {
			t.Errorf("%s is keyed", node.Label())
		}
	}
	typed := dataflow.NewGroup(0, func(value int) int { return value }, dataflow.CountAgg[int](),
		func(key int, _ int64) int { return key })
	if _, keyed := dataflow.RowKeys(typed); keyed {
		t.Error("a group whose keys are ints is keyed by rows")
	}
}

// TestRowKeysHoldNoBatch checks that the keys a caller asks for and lets go
// of do not stay in memory: neither in the graph that is asked, nor in the
// state of the one that runs.
func TestRowKeysHoldNoBatch(t *testing.T) {
	table := view(joinOn(plan.InnerJoin, false, plan.And(
		plan.Eq(plan.C("left.number"), plan.C("right.number")), plan.Eq(plan.C("left.word"), plan.C("right.word")))))
	asked, runs := keyedGraph(t, table), keyedGraph(t, table)
	keys := onlyKeyed(t, asked)
	const batches, rows = 40, 2000
	live := func() int64 {
		runtime.GC()
		runtime.GC()
		var stats runtime.MemStats
		runtime.ReadMemStats(&stats)
		return int64(stats.HeapAlloc)
	}
	var routed int
	ask := func(batch zset.Batch[row.Row]) {
		for _, change := range batch {
			routed += len(keys[0](change.Row).Encoding())
		}
	}
	long := func(number int) row.Row {
		return leftRow(fmt.Sprintf("a word of some length, %060d", number), number, nil)
	}
	ask(zset.Insert(long(0)))
	before := live()
	for batch := range batches {
		changes := make(zset.Batch[row.Row], rows)
		for place := range changes {
			changes[place] = zset.Change[row.Row]{Row: long(batch*rows + place), Weight: 1}
		}
		ask(changes)
		// One row of each batch stays in the state of the graph that runs.
		kept := dataflow.RowBatch{Schema: leftSource.schema, Rows: changes[:1:1]}
		left := runs.Sources()[0]
		if left.Name() != "left" {
			left = runs.Sources()[1]
		}
		if _, err := runs.Exec(t.Context(), map[dataflow.NodeID]any{left.ID(): kept}); err != nil {
			t.Fatal(err)
		}
		for _, node := range runs.Nodes() {
			if node.Stateful() {
				runs.Snapshotted(node.ID())
			}
		}
	}
	grew := live() - before
	runtime.KeepAlive(asked)
	runtime.KeepAlive(runs)
	// The keys were many megabytes; a block of an arena for each side and
	// the 40 rows that stay are a small part of one.
	if routed < 5<<20 {
		t.Fatalf("only %d bytes of keys: the test shows nothing", routed)
	}
	if grew > 512<<10 {
		t.Errorf("%d bytes of keys left %d bytes in memory", routed, grew)
	}
}
