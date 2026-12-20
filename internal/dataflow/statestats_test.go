package dataflow

import (
	"bytes"
	"testing"

	"github.com/uhstray-io/stream/zset"
)

// These tests read the state statistics the way the engine does: from
// Result.Stats(id).State after an epoch. They never look inside a node.

// kv is a keyed row. Several rows can share a key.
type kv struct {
	Key string
	Val int
}

// grp is the output row of an aggregate over kv rows.
type grp struct {
	Key   string
	Count int64
}

// ev is an AUTO CDC event.
type ev struct {
	Key string
	Seq int64
	Val int
	Del bool
}

// ver is one version of an SCD type 2 history.
type ver struct {
	Key         string
	Val         int
	From, Until int64
	Current     bool
}

func kvKey(kvRow kv) string               { return kvRow.Key }
func kvPair(left, right kv) kv            { return kv{left.Key, left.Val*100 + right.Val} }
func evKey(event ev) string               { return event.Key }
func evSeq(event ev) int64                { return event.Seq }
func evDel(event ev) bool                 { return event.Del }
func countKV(key string, count int64) grp { return grp{key, count} }

func evVersion(event ev, from, until int64, current bool) ver {
	return ver{Key: event.Key, Val: event.Val, From: from, Until: until, Current: current}
}

// stepState runs one epoch and returns the state statistics of node nodeID.
func stepState(t *testing.T, graph *Graph, nodeID NodeID, inputs map[NodeID]any) StateStats {
	t.Helper()
	res, err := graph.Exec(t.Context(), inputs)
	if err != nil {
		t.Fatal(err)
	}
	return res.Stats(nodeID).State
}

// wantState fails unless got holds these three numbers.
func wantState(t *testing.T, got StateStats, rows, updated, removed int64, what string) {
	t.Helper()
	want := StateStats{Rows: rows, Updated: updated, Removed: removed}
	if got != want {
		t.Fatalf("%s: state = %+v, want %+v", what, got, want)
	}
}

// groupGraph is a graph that counts kv rows by key.
func groupGraph(par int) (*Graph, NodeID, NodeID) {
	graph := NewGraph("agg", par)
	src := graph.Add(NewSource[kv]("s", nil, nil))
	nodeID := graph.Add(NewGroup(src, kvKey, CountAgg[kv](), countKV))
	return graph, src, nodeID
}

// TestAggregateStateStats follows the groups of an aggregate: rows that
// share a key make one group, an epoch that changes a group counts it
// once, and a group whose rows are all retracted is dropped.
func TestAggregateStateStats(t *testing.T) {
	// The numbers must not depend on how many nodes run at once.
	for _, par := range []int{1, 4} {
		graph, src, nodeID := groupGraph(par)

		got := stepState(t, graph, nodeID, map[NodeID]any{src: zset.Insert(kv{"a", 1}, kv{"a", 2}, kv{"b", 1})})
		wantState(t, got, 2, 2, 0, "three rows in two groups")

		got = stepState(t, graph, nodeID, map[NodeID]any{src: zset.Insert(kv{"a", 3})})
		wantState(t, got, 2, 1, 0, "one group changed")

		got = stepState(t, graph, nodeID, map[NodeID]any{src: zset.Delete(kv{"b", 1})})
		wantState(t, got, 1, 0, 1, "the only row of group b retracted")

		got = stepState(t, graph, nodeID, nil)
		wantState(t, got, 1, 0, 0, "an epoch with no rows")
	}
}

// TestDistinctStateStats follows the keys of a distinct: a key keeps its
// entry while any row is left for it, and loses it with its last row.
func TestDistinctStateStats(t *testing.T) {
	graph := NewGraph("distinct", 1)
	src := graph.Add(NewSource[kv]("s", nil, nil))
	nodeID := graph.Add(NewDistinct(src, kvKey))

	got := stepState(t, graph, nodeID, map[NodeID]any{src: zset.Insert(kv{"a", 1}, kv{"a", 2}, kv{"b", 1})})
	wantState(t, got, 2, 2, 0, "three rows under two keys")

	got = stepState(t, graph, nodeID, map[NodeID]any{src: zset.Delete(kv{"a", 1})})
	wantState(t, got, 2, 1, 0, "key a kept a row")

	got = stepState(t, graph, nodeID, map[NodeID]any{src: zset.Delete(kv{"a", 2})})
	wantState(t, got, 1, 0, 1, "key a lost its last row")
}

// TestJoinStateStats follows the keys a join holds on its two sides. Both
// sides count, two rows under one key count as one entry, and a side that
// loses the last row of a key drops that entry.
func TestJoinStateStats(t *testing.T) {
	for _, par := range []int{1, 4} {
		graph := NewGraph("join", par)
		left := graph.Add(NewSource[kv]("l", nil, nil))
		right := graph.Add(NewSource[kv]("r", nil, nil))
		nodeID := graph.Add(NewJoin(InnerJoin, left, right, kvKey, kvKey, kvPair, nil, nil))

		got := stepState(t, graph, nodeID, map[NodeID]any{
			left:  zset.Insert(kv{"a", 1}, kv{"a", 2}),
			right: zset.Insert(kv{"a", 9}),
		})
		wantState(t, got, 2, 2, 0, "key a on each side, two left rows")

		got = stepState(t, graph, nodeID, map[NodeID]any{left: zset.Insert(kv{"b", 1})})
		wantState(t, got, 3, 1, 0, "a new key on the left")

		got = stepState(t, graph, nodeID, map[NodeID]any{right: zset.Delete(kv{"a", 9})})
		wantState(t, got, 2, 0, 1, "the right side lost its only key")

		got = stepState(t, graph, nodeID, map[NodeID]any{left: zset.Delete(kv{"a", 1})})
		wantState(t, got, 2, 1, 0, "key a on the left still holds a row")
	}
}

// TestLookupAndSemiJoinStateStats checks the two other joins: a lookup
// join keeps only its right side, and a semi-join keeps both.
func TestLookupAndSemiJoinStateStats(t *testing.T) {
	graph := NewGraph("joins", 1)
	left := graph.Add(NewSource[kv]("l", nil, nil))
	right := graph.Add(NewSource[kv]("r", nil, nil))
	lookup := graph.Add(NewLookupJoin(left, right, kvKey, kvKey, kvPair))
	semi := graph.Add(NewSemiJoin(false, left, right, kvKey, kvKey))

	res, err := graph.Exec(t.Context(), map[NodeID]any{
		left:  zset.Insert(kv{"a", 1}, kv{"a", 2}),
		right: zset.Insert(kv{"a", 9}),
	})
	if err != nil {
		t.Fatal(err)
	}
	wantState(t, res.Stats(lookup).State, 1, 1, 0, "a lookup join keeps the right side only")
	wantState(t, res.Stats(semi).State, 2, 2, 0, "a semi-join keeps a key on each side")

	res, err = graph.Exec(t.Context(), map[NodeID]any{right: zset.Delete(kv{"a", 9})})
	if err != nil {
		t.Fatal(err)
	}
	wantState(t, res.Stats(lookup).State, 0, 0, 1, "the lookup join lost its only key")
	wantState(t, res.Stats(semi).State, 1, 0, 1, "the semi-join lost the key of its right side")
}

// TestAutoCDCStateStats follows the keys of an SCD type 1 table. An event
// behind the stored sequence changes nothing, and a delete keeps the key
// as a tombstone, so the table never drops an entry.
func TestAutoCDCStateStats(t *testing.T) {
	graph := NewGraph("cdc", 1)
	src := graph.Add(NewSource[ev]("s", nil, nil))
	nodeID := graph.Add(NewCDCTable(AutoCDC, TableConfig{Name: "t"}, src, nil, SCD1Stage(evKey, evSeq, evDel, nil)))

	got := stepState(t, graph, nodeID, map[NodeID]any{src: zset.Insert(ev{Key: "a", Seq: 1, Val: 10}, ev{Key: "b", Seq: 1, Val: 20})})
	wantState(t, got, 2, 2, 0, "one event for each of two keys")

	got = stepState(t, graph, nodeID, map[NodeID]any{src: zset.Insert(ev{Key: "a", Seq: 2, Val: 11})})
	wantState(t, got, 2, 1, 0, "a later event for key a")

	got = stepState(t, graph, nodeID, map[NodeID]any{src: zset.Insert(ev{Key: "a", Seq: 1, Val: 99})})
	wantState(t, got, 2, 0, 0, "an event behind the stored sequence")

	got = stepState(t, graph, nodeID, map[NodeID]any{src: zset.Insert(ev{Key: "a", Seq: 3, Del: true})})
	wantState(t, got, 2, 1, 0, "a delete leaves a tombstone")
}

// TestAutoCDCHistoryStateStats follows the keys of an SCD type 2 table.
// Each key holds one history, which only grows, so nothing is dropped.
func TestAutoCDCHistoryStateStats(t *testing.T) {
	graph := NewGraph("cdc2", 1)
	src := graph.Add(NewSource[ev]("s", nil, nil))
	stage := SCD2Stage(evKey, evSeq, evDel, evVersion)
	nodeID := graph.Add(NewCDCTable(AutoCDCHistory, TableConfig{Name: "h"}, src, nil, stage))

	got := stepState(t, graph, nodeID, map[NodeID]any{src: zset.Insert(ev{Key: "a", Seq: 1, Val: 10}, ev{Key: "b", Seq: 1, Val: 20})})
	wantState(t, got, 2, 2, 0, "one version for each of two keys")

	got = stepState(t, graph, nodeID, map[NodeID]any{src: zset.Insert(ev{Key: "a", Seq: 2, Val: 11})})
	wantState(t, got, 2, 1, 0, "a second version of key a")

	got = stepState(t, graph, nodeID, map[NodeID]any{src: zset.Insert(ev{Key: "a", Seq: 2, Val: 11})})
	wantState(t, got, 2, 0, 0, "an event the history already holds")

	got = stepState(t, graph, nodeID, map[NodeID]any{src: zset.Insert(ev{Key: "a", Seq: 3, Del: true})})
	wantState(t, got, 2, 1, 0, "a delete closes the current version")
}

// TestStatelessNodesReportNoState checks that a node that keeps no state
// reports zeros, so a reader cannot mistake it for an empty operator.
func TestStatelessNodesReportNoState(t *testing.T) {
	graph := NewGraph("plain", 1)
	src := graph.Add(NewSource[int]("s", nil, nil))
	doubled := graph.Add(NewMap(src, func(value int) int { return 2 * value }))
	tbl := graph.Add(NewMaterializedView[int](TableConfig{Name: "t"}, doubled, nil))
	res, err := graph.Exec(t.Context(), map[NodeID]any{src: zset.Insert(1, 2, 3)})
	if err != nil {
		t.Fatal(err)
	}
	for _, nodeID := range []NodeID{src, doubled, tbl} {
		if got := res.Stats(nodeID).State; got != (StateStats{}) {
			t.Fatalf("node %s: state = %+v, want all zero", graph.Node(nodeID).Label(), got)
		}
	}
}

// TestStateStatsAfterRestore checks that loading a snapshot is not counted
// as work: the restored graph reports the entries it holds, and an epoch
// with no rows reports nothing added, changed or dropped.
func TestStateStatsAfterRestore(t *testing.T) {
	graph, src, nodeID := groupGraph(1)
	got := stepState(t, graph, nodeID, map[NodeID]any{src: zset.Insert(kv{"a", 1}, kv{"b", 1}, kv{"c", 1})})
	wantState(t, got, 3, 3, 0, "three groups")

	var buf bytes.Buffer
	if err := graph.Snapshot(&buf); err != nil {
		t.Fatal(err)
	}
	restored, restoredSrc, restoredID := groupGraph(1)
	if err := restored.Restore(bytes.NewReader(buf.Bytes())); err != nil {
		t.Fatal(err)
	}

	got = stepState(t, restored, restoredID, nil)
	wantState(t, got, 3, 0, 0, "the first epoch after a restore")

	got = stepState(t, restored, restoredID, map[NodeID]any{restoredSrc: zset.Delete(kv{"a", 1})})
	wantState(t, got, 2, 0, 1, "a group emptied after a restore")
}

// TestSumResultsAddsStateCounts checks the result of several runs over
// consecutive parts of one input: the counts add up, and the number of
// entries is the one the last part ended with.
func TestSumResultsAddsStateCounts(t *testing.T) {
	graph, src, nodeID := groupGraph(1)
	first, err := graph.Exec(t.Context(), map[NodeID]any{src: zset.Insert(kv{"a", 1})})
	if err != nil {
		t.Fatal(err)
	}
	second, err := graph.Exec(t.Context(), map[NodeID]any{src: zset.Insert(kv{"b", 1})})
	if err != nil {
		t.Fatal(err)
	}
	wantState(t, SumResults(first, second).Stats(nodeID).State, 2, 2, 0, "two parts of one input")
}
