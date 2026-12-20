package dataflow

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"reflect"
	"testing"

	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/zset"
)

// randomRows returns n changes over keys keys: inserts of (key, value)
// rows, and now and then a retraction of a row inserted before.
func randomRows(rng *rand.Rand, n, keys int, live *[]row.Row) zset.Batch[row.Row] {
	var b zset.Batch[row.Row]
	for range n {
		if l := len(*live); l > 0 && rng.IntN(4) == 0 {
			i := rng.IntN(l)
			b = append(b, zset.Change[row.Row]{Row: (*live)[i], Weight: -1})
			(*live)[i] = (*live)[l-1]
			*live = (*live)[:l-1]
			continue
		}
		r := row.Make(row.Int(rng.Int64N(int64(keys))), row.Int(rng.Int64N(50)))
		*live = append(*live, r)
		b = append(b, zset.Change[row.Row]{Row: r, Weight: 1})
	}
	return b
}

func firstCol(r row.Row) row.Row { return row.Make(r.Get(0)) }

// TestReplayIndexParallel checks that replayIndex, which applies a long
// list of changes on several cores, builds the same index as applying them
// one at a time: the same keys, and in every bag the same rows in the same
// order with the same weights. It also checks that both report the same
// state counts, which is the part a dashboard reads: a count that depended
// on how many cores the machine had would be worse than no count at all.
func TestReplayIndexParallel(t *testing.T) {
	rng := rand.New(rand.NewPCG(7, 8))
	var live []row.Row
	seq, par := index[row.Row, row.Row]{}, index[row.Row, row.Row]{}
	var cseq, cpar stateCount
	for round := range 4 {
		cs := randomRows(rng, 3*replayParallel, 500+round*2000, &live)
		keys := make([]row.Row, len(cs))
		for i, c := range cs {
			keys[i] = firstCol(c.Row)
		}
		cseq.begin()
		cpar.begin()
		replayIndexWith(seq, &cseq, nil, keys, cs, 1)
		replayIndexWith(par, &cpar, nil, keys, cs, 4)
		if path, ok := equalState(reflect.ValueOf(seq), reflect.ValueOf(par), "index"); !ok {
			t.Fatalf("round %d: the parallel replay differs at %s", round, path)
		}
		seqUpdated, seqRemoved := cseq.changes()
		parUpdated, parRemoved := cpar.changes()
		if seqUpdated != parUpdated || seqRemoved != parRemoved {
			t.Fatalf("round %d: one core counted %d updated and %d removed, four counted %d and %d",
				round, seqUpdated, seqRemoved, parUpdated, parRemoved)
		}
		if seqUpdated == 0 && seqRemoved == 0 {
			t.Fatalf("round %d: the replay counted no state changes, so the check proves nothing", round)
		}
	}
}

// TestIndexCountsNetChange checks the counts a Step reports for keys that
// change more than once inside one batch. A key whose only row is replaced
// never leaves the state, so it must not be reported as removed; a key the
// batch both creates and empties was never in the state, so it counts in
// neither. Both answers must hold however the changes are ordered and on
// however many cores they run.
func TestIndexCountsNetChange(t *testing.T) {
	keyOf := func(rowValue row.Row) row.Row { return firstCol(rowValue) }
	makeRow := func(key, value int64) row.Row { return row.Make(row.Int(key), row.Int(value)) }
	for _, workers := range []int{1, 4} {
		for _, testCase := range []struct {
			name             string
			start            zset.Batch[row.Row]
			batch            zset.Batch[row.Row]
			updated, removed int64
		}{
			{"replace the only row of a key", // the shape an SCD1 update makes
				zset.Batch[row.Row]{{Row: makeRow(1, 10), Weight: 1}},
				zset.Batch[row.Row]{{Row: makeRow(1, 10), Weight: -1}, {Row: makeRow(1, 11), Weight: 1}}, 1, 0},
			{"replace it, retraction last",
				zset.Batch[row.Row]{{Row: makeRow(1, 10), Weight: 1}},
				zset.Batch[row.Row]{{Row: makeRow(1, 11), Weight: 1}, {Row: makeRow(1, 10), Weight: -1}}, 1, 0},
			{"create a key and empty it again",
				nil,
				zset.Batch[row.Row]{{Row: makeRow(2, 20), Weight: 1}, {Row: makeRow(2, 20), Weight: -1}}, 0, 0},
			{"empty a key that was there",
				zset.Batch[row.Row]{{Row: makeRow(3, 30), Weight: 1}},
				zset.Batch[row.Row]{{Row: makeRow(3, 30), Weight: -1}}, 0, 1},
			{"add a key",
				nil,
				zset.Batch[row.Row]{{Row: makeRow(4, 40), Weight: 1}}, 1, 0},
		} {
			t.Run(fmt.Sprintf("%s/%d cores", testCase.name, workers), func(t *testing.T) {
				rowIndex := index[row.Row, row.Row]{}
				var counts stateCount
				if len(testCase.start) > 0 {
					counts.begin()
					addBatch(rowIndex, &counts, testCase.start, keyOf)
				}
				counts.begin()
				keys := make([]row.Row, len(testCase.batch))
				for i, change := range testCase.batch {
					keys[i] = keyOf(change.Row)
				}
				replayIndexWith(rowIndex, &counts, nil, keys, testCase.batch, workers)
				if updated, removed := counts.changes(); updated != testCase.updated || removed != testCase.removed {
					t.Errorf("counted %d updated and %d removed, want %d and %d", updated, removed, testCase.updated, testCase.removed)
				}
			})
		}
	}
}

// joinGraph is a graph with one inner join over rows, keyed by the first
// column.
func joinGraph() (*Graph, NodeID, NodeID, NodeID) {
	g := NewGraph("j", 1)
	l := g.Add(NewSource[row.Row]("l", nil, nil))
	r := g.Add(NewSource[row.Row]("r", nil, nil))
	j := g.Add(NewJoin(InnerJoin, l, r, firstCol, firstCol, func(a, b row.Row) row.Row { return a }, nil, nil))
	return g, l, r, j
}

// writeJoinDeltaV1 writes a join's change log as version 1 did: the
// changes of each side without their keys.
func writeJoinDeltaV1(lg joinLog[row.Row, row.Row, row.Row]) []byte {
	var buf bytes.Buffer
	sw := newStateWriter(&buf)
	tc, _ := codecOf[row.Row]()
	putBatches(sw, lg.left, tc)
	putBatches(sw, lg.right, tc)
	if err := sw.close(); err != nil {
		panic(err)
	}
	b := buf.Bytes()
	b[1] = 1
	return b
}

// TestJoinDeltaVersions saves a join as a full snapshot and a chain of
// deltas, both as version 1 wrote them (no keys) and as version 2 does,
// and restores each. Both must give the live join's state.
func TestJoinDeltaVersions(t *testing.T) {
	ctx := context.Background()
	rng := rand.New(rand.NewPCG(9, 10))
	g, l, r, j := joinGraph()
	var liveL, liveR []row.Row
	var full bytes.Buffer
	var v1, v2 [][]byte
	for epoch := range 12 {
		in := map[NodeID]any{l: randomRows(rng, 40, 15, &liveL), r: randomRows(rng, 10, 15, &liveR)}
		if _, err := g.Exec(ctx, in); err != nil {
			t.Fatal(err)
		}
		jn := g.Node(j).(*JoinNode[row.Row, row.Row, row.Row, row.Row])
		if epoch == 0 {
			if err := g.SnapshotNode(j, &full, false); err != nil {
				t.Fatal(err)
			}
		} else {
			v1 = append(v1, writeJoinDeltaV1(jn.log))
			var buf bytes.Buffer
			if err := g.SnapshotNode(j, &buf, true); err != nil {
				t.Fatal(err)
			}
			if buf.Bytes()[1] != stateVersion {
				t.Fatalf("delta written with version %d", buf.Bytes()[1])
			}
			v2 = append(v2, buf.Bytes())
		}
		g.Snapshotted(j)
	}
	for name, deltas := range map[string][][]byte{"version 1": v1, "version 2": v2} {
		h, _, _, hj := joinGraph()
		if err := h.RestoreNode(hj, g.Node(j).Label(), bytes.Clone(full.Bytes()), deltas...); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if path, ok := equalState(reflect.ValueOf(g.Node(j)), reflect.ValueOf(h.Node(hj)), "join"); !ok {
			t.Fatalf("%s: the restored join differs at %s", name, path)
		}
	}
}

// cdcEvents returns n events (key, seq, value) over keys keys; seq rises
// with some late events, and a value of 0 marks a delete.
func cdcEvents(rng *rand.Rand, n, keys int, seq *int64) zset.Batch[row.Row] {
	var b zset.Batch[row.Row]
	for range n {
		*seq++
		s := *seq
		if rng.IntN(5) == 0 {
			s -= rng.Int64N(min(s, 8))
		}
		r := row.Make(row.Int(rng.Int64N(int64(keys))), row.Int(s), row.Int(rng.Int64N(6)))
		b = append(b, zset.Change[row.Row]{Row: r, Weight: 1})
	}
	return b
}

func cdcGraph() (*Graph, NodeID, NodeID, NodeID) {
	g := NewGraph("c", 1)
	c := g.Add(NewSource[row.Row]("c", nil, nil))
	seq := func(r row.Row) int64 { return r.Get(1).Int() }
	del := func(r row.Row) bool { return r.Get(2).Int() == 0 }
	version := func(r row.Row, from, to int64, cur bool) row.Row {
		return row.Make(r.Get(0), r.Get(2), row.Int(from), row.Int(to), row.Bool(cur))
	}
	s1 := g.Add(NewCDCTable(AutoCDC, TableConfig{Name: "s1"}, c, nil, SCD1Stage(firstCol, seq, del, nil)))
	s2 := g.Add(NewCDCTable(AutoCDCHistory, TableConfig{Name: "s2"}, c, nil, SCD2Stage(firstCol, seq, del, version)))
	return g, c, s1, s2
}

// TestCDCStateFormats checks the binary AUTO CDC state: a full snapshot,
// and a delta after a small epoch, restore the live state; and a state
// saved with encoding/gob, as before the binary form, still restores.
func TestCDCStateFormats(t *testing.T) {
	ctx := context.Background()
	rng := rand.New(rand.NewPCG(11, 12))
	g, c, s1, s2 := cdcGraph()
	var seq int64
	if _, err := g.Exec(ctx, map[NodeID]any{c: cdcEvents(rng, 3000, 2500, &seq)}); err != nil {
		t.Fatal(err)
	}
	fulls := map[NodeID][]byte{}
	gobs := map[NodeID][]byte{}
	for _, id := range []NodeID{s1, s2} {
		var buf bytes.Buffer
		if err := g.SnapshotNode(id, &buf, false); err != nil {
			t.Fatal(err)
		}
		if !isBinaryState(buf.Bytes()) {
			t.Fatalf("node %d: the state of AUTO CDC over rows is not binary", id)
		}
		fulls[id] = buf.Bytes()
		var gb bytes.Buffer
		var err error
		switch st := g.Node(id).(*TableNode[row.Row, row.Row]).stage.(type) {
		case *scd1[row.Row, row.Row]:
			err = encodeState(&gb, st.all())
		case *scd2[row.Row, row.Row, row.Row]:
			err = encodeState(&gb, st.all())
		}
		if err != nil {
			t.Fatal(err)
		}
		gobs[id] = gb.Bytes()
		g.Snapshotted(id)
	}
	h, _, _, _ := cdcGraph()
	for _, id := range []NodeID{s1, s2} {
		if err := h.RestoreNode(id, g.Node(id).Label(), gobs[id]); err != nil {
			t.Fatalf("gob state: %v", err)
		}
		if path, ok := equalState(reflect.ValueOf(g.Node(id)), reflect.ValueOf(h.Node(id)), "cdc"); !ok {
			t.Fatalf("gob state: restored state differs at %s", path)
		}
	}

	// A small epoch: few keys change, so the deltas list only those.
	if _, err := g.Exec(ctx, map[NodeID]any{c: cdcEvents(rng, 20, 2500, &seq)}); err != nil {
		t.Fatal(err)
	}
	k, _, _, _ := cdcGraph()
	for _, id := range []NodeID{s1, s2} {
		if !g.CanDelta(id) {
			t.Fatalf("node %d cannot write deltas", id)
		}
		var buf bytes.Buffer
		if err := g.SnapshotNode(id, &buf, true); err != nil {
			t.Fatal(err)
		}
		if buf.Len() >= len(fulls[id])/10 {
			t.Fatalf("node %d: a delta of 20 events takes %d bytes, the full state %d", id, buf.Len(), len(fulls[id]))
		}
		if err := k.RestoreNode(id, g.Node(id).Label(), fulls[id], buf.Bytes()); err != nil {
			t.Fatal(err)
		}
		if path, ok := equalState(reflect.ValueOf(g.Node(id)), reflect.ValueOf(k.Node(id)), "cdc"); !ok {
			t.Fatalf("full and delta: restored state differs at %s", path)
		}
	}
}

// Every stateful node refuses state in a format it does not know with
// ErrStateFormat, so that the engine can say what to do about it. A gated
// table's state starts with a length instead of a mark, which is any byte:
// it must still load.
func TestUnknownStateFormatIsTold(t *testing.T) {
	ctx := context.Background()
	for name, build := range map[string]func() allGraph{"rows": buildAll(rowKinds), "typed": buildAll(pairKinds)} {
		t.Run(name, func(t *testing.T) {
			fresh := build()
			for _, node := range fresh.g.Nodes() {
				if !node.Stateful() {
					continue
				}
				for _, state := range [][]byte{{0xBF, 1, 0}, {stateMagic, stateVersion + 1, 0}} {
					err := fresh.g.RestoreNode(node.ID(), node.Label(), state)
					if !errors.Is(err, ErrStateFormat) {
						t.Errorf("node %s: state %x gives %v, want ErrStateFormat", node.Label(), state, err)
					}
				}
			}
		})
	}
	gated := func() (*Graph, NodeID, NodeID) {
		graph := NewGraph("gated", 1)
		source := graph.Add(NewSource[row.Row]("c", nil, nil))
		node := NewCDCTable(AutoCDC, TableConfig{Name: "gated"}, source, nil,
			SCD1Stage(firstCol, func(event row.Row) int64 { return event.Get(1).Int() }, nil, nil))
		node.SetGates([]Gate[row.Row]{{Name: "unique", Kind: GateUnique, Grading: WarnOnly(), Key: func(kept row.Row) (string, bool) { return kept.Encoding(), true }}})
		return graph, source, graph.Add(node)
	}
	for keys := range 80 {
		graph, source, table := gated()
		batch := make(zset.Batch[row.Row], keys)
		for i := range batch {
			batch[i] = zset.Change[row.Row]{Row: row.Make(row.Int(int64(i)), row.Int(1)), Weight: 1}
		}
		if _, err := graph.Exec(ctx, map[NodeID]any{source: batch}); err != nil {
			t.Fatal(err)
		}
		var saved bytes.Buffer
		if err := graph.SnapshotNode(table, &saved, false); err != nil {
			t.Fatal(err)
		}
		restored, _, table := gated()
		if err := restored.RestoreNode(table, graph.Node(table).Label(), saved.Bytes()); err != nil {
			t.Fatalf("%d keys, first byte %#x: %v", keys, saved.Bytes()[0], err)
		}
	}
}
