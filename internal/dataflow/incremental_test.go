package dataflow

import (
	"bytes"
	"context"
	"encoding/gob"
	"math/rand/v2"
	"reflect"
	"testing"

	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/zset"
)

// pair is a typed row for the gob path (typed pipelines).
type pair struct{ K, V int64 }

// incGraph builds a graph with every node kind that has state, over rows
// of type T: a full join, a lookup join, a group and a distinct.
type incGraph[T comparable] struct {
	g    *Graph
	l, r NodeID
}

func buildRows() incGraph[row.Row] {
	g := NewGraph("inc", 1)
	l := g.Add(NewSource[row.Row]("l", nil, nil))
	r := g.Add(NewSource[row.Row]("r", nil, nil))
	key := func(x row.Row) row.Row { return row.Make(x.Get(0)) }
	cat := func(a, b row.Row) row.Row { return row.Make(a.Get(0), a.Get(1), b.Get(1)) }
	only := func(a row.Row) row.Row { return a }
	j := g.Add(NewJoin(FullJoin, l, r, key, key, cat, only, only))
	g.Add(NewLookupJoin(l, r, key, key, cat))
	g.Add(NewGroup(j, key, CountAgg[row.Row](), func(k row.Row, n int64) row.Row { return row.Make(k.Get(0), row.Int(n)) }))
	g.Add(NewDistinct(l, key))
	g.Add(NewTopOne(l, key, func(first, second row.Row) int { return cmpRows(second, first) }))
	return incGraph[row.Row]{g, l, r}
}

func buildTyped() incGraph[pair] {
	g := NewGraph("inc", 1)
	l := g.Add(NewSource[pair]("l", nil, nil))
	r := g.Add(NewSource[pair]("r", nil, nil))
	key := func(x pair) int64 { return x.K }
	cat := func(a, b pair) pair { return pair{a.K, a.V*1000 + b.V} }
	only := func(a pair) pair { return a }
	j := g.Add(NewJoin(FullJoin, l, r, key, key, cat, only, only))
	g.Add(NewLookupJoin(l, r, key, key, cat))
	g.Add(NewGroup(j, key, CountAgg[pair](), func(k int64, n int64) pair { return pair{k, n} }))
	g.Add(NewDistinct(l, key))
	g.Add(NewTopOne(l, key, func(first, second pair) int { return int(second.V - first.V) }))
	return incGraph[pair]{g, l, r}
}

// blobs is what a caller keeps per node: a full snapshot, then deltas.
type blobs struct {
	label string
	full  []byte
	delta [][]byte
}

// TestIncrementalSnapshots checks that a graph restored from per-node full
// snapshots and deltas behaves exactly like the graph that wrote them:
// every node's output of the next epoch is identical, in order.
func TestIncrementalSnapshots(t *testing.T) {
	t.Run("rows", func(t *testing.T) {
		testIncremental(t, buildRows, func(k, v int64) row.Row { return row.Make(row.Int(k), row.Int(v)) })
	})
	t.Run("typed", func(t *testing.T) {
		testIncremental(t, buildTyped, func(k, v int64) pair { return pair{k, v} })
	})
}

func testIncremental[T comparable](t *testing.T, build func() incGraph[T], mk func(k, v int64) T) {
	ctx := context.Background()
	rng := rand.New(rand.NewPCG(1, 2))
	live := map[NodeID][]T{}
	batch := func(id NodeID) zset.Batch[T] {
		var b zset.Batch[T]
		for range rng.IntN(6) {
			if n := len(live[id]); n > 0 && rng.IntN(3) == 0 {
				i := rng.IntN(n)
				b = append(b, zset.Change[T]{Row: live[id][i], Weight: -1})
				live[id] = append(live[id][:i], live[id][i+1:]...)
				continue
			}
			x := mk(rng.Int64N(5), rng.Int64N(4))
			live[id] = append(live[id], x)
			b = append(b, zset.Change[T]{Row: x, Weight: 1})
		}
		return b
	}

	a := build()
	saved := map[NodeID]*blobs{}
	writes := 0
	for epoch := range 40 {
		in := map[NodeID]any{a.l: batch(a.l), a.r: batch(a.r)}
		if epoch%7 == 3 {
			in = map[NodeID]any{} // an empty epoch changes nothing
		}

		// A copy restored from the saved blobs must step exactly like a.
		b := build()
		for id, s := range saved {
			if err := b.g.RestoreNode(id, s.label, s.full, s.delta...); err != nil {
				t.Fatalf("epoch %d: restore node %d: %v", epoch, id, err)
			}
		}
		ra, err := a.g.Exec(ctx, in)
		if err != nil {
			t.Fatal(err)
		}
		rb, err := b.g.Exec(ctx, in)
		if err != nil {
			t.Fatal(err)
		}
		for _, n := range a.g.Nodes() {
			if !reflect.DeepEqual(ra.Output(n.ID()), rb.Output(n.ID())) {
				t.Fatalf("epoch %d: node %s: output %v, restored copy gives %v", epoch, n.Label(), ra.Output(n.ID()), rb.Output(n.ID()))
			}
		}

		// Save the changed nodes: a full snapshot every fifth time.
		for _, n := range a.g.Nodes() {
			id := n.ID()
			if !n.Stateful() {
				continue
			}
			if !a.g.Changed(id) {
				if len(in) == 0 && saved[id] == nil {
					t.Errorf("epoch %d: node %s unchanged but never saved", epoch, n.Label())
				}
				continue
			}
			if len(in) == 0 {
				t.Errorf("epoch %d: node %s changed by an empty epoch", epoch, n.Label())
			}
			var buf bytes.Buffer
			s := saved[id]
			delta := s != nil && a.g.CanDelta(id) && writes%5 != 0
			if err := a.g.SnapshotNode(id, &buf, delta); err != nil {
				t.Fatal(err)
			}
			writes++
			if delta {
				s.delta = append(s.delta, buf.Bytes())
			} else {
				saved[id] = &blobs{label: n.Label(), full: buf.Bytes()}
			}
			a.g.Snapshotted(id)
		}
	}
}

// TestBinaryStateIsUsedForRows checks that row state is written in the
// binary format, and that a gob snapshot of the same state, as written
// before, is still read.
func TestBinaryStateIsUsedForRows(t *testing.T) {
	ctx := context.Background()
	a := buildRows()
	in := map[NodeID]any{
		a.l: zset.Batch[row.Row]{{Row: row.Make(row.Int(1), row.Int(2)), Weight: 1}, {Row: row.Make(row.Int(2), row.Int(3)), Weight: 1}},
		a.r: zset.Batch[row.Row]{{Row: row.Make(row.Int(1), row.Int(9)), Weight: 1}},
	}
	if _, err := a.g.Exec(ctx, in); err != nil {
		t.Fatal(err)
	}
	for _, n := range a.g.Nodes() {
		if !n.Stateful() {
			continue
		}
		var buf bytes.Buffer
		if err := n.Snapshot(&buf); err != nil {
			t.Fatal(err)
		}
		if _, isGroup := n.(*GroupNode[row.Row, row.Row, int64, int64, row.Row]); !isGroup && !isBinaryState(buf.Bytes()) {
			t.Errorf("%s: state is not binary", n.Label())
		}
	}

	// The gob form of a join, as written before the binary format.
	j := a.g.Node(2).(*JoinNode[row.Row, row.Row, row.Row, row.Row])
	var old bytes.Buffer
	if err := gob.NewEncoder(&old).Encode(joinState[row.Row, row.Row, row.Row]{Left: j.leftMap().entries(), Right: j.rightMap().entries()}); err != nil {
		t.Fatal(err)
	}
	b := buildRows()
	if err := b.g.RestoreNode(2, "full_join", old.Bytes()); err != nil {
		t.Fatalf("restore a gob snapshot: %v", err)
	}
	jb := b.g.Node(2).(*JoinNode[row.Row, row.Row, row.Row, row.Row])
	if jb.left.keyCount() != 2 || jb.right.keyCount() != 1 {
		t.Errorf("restored join has %d left and %d right keys", jb.left.keyCount(), jb.right.keyCount())
	}
}

// TestBinaryStateRejectsCorruption checks that truncated or altered state
// gives an error, not a panic or wrong state.
func TestBinaryStateRejectsCorruption(t *testing.T) {
	a := buildRows()
	if _, err := a.g.Exec(context.Background(), map[NodeID]any{
		a.l: zset.Batch[row.Row]{{Row: row.Make(row.Int(1), row.String("x")), Weight: 1}},
	}); err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	if err := a.g.SnapshotNode(2, &buf, false); err != nil {
		t.Fatal(err)
	}
	full := buf.Bytes()
	for _, bad := range [][]byte{full[:len(full)-1], append(append([]byte{}, full...), 0), {stateMagic, 9}} {
		b := buildRows()
		if err := b.g.RestoreNode(2, "full_join", bad); err == nil {
			t.Errorf("state %x: no error", bad)
		}
	}
}

// TestJoinDeltaAfterSeveralSteps: a join that steps several times between
// two saves logs every step's keys. The first step's keys are taken as
// they are and later ones appended, so a delta written after several steps
// must rebuild the same state as one that replays each step.
func TestJoinDeltaAfterSeveralSteps(t *testing.T) {
	ctx := context.Background()
	keyed := func(key, value int64) row.Row { return row.Make(row.Int(key), row.Int(value)) }
	batch := func(first int64, count int) zset.Batch[row.Row] {
		var changes zset.Batch[row.Row]
		for index := range count {
			changes = append(changes, zset.Change[row.Row]{Row: keyed((first+int64(index))%7, first+int64(index)), Weight: 1})
		}
		return changes
	}
	written := buildRows()
	if _, err := written.g.Exec(ctx, map[NodeID]any{written.l: batch(0, 5), written.r: batch(3, 4)}); err != nil {
		t.Fatal(err)
	}
	full := map[NodeID][]byte{}
	for _, node := range written.g.Nodes() {
		if !node.Stateful() {
			continue
		}
		var buffer bytes.Buffer
		if err := written.g.SnapshotNode(node.ID(), &buffer, false); err != nil {
			t.Fatal(err)
		}
		full[node.ID()] = buffer.Bytes()
		written.g.Snapshotted(node.ID())
	}
	for step := range 3 {
		in := map[NodeID]any{written.l: batch(int64(10*step), 6), written.r: batch(int64(10*step+5), 3)}
		if _, err := written.g.Exec(ctx, in); err != nil {
			t.Fatal(err)
		}
	}
	restored := buildRows()
	for _, node := range written.g.Nodes() {
		id := node.ID()
		if !node.Stateful() {
			continue
		}
		var pieces [][]byte
		if written.g.CanDelta(id) {
			var buffer bytes.Buffer
			if err := written.g.SnapshotNode(id, &buffer, true); err != nil {
				t.Fatal(err)
			}
			pieces = append(pieces, buffer.Bytes())
			if err := restored.g.RestoreNode(id, node.Label(), full[id], pieces...); err != nil {
				t.Fatalf("restore %s: %v", node.Label(), err)
			}
			continue
		}
		var buffer bytes.Buffer
		if err := written.g.SnapshotNode(id, &buffer, false); err != nil {
			t.Fatal(err)
		}
		if err := restored.g.RestoreNode(id, node.Label(), buffer.Bytes()); err != nil {
			t.Fatalf("restore %s: %v", node.Label(), err)
		}
	}
	next := map[NodeID]any{written.l: batch(40, 7), written.r: batch(2, 7)}
	want, err := written.g.Exec(ctx, next)
	if err != nil {
		t.Fatal(err)
	}
	got, err := restored.g.Exec(ctx, next)
	if err != nil {
		t.Fatal(err)
	}
	for _, node := range written.g.Nodes() {
		if !reflect.DeepEqual(want.Output(node.ID()), got.Output(node.ID())) {
			t.Fatalf("node %s: output %v, restored from a delta of three steps gives %v", node.Label(), want.Output(node.ID()), got.Output(node.ID()))
		}
	}
}

// Each batch transfers its key slice to the log. Later steps may grow
// the list of batches but must leave all the key arrays in place.
func TestJoinLogAdoptsEachKeySlice(t *testing.T) {
	var log joinLog[int, int, int]
	left, right := index[int, int]{}, index[int, int]{}
	var leftStarts, rightStarts []*int
	for step := range 3 {
		leftKeys, rightKeys := make([]int, 1, 4), make([]int, 1, 4)
		leftKeys[0], rightKeys[0] = step, step+10
		leftStarts = append(leftStarts, &leftKeys[0])
		rightStarts = append(rightStarts, &rightKeys[0])
		changes := zset.Batch[int]{{Row: step, Weight: 1}}
		log.addLeftKeyed(left, nil, nil, leftKeys, changes)
		log.addRightKeyed(right, nil, nil, rightKeys, changes)
	}
	for step := range leftStarts {
		for _, side := range []struct {
			keys  []int
			start *int
		}{{log.lkeys[step], leftStarts[step]}, {log.rkeys[step], rightStarts[step]}} {
			if len(side.keys) != 1 || cap(side.keys) != 1 || &side.keys[0] != side.start {
				t.Fatalf("step %d: expected original key slice with capacity 1", step)
			}
		}
	}
}
