package dataflow

import (
	"bytes"
	"context"
	"fmt"
	"math/rand/v2"
	"reflect"
	"strings"
	"testing"

	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/zset"
)

// maxChain is the longest chain of deltas the property test keeps before it
// takes a full snapshot, as the engine does (maxDeltas).
const maxChain = 32

// allGraph is a graph with every stateful node kind and path: joins (inner,
// left, full; plain and residual), a lookup join, semi and anti joins
// (plain and residual), every aggregate, a distinct, and AUTO CDC tables
// (SCD1, SCD1 projected, SCD2, and SCD1 and SCD2 with merge rules). l and
// r get inserts and retractions; c (the CDC events) gets inserts only.
type allGraph struct {
	g       *Graph
	l, r, c NodeID
}

// kinds describes a row type for buildAll.
type kinds[T, K comparable] struct {
	mk      func(k, v int64) T
	k, v    func(T) int64
	key     func(T) K
	cat     func(a, b T) T
	out     func(K, int64) T
	outF    func(K, float64) T
	version func(T, int64, int64, bool) T
	// sharedKey, when it is given, makes the key function of one graph in
	// place of key. Its keys share memory, as those of a compiled plan do.
	sharedKey func() func(T) K
}

func buildAll[T, K comparable](ks kinds[T, K]) func() allGraph {
	return func() allGraph {
		key := ks.key
		if ks.sharedKey != nil {
			key = ks.sharedKey()
		}
		g := NewGraph("all", 1)
		l := g.Add(NewSource[T]("l", nil, nil))
		r := g.Add(NewSource[T]("r", nil, nil))
		c := g.Add(NewSource[T]("c", nil, nil))
		only := func(a T) T { return a }
		residual := func(a, b T) bool { return ks.v(a) >= ks.v(b) }
		var joins []NodeID
		for _, mode := range []JoinMode{InnerJoin, LeftJoin, FullJoin} {
			joins = append(joins, g.Add(NewJoin(mode, l, r, key, key, ks.cat, only, only)))
			joins = append(joins, g.Add(NewJoin(mode, l, r, key, key, ks.cat, only, only).WithMatch(residual)))
		}
		g.Add(NewLookupJoin(l, r, key, key, ks.cat))
		for _, anti := range []bool{false, true} {
			g.Add(NewSemiJoin(anti, l, r, key, key))
			g.Add(NewSemiJoin(anti, l, r, key, key).WithMatch(residual))
		}
		fv := func(x T) float64 { return float64(ks.v(x)) }
		g.Add(NewGroup(joins[1], key, CountAgg[T](), ks.out))
		g.Add(NewGroup(joins[5], key, SumAgg(ks.v), ks.out))
		g.Add(NewGroup(l, key, SumFloatAgg(fv), ks.outF))
		g.Add(NewGroup(l, key, AvgAgg(fv), ks.outF))
		g.Add(NewGroup(l, key, MinAgg(ks.v), ks.out))
		g.Add(NewGroup(r, key, MaxAgg(ks.v), ks.out))
		g.Add(NewDistinct(l, key))
		g.Add(NewDistinct(joins[3], key))
		seq := func(x T) int64 { return ks.v(x) }
		del := func(x T) bool { return ks.v(x)%5 == 0 }
		g.Add(NewCDCTable(AutoCDC, TableConfig{Name: "scd1"}, c, nil, SCD1Stage(key, seq, del, nil)))
		g.Add(NewCDCTable(AutoCDC, TableConfig{Name: "scd1p"}, c, nil,
			Project(SCD1Stage(key, seq, del, nil), func(x T) T { return ks.mk(ks.k(x), 0) })))
		g.Add(NewCDCTable(AutoCDCHistory, TableConfig{Name: "scd2"}, c, nil, SCD2Stage(key, seq, del, ks.version)))
		// With merge rules: an order-sensitive rule, so that a restore
		// that folds the events in another order shows.
		merge := func(target, source T) T { return ks.mk(ks.k(source), (ks.v(target)*7+ks.v(source))%1000) }
		g.Add(NewCDCTable(AutoCDC, TableConfig{Name: "scd1merge"}, c, nil, SCD1MergeStage(key, seq, del, merge, only)))
		g.Add(NewCDCTable(AutoCDCHistory, TableConfig{Name: "scd2merge"}, c, nil, SCD2MergeStage(key, seq, del, merge, ks.version)))
		if ks.sharedKey != nil {
			for _, node := range g.Nodes() {
				if sharing, ok := node.(interface{ SharedKeys() }); ok {
					sharing.SharedKeys()
				}
			}
		}
		return allGraph{g, l, r, c}
	}
}

var rowKinds = kinds[row.Row, row.Row]{
	mk:   func(k, v int64) row.Row { return row.Make(row.Int(k), row.Int(v)) },
	k:    func(x row.Row) int64 { return x.Get(0).Int() },
	v:    func(x row.Row) int64 { return x.Get(1).Int() },
	key:  func(x row.Row) row.Row { return row.Make(x.Get(0)) },
	cat:  func(a, b row.Row) row.Row { return row.Make(a.Get(0), row.Int(a.Get(1).Int()*1000+b.Get(1).Int())) },
	out:  func(k row.Row, n int64) row.Row { return row.Make(k.Get(0), row.Int(n)) },
	outF: func(k row.Row, f float64) row.Row { return row.Make(k.Get(0), row.Float(f)) },
	version: func(x row.Row, from, to int64, cur bool) row.Row {
		return row.Make(x.Get(0), x.Get(1), row.Int(from), row.Int(to), row.Bool(cur))
	},
}

// sharedKinds is rowKinds with keys built in an arena, as a compiled plan
// builds them.
var sharedKinds = func() kinds[row.Row, row.Row] {
	shared := rowKinds
	shared.sharedKey = func() func(row.Row) row.Row {
		var arena row.Arena
		return func(source row.Row) row.Row { return arena.Key(source, []int{0}) }
	}
	return shared
}()

var pairKinds = kinds[pair, int64]{
	mk:   func(k, v int64) pair { return pair{k, v} },
	k:    func(x pair) int64 { return x.K },
	v:    func(x pair) int64 { return x.V },
	key:  func(x pair) int64 { return x.K },
	cat:  func(a, b pair) pair { return pair{a.K, a.V*1000 + b.V} },
	out:  func(k int64, n int64) pair { return pair{k, n} },
	outF: func(k int64, f float64) pair { return pair{k, int64(f * 1000)} },
	version: func(x pair, from, to int64, cur bool) pair {
		c := int64(0)
		if cur {
			c = 1
		}
		return pair{x.K, x.V*1_000_000 + from*1000 + to*10 + c}
	},
}

// TestStateRestoreProperty runs random epochs through every stateful node
// kind, saving each changed node as the engine does: a full snapshot, then
// deltas, with a new full snapshot when the chain reaches maxChain (and
// now and then at random in the first quarter of the epochs). Before every epoch, a copy is restored
// from the saved blobs. Its state must equal the live graph's state, and
// its outputs of the epoch must equal the live graph's outputs.
func TestStateRestoreProperty(t *testing.T) {
	for _, seed := range []uint64{1, 2} {
		t.Run(fmt.Sprintf("rows/seed%d", seed), func(t *testing.T) {
			t.Parallel()
			testRestoreProperty(t, seed, buildAll(rowKinds), rowKinds.mk)
		})
		t.Run(fmt.Sprintf("shared keys/seed%d", seed), func(t *testing.T) {
			t.Parallel()
			testRestoreProperty(t, seed, buildAll(sharedKinds), sharedKinds.mk)
		})
		t.Run(fmt.Sprintf("typed/seed%d", seed), func(t *testing.T) {
			t.Parallel()
			testRestoreProperty(t, seed, buildAll(pairKinds), pairKinds.mk)
		})
	}
}

func testRestoreProperty[T comparable](t *testing.T, seed uint64, build func() allGraph, mk func(k, v int64) T) {
	ctx := context.Background()
	rng := rand.New(rand.NewPCG(seed, 99))
	live := map[NodeID][]T{}
	batch := func(id NodeID) zset.Batch[T] {
		var b zset.Batch[T]
		for range rng.IntN(5) {
			if n := len(live[id]); n > 0 && rng.IntN(3) == 0 {
				i := rng.IntN(n)
				b = append(b, zset.Change[T]{Row: live[id][i], Weight: -1})
				live[id] = append(live[id][:i], live[id][i+1:]...)
				continue
			}
			x := mk(rng.Int64N(6), rng.Int64N(5))
			live[id] = append(live[id], x)
			b = append(b, zset.Change[T]{Row: x, Weight: 1})
		}
		return b
	}
	var seq int64
	events := func() zset.Batch[T] {
		var b zset.Batch[T]
		for range rng.IntN(4) {
			seq++
			s := seq
			if rng.IntN(4) == 0 {
				s -= rng.Int64N(min(seq, 6)) // a late event
			}
			b = append(b, zset.Change[T]{Row: mk(rng.Int64N(4), s), Weight: 1})
		}
		return b
	}

	a := build()
	saved := map[NodeID]*blobs{}
	longest, fulls := map[NodeID]int{}, map[NodeID]int{}
	const epochs = 240
	for epoch := range epochs {
		in := map[NodeID]any{a.l: batch(a.l), a.r: batch(a.r), a.c: events()}
		switch rng.IntN(10) {
		case 0:
			in = map[NodeID]any{} // an empty epoch changes nothing
		case 1:
			in = map[NodeID]any{a.r: batch(a.r)} // only the right side
		}

		b := build()
		for id, s := range saved {
			if err := b.g.RestoreNode(id, s.label, s.full, s.delta...); err != nil {
				t.Fatalf("epoch %d: restore node %d: %v", epoch, id, err)
			}
		}
		sameState(t, epoch, a.g, b.g)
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
			// The state statistics say what the epoch did, so a node
			// that was restored a moment ago must report the same
			// numbers as one that has been running all along.
			if ra.Stats(n.ID()).State != rb.Stats(n.ID()).State {
				t.Fatalf("epoch %d: node %s: state %+v, restored copy gives %+v",
					epoch, n.Label(), ra.Stats(n.ID()).State, rb.Stats(n.ID()).State)
			}
		}

		for _, n := range a.g.Nodes() {
			id := n.ID()
			if !n.Stateful() || !a.g.Changed(id) {
				continue
			}
			s := saved[id]
			// A random full snapshot now and then early on; later, only
			// the chain limit starts a new one.
			early := epoch < epochs/4 && rng.IntN(10) == 0
			delta := s != nil && a.g.CanDelta(id) && len(s.delta) < maxChain && !early
			var buf bytes.Buffer
			if err := a.g.SnapshotNode(id, &buf, delta); err != nil {
				t.Fatal(err)
			}
			if delta {
				s.delta = append(s.delta, buf.Bytes())
				longest[id] = max(longest[id], len(s.delta))
			} else {
				saved[id] = &blobs{label: n.Label(), full: buf.Bytes()}
				fulls[id]++
			}
			a.g.Snapshotted(id)
		}
	}

	// Every node kind ran, and every delta node reached the chain limit
	// and started a new full snapshot.
	for _, n := range a.g.Nodes() {
		id := n.ID()
		if !n.Stateful() {
			continue
		}
		if fulls[id] == 0 {
			t.Errorf("node %s was never saved", n.Label())
		}
		if a.g.CanDelta(id) && (longest[id] < maxChain || fulls[id] < 2) {
			t.Errorf("node %s: longest delta chain %d, %d full snapshots: want a chain of %d and a new full snapshot", n.Label(), longest[id], fulls[id], maxChain)
		}
	}
}

// sameState checks that every stateful node of b holds the same state as
// in a. It compares the nodes field by field, skipping functions and the
// fields no snapshot holds: the bookkeeping of changes since the last
// snapshot (log, dirty, last), a bag's lookup map (pos, a cache of the row
// order rebuilt on demand), and the state metrics of the last Step (counts
// and the stamps named seen). Maps compare as sets, and nil equals empty.
func sameState(t *testing.T, epoch int, a, b *Graph) {
	t.Helper()
	for _, n := range a.Nodes() {
		if !n.Stateful() {
			continue
		}
		if path, ok := equalState(reflect.ValueOf(n), reflect.ValueOf(b.Node(n.ID())), n.Label()); !ok {
			t.Fatalf("epoch %d: the restored state differs from the live state at %s", epoch, path)
		}
	}
}

// skipFields are the fields no snapshot holds: they are built again as the
// node runs, so a restored node is free to differ there. counts (the state
// metrics of the last Step) and seen (the stamp that counts a bag once per
// Step) are such fields; the metrics say what a Step did, not what the
// state is. store and stores are the memory the keys of the state lie in.
var skipFields = map[string]bool{"log": true, "dirty": true, "last": true, "pos": true, "counts": true, "seen": true, "store": true, "stores": true}

// equalTables compares two key tables as sets of entries. Where an entry
// lies depends on the order its key was added in, which is another after a
// restore, and no output depends on it.
func equalTables(live, restored reflect.Value, path string) (string, bool) {
	entries := func(table reflect.Value) map[string]reflect.Value {
		byKey := map[string]reflect.Value{}
		blocks := table.FieldByName("blocks")
		for block := range blocks.Len() {
			for place := range blocks.Index(block).Len() {
				entry := blocks.Index(block).Index(place)
				byKey[fmt.Sprintf("%q", entry.FieldByName("key"))] = entry.FieldByName("value")
			}
		}
		return byKey
	}
	one, two := entries(live), entries(restored)
	if len(one) != len(two) {
		return fmt.Sprintf("%s (%d keys, restored %d)", path, len(one), len(two)), false
	}
	for key, value := range one {
		other, found := two[key]
		if !found {
			return path + "[missing key]", false
		}
		if where, same := equalState(value, other, path+"["+key+"]"); !same {
			return where, false
		}
	}
	return "", true
}

func equalState(x, y reflect.Value, path string) (string, bool) {
	if x.Kind() != y.Kind() {
		return path, false
	}
	switch x.Kind() {
	case reflect.Func:
		return "", true
	case reflect.Pointer, reflect.Interface:
		if x.IsNil() || y.IsNil() {
			return path, x.IsNil() == y.IsNil()
		}
		return equalState(x.Elem(), y.Elem(), path)
	case reflect.Struct:
		if strings.HasPrefix(x.Type().Name(), "keyTable[") {
			return equalTables(x, y, path)
		}
		for i := range x.NumField() {
			f := x.Type().Field(i)
			if skipFields[f.Name] {
				continue
			}
			if p, ok := equalState(x.Field(i), y.Field(i), path+"."+f.Name); !ok {
				return p, false
			}
		}
		return "", true
	case reflect.Map:
		if x.Len() != y.Len() {
			return fmt.Sprintf("%s (len %d, restored %d)", path, x.Len(), y.Len()), false
		}
		it := x.MapRange()
		for it.Next() {
			v := y.MapIndex(it.Key())
			if !v.IsValid() {
				return path + "[missing key]", false
			}
			if p, ok := equalState(it.Value(), v, path+"[]"); !ok {
				return p, false
			}
		}
		return "", true
	case reflect.Slice, reflect.Array:
		if x.Len() != y.Len() {
			return fmt.Sprintf("%s (len %d, restored %d)", path, x.Len(), y.Len()), false
		}
		for i := range x.Len() {
			if p, ok := equalState(x.Index(i), y.Index(i), fmt.Sprintf("%s[%d]", path, i)); !ok {
				return p, false
			}
		}
		return "", true
	case reflect.String:
		return path, x.String() == y.String()
	case reflect.Bool:
		return path, x.Bool() == y.Bool()
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return path, x.Int() == y.Int()
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr:
		return path, x.Uint() == y.Uint()
	case reflect.Float32, reflect.Float64:
		return path, x.Float() == y.Float()
	case reflect.UnsafePointer:
		return path, x.Pointer() == y.Pointer()
	default:
		return path + " (" + x.Kind().String() + ")", false
	}
}
