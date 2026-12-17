package dataflow

import (
	"cmp"
	"context"
	"io"
	"slices"

	"github.com/uhstray-io/stream/zset"
)

// Agg describes an aggregate over the rows of a group.
//
// The accumulator starts at the zero value of A. Add folds one change into
// it; w is the change's weight and can be negative (a removal). Result turns
// the accumulator into the group's value; count is the number of rows in the
// group (the sum of weights), always positive when Result is called.
type Agg[T, A, R any] struct {
	Add    func(acc A, row T, w int64) A
	Result func(acc A, count int64) R
}

// GroupNode keeps an accumulator per group and emits, for every group that a
// batch changed, -old +new output rows. When a group becomes empty it emits
// only the retraction. When the value did not change it emits nothing.
type GroupNode[T any, K comparable, A any, R, O comparable] struct {
	nodeBase
	keySharing[K]
	key    func(T) K
	agg    Agg[T, A, R]
	out    func(K, R) O
	state  map[K]*groupState[A, O]
	dirty  dirtySet[K] // groups changed since the last snapshot
	counts stateCount  // what the last Step did to the groups
}

type groupState[A any, O comparable] struct {
	acc    A
	count  int64
	out    O
	hasOut bool
	// touched is set, during Step, on the groups the batch has changed. It
	// fits in the padding after hasOut, so it costs no memory.
	touched bool
}

// NewGroup returns an aggregate node over input. key picks the group of a
// row, agg computes the group's value, and out builds the output row.
func NewGroup[T any, K comparable, A any, R, O comparable](input NodeID, key func(T) K, agg Agg[T, A, R], out func(K, R) O) *GroupNode[T, K, A, R, O] {
	return &GroupNode[T, K, A, R, O]{
		nodeBase: newBase("group", input),
		key:      key,
		agg:      agg,
		out:      out,
		state:    map[K]*groupState[A, O]{},
	}
}

// Stateful implements Node.
func (n *GroupNode[T, K, A, R, O]) Stateful() bool { return true }

// StateSize implements StateSizer: the number of groups.
func (n *GroupNode[T, K, A, R, O]) StateSize() int { return len(n.state) }

// StateChanges implements StateChanger: the groups whose accumulator the
// last Step wrote, and the groups it emptied and dropped. A group the Step
// both created and emptied counts in neither. A group counts as written
// when a change landed in it, even where the value it emits is unchanged:
// the state moved, which is what these numbers are about.
func (group *GroupNode[T, K, A, R, O]) StateChanges() (updated, removed int64) {
	return group.counts.changes()
}

// Step implements Node.
func (n *GroupNode[T, K, A, R, O]) Step(_ context.Context, inputs []any) (any, error) {
	n.counts.begin()
	in, err := batchOf[T](inputs[0])
	if err != nil {
		return nil, err
	}
	var touched []K // the groups of the batch, in the order it first names them
	for _, c := range in {
		if c.Weight == 0 {
			continue
		}
		k := n.key(c.Row)
		st := n.state[k]
		if st == nil {
			st = &groupState[A, O]{}
			n.state[ownKey(n.copyKey, k)] = st
		}
		if !st.touched {
			st.touched = true
			touched = append(touched, k)
		}
		st.acc = n.agg.Add(st.acc, c.Row, c.Weight)
		st.count += c.Weight
	}
	n.dirty.add(touched)
	var out zset.Batch[O]
	// Every group left from an earlier epoch has a value, so hasOut tells
	// a group this Step emptied from one it also created.
	for _, k := range touched {
		st := n.state[k]
		st.touched = false
		if st.count <= 0 {
			if st.hasOut {
				out = append(out, zset.Change[O]{Row: st.out, Weight: -1})
				n.counts.dropped()
			}
			delete(n.state, k)
			continue
		}
		n.counts.changed()
		o := n.out(k, n.agg.Result(st.acc, st.count))
		if st.hasOut {
			if o == st.out {
				continue
			}
			out = append(out, zset.Change[O]{Row: st.out, Weight: -1})
		}
		out = append(out, zset.Change[O]{Row: o, Weight: 1})
		st.out, st.hasOut = o, true
	}
	return out, nil
}

type groupEntry[K comparable, A any, O comparable] struct {
	Key    K
	Acc    A
	Count  int64
	Out    O
	HasOut bool
}

// Snapshot implements Node.
func (n *GroupNode[T, K, A, R, O]) Snapshot(w io.Writer) error {
	es := make([]groupEntry[K, A, O], 0, len(n.state))
	for k, st := range n.state {
		es = append(es, groupEntry[K, A, O]{Key: k, Acc: st.acc, Count: st.count, Out: st.out, HasOut: st.hasOut})
	}
	return encodeState(w, es)
}

// Restore implements Node.
func (n *GroupNode[T, K, A, R, O]) Restore(r io.Reader) error {
	var es []groupEntry[K, A, O]
	if err := decodeState(r, &es); err != nil {
		return err
	}
	n.state = make(map[K]*groupState[A, O], len(es))
	for _, e := range es {
		n.state[e.Key] = &groupState[A, O]{acc: e.Acc, count: e.Count, out: e.Out, hasOut: e.HasOut}
	}
	n.dirty.clear()
	return nil
}

// groupDelta is the change of a group node's state: the groups that
// changed, and the keys of the groups that went away.
type groupDelta[K comparable, A any, O comparable] struct {
	Set []groupEntry[K, A, O]
	Del []K
}

func (n *GroupNode[T, K, A, R, O]) snapshotDelta(w io.Writer) error {
	var d groupDelta[K, A, O]
	for k := range n.dirty.keys {
		if st := n.state[k]; st != nil {
			d.Set = append(d.Set, groupEntry[K, A, O]{Key: k, Acc: st.acc, Count: st.count, Out: st.out, HasOut: st.hasOut})
		} else {
			d.Del = append(d.Del, k)
		}
	}
	return encodeState(w, d)
}

func (n *GroupNode[T, K, A, R, O]) restoreDelta(r io.Reader) error {
	var d groupDelta[K, A, O]
	if err := decodeState(r, &d); err != nil {
		return err
	}
	for _, k := range d.Del {
		delete(n.state, k)
	}
	for _, e := range d.Set {
		n.state[e.Key] = &groupState[A, O]{acc: e.Acc, count: e.Count, out: e.Out, hasOut: e.HasOut}
	}
	return nil
}

func (n *GroupNode[T, K, A, R, O]) clearDelta() { n.dirty.clear() }

// CountAgg counts the rows of a group.
func CountAgg[T any]() Agg[T, int64, int64] {
	return Agg[T, int64, int64]{
		Add:    func(n int64, _ T, w int64) int64 { return n + w },
		Result: func(n int64, _ int64) int64 { return n },
	}
}

// SumAgg adds up an integer value of the rows of a group.
func SumAgg[T any](v func(T) int64) Agg[T, int64, int64] {
	return Agg[T, int64, int64]{
		Add:    func(s int64, r T, w int64) int64 { return s + w*v(r) },
		Result: func(s int64, _ int64) int64 { return s },
	}
}

// SumFloatAgg adds up a float value of the rows of a group. Removals
// subtract, so results can differ from a fresh sum by rounding.
func SumFloatAgg[T any](v func(T) float64) Agg[T, float64, float64] {
	return Agg[T, float64, float64]{
		Add:    func(s float64, r T, w int64) float64 { return s + float64(w)*v(r) },
		Result: func(s float64, _ int64) float64 { return s },
	}
}

// AvgAgg is the mean of a float value of the rows of a group.
func AvgAgg[T any](v func(T) float64) Agg[T, float64, float64] {
	return Agg[T, float64, float64]{
		Add:    func(s float64, r T, w int64) float64 { return s + float64(w)*v(r) },
		Result: func(s float64, n int64) float64 { return s / float64(n) },
	}
}

// MinAgg is the smallest value of the rows of a group. It keeps a multiset of
// the values so that removing the minimum is correct.
func MinAgg[T any, V cmp.Ordered](v func(T) V) Agg[T, Multiset[V], V] {
	return Agg[T, Multiset[V], V]{
		Add:    func(m Multiset[V], r T, w int64) Multiset[V] { m.Add(v(r), w); return m },
		Result: func(m Multiset[V], _ int64) V { return m.Min() },
	}
}

// MaxAgg is the largest value of the rows of a group. It keeps a multiset of
// the values so that removing the maximum is correct.
func MaxAgg[T any, V cmp.Ordered](v func(T) V) Agg[T, Multiset[V], V] {
	return Agg[T, Multiset[V], V]{
		Add:    func(m Multiset[V], r T, w int64) Multiset[V] { m.Add(v(r), w); return m },
		Result: func(m Multiset[V], _ int64) V { return m.Max() },
	}
}

// Multiset is a sorted multiset of ordered values. Its fields are exported
// only so that encoding/gob can save it.
type Multiset[V cmp.Ordered] struct {
	Values []V     // sorted, distinct
	Counts []int64 // Counts[i] is the weight of Values[i]; never 0
}

// Add changes the weight of v by w.
func (m *Multiset[V]) Add(v V, w int64) {
	i, found := slices.BinarySearch(m.Values, v)
	if !found {
		if w == 0 {
			return
		}
		m.Values = slices.Insert(m.Values, i, v)
		m.Counts = slices.Insert(m.Counts, i, w)
		return
	}
	m.Counts[i] += w
	if m.Counts[i] == 0 {
		m.Values = slices.Delete(m.Values, i, i+1)
		m.Counts = slices.Delete(m.Counts, i, i+1)
	}
}

// Min returns the smallest value with a positive weight.
func (m *Multiset[V]) Min() V {
	for i, c := range m.Counts {
		if c > 0 {
			return m.Values[i]
		}
	}
	var zero V
	return zero
}

// Max returns the largest value with a positive weight.
func (m *Multiset[V]) Max() V {
	for i := len(m.Counts) - 1; i >= 0; i-- {
		if m.Counts[i] > 0 {
			return m.Values[i]
		}
	}
	var zero V
	return zero
}
