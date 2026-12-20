package dataflow

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"slices"

	"github.com/uhstray-io/stream/zset"
)

// Agg describes an aggregate over the rows of a group.
//
// The accumulator starts at the zero value of A. Add folds one change into
// it; w is the change's weight and can be negative (a removal). Result turns
// the accumulator into the group's value; count is the number of rows in the
// group (the sum of weights), always positive when Result is called. Its
// error fails the epoch, and then names the group.
//
// Format is the version of the accumulator's saved form: see
// aggregateMagic. Zero means that the accumulator never changed.
type Agg[T, A, R any] struct {
	Add    func(acc A, row T, w int64) A
	Result func(acc A, count int64) (R, error)
	Format byte
}

// ErrOverflow is returned (wrapped) by Graph.Exec when a number leaves the
// range of its type: the sum of a group's integers that does not fit an
// int64, or integer arithmetic in an expression. The rows are the cause, so
// running the epoch again gives it again. A number never wraps around.
var ErrOverflow = errors.New("number out of range")

// GroupNode keeps an accumulator per group and emits, for every group that a
// batch changed, -old +new output rows. When a group becomes empty it emits
// only the retraction. When the value did not change it emits nothing.
type GroupNode[T any, K comparable, A, R any, O comparable] struct {
	nodeBase
	keySharing[K]
	key    func(T) K
	agg    Agg[T, A, R]
	out    func(K, R) O
	state  map[K]*groupState[A, O]
	dirty  dirtySet[K] // groups changed since the last snapshot
	counts stateCount  // what the last Step did to the groups
	// partial says that the next Step is not the last of its epoch. The
	// groups it leaves without a result are in unsettled.
	partial   bool
	unsettled []K
	expiry    expiry[K]
}

// stepsInParts is implemented by the nodes that must know the last Step of
// an epoch: those that gather and whose Step can fail on a value the epoch
// only passes through, and a watermark, which moves only when the epoch is
// over.
type stepsInParts interface {
	// setPartial says whether the next Step is followed by another one in
	// the same epoch.
	setPartial(partial bool)
}

func (group *GroupNode[T, K, A, R, O]) setPartial(partial bool) { group.partial = partial }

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
func NewGroup[T any, K comparable, A, R any, O comparable](input NodeID, key func(T) K, agg Agg[T, A, R], out func(K, R) O) *GroupNode[T, K, A, R, O] {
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
	n.expiry.dropped = 0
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
	// A group an earlier part of the epoch could not settle is looked at
	// again, whether this part changed it or not.
	for _, key := range n.unsettled {
		if group := n.state[key]; group != nil && !group.touched {
			group.touched = true
			touched = append(touched, key)
		}
	}
	n.unsettled = n.unsettled[:0]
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
		result, err := n.agg.Result(st.acc, st.count)
		if err != nil {
			if !n.partial {
				return nil, fmt.Errorf("group %v: %w", k, err)
			}
			// The rest of the epoch may bring it back. Until then the
			// group keeps the row it had.
			n.unsettled = append(n.unsettled, k)
			continue
		}
		o := n.out(k, result)
		if st.hasOut {
			if o == st.out {
				continue
			}
			out = append(out, zset.Change[O]{Row: st.out, Weight: -1})
		}
		out = append(out, zset.Change[O]{Row: o, Weight: 1})
		st.out, st.hasOut = o, true
	}
	if !n.partial {
		n.dirty.add(dropExpired(n.state, &n.expiry))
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
	if err := writeFormat(w, n.agg.Format); err != nil {
		return err
	}
	return encodeState(w, es)
}

// Restore implements Node.
func (n *GroupNode[T, K, A, R, O]) Restore(r io.Reader) error {
	if err := readFormat(r, n.agg.Format); err != nil {
		return err
	}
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
	if err := writeFormat(w, n.agg.Format); err != nil {
		return err
	}
	return encodeState(w, d)
}

func (n *GroupNode[T, K, A, R, O]) restoreDelta(r io.Reader) error {
	if err := readFormat(r, n.agg.Format); err != nil {
		return err
	}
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
		Result: func(n int64, _ int64) (int64, error) { return n, nil },
	}
}

// SumAgg adds up an integer value of the rows of a group. A sum that does
// not fit an int64 at the end of an epoch is ErrOverflow.
func SumAgg[T any](value func(T) int64) Agg[T, IntegerSum, int64] {
	return Agg[T, IntegerSum, int64]{
		Add: func(sum IntegerSum, changed T, weight int64) IntegerSum {
			sum.Add(value(changed), weight)
			return sum
		},
		Result: func(sum IntegerSum, _ int64) (int64, error) {
			total, fits := sum.Int64()
			if !fits {
				return 0, fmt.Errorf("%w: it is %s, and an int64 holds no more than %d", ErrOverflow, sum, int64(math.MaxInt64))
			}
			return total, nil
		},
		Format: ExactSums,
	}
}

// SumFloatAgg adds up a float value of the rows of a group. The sum is
// exact and rounded once, so it depends only on the rows that are in the
// group.
func SumFloatAgg[T any](value func(T) float64) Agg[T, FloatSum, float64] {
	return Agg[T, FloatSum, float64]{
		Add:    addFloat(value),
		Result: func(sum FloatSum, _ int64) (float64, error) { return sum.Float64(), nil },
		Format: ExactSums,
	}
}

// AvgAgg is the mean of a float value of the rows of a group, exact and
// rounded once as in SumFloatAgg.
func AvgAgg[T any](value func(T) float64) Agg[T, FloatSum, float64] {
	return Agg[T, FloatSum, float64]{
		Add:    addFloat(value),
		Result: func(sum FloatSum, count int64) (float64, error) { return sum.Mean(count), nil },
		Format: ExactSums,
	}
}

func addFloat[T any](value func(T) float64) func(FloatSum, T, int64) FloatSum {
	return func(sum FloatSum, changed T, weight int64) FloatSum {
		sum.Add(value(changed), weight)
		return sum
	}
}

// MinAgg is the smallest value of the rows of a group. It keeps a multiset of
// the values so that removing the minimum is correct.
func MinAgg[T any, V cmp.Ordered](v func(T) V) Agg[T, Multiset[V], V] {
	return Agg[T, Multiset[V], V]{
		Add:    func(m Multiset[V], r T, w int64) Multiset[V] { m.Add(v(r), w); return m },
		Result: func(m Multiset[V], _ int64) (V, error) { return m.Min(), nil },
	}
}

// MaxAgg is the largest value of the rows of a group. It keeps a multiset of
// the values so that removing the maximum is correct.
func MaxAgg[T any, V cmp.Ordered](v func(T) V) Agg[T, Multiset[V], V] {
	return Agg[T, Multiset[V], V]{
		Add:    func(m Multiset[V], r T, w int64) Multiset[V] { m.Add(v(r), w); return m },
		Result: func(m Multiset[V], _ int64) (V, error) { return m.Max(), nil },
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
