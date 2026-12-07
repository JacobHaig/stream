package dataflow

import (
	"context"
	"io"

	"github.com/uhstray-io/stream/zset"
)

// DistinctNode keeps one row per key: the first row (in arrival order) that
// is present for that key. When that row is removed while other rows with
// the same key remain, the node switches to another one with -old +new. When
// no row is left for a key, the node retracts its row.
type DistinctNode[T, K comparable] struct {
	nodeBase
	key   func(T) K
	state map[K]*distinctGroup[T]
}

type distinctGroup[T comparable] struct {
	rows   bag[T]
	rep    T
	hasRep bool
}

// NewDistinct returns a distinct-by-key node over input.
func NewDistinct[T, K comparable](input NodeID, key func(T) K) *DistinctNode[T, K] {
	return &DistinctNode[T, K]{nodeBase: newBase("distinct", input), key: key, state: map[K]*distinctGroup[T]{}}
}

// Stateful implements Node.
func (n *DistinctNode[T, K]) Stateful() bool { return true }

// StateSize implements StateSizer: the number of keys.
func (n *DistinctNode[T, K]) StateSize() int { return len(n.state) }

// Step implements Node.
func (n *DistinctNode[T, K]) Step(_ context.Context, inputs []any) (any, error) {
	in, err := batchOf[T](inputs[0])
	if err != nil {
		return nil, err
	}
	var touched keyOrder[K]
	for _, c := range in {
		k := n.key(c.Row)
		g := n.state[k]
		if g == nil {
			g = &distinctGroup[T]{}
			n.state[k] = g
		}
		touched.add(k)
		g.rows.add(c.Row, c.Weight)
	}
	var out zset.Batch[T]
	for _, k := range touched.keys {
		g := n.state[k]
		if g.rows.total <= 0 {
			if g.hasRep {
				out = append(out, zset.Change[T]{Row: g.rep, Weight: -1})
			}
			delete(n.state, k)
			continue
		}
		if g.hasRep && g.rows.weight(g.rep) > 0 {
			continue
		}
		rep, ok := firstPositive(g.rows.rows)
		if !ok {
			continue
		}
		if g.hasRep {
			if g.rep == rep {
				continue
			}
			out = append(out, zset.Change[T]{Row: g.rep, Weight: -1})
		}
		out = append(out, zset.Change[T]{Row: rep, Weight: 1})
		g.rep, g.hasRep = rep, true
	}
	return out, nil
}

func firstPositive[T any](rows []zset.Change[T]) (T, bool) {
	for _, c := range rows {
		if c.Weight > 0 {
			return c.Row, true
		}
	}
	var zero T
	return zero, false
}

type distinctEntry[T, K comparable] struct {
	Key    K
	Rows   []zset.Change[T]
	Rep    T
	HasRep bool
}

// Snapshot implements Node.
func (n *DistinctNode[T, K]) Snapshot(w io.Writer) error {
	es := make([]distinctEntry[T, K], 0, len(n.state))
	for k, g := range n.state {
		es = append(es, distinctEntry[T, K]{Key: k, Rows: g.rows.rows, Rep: g.rep, HasRep: g.hasRep})
	}
	return encodeState(w, es)
}

// Restore implements Node.
func (n *DistinctNode[T, K]) Restore(r io.Reader) error {
	var es []distinctEntry[T, K]
	if err := decodeState(r, &es); err != nil {
		return err
	}
	n.state = make(map[K]*distinctGroup[T], len(es))
	for _, e := range es {
		g := &distinctGroup[T]{rep: e.Rep, hasRep: e.HasRep}
		for _, c := range e.Rows {
			g.rows.add(c.Row, c.Weight)
		}
		n.state[e.Key] = g
	}
	return nil
}
