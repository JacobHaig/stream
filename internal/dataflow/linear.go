package dataflow

import (
	"context"

	"github.com/uhstray-io/stream/zset"
)

// Linear operators apply directly to deltas and keep no state:
// op(ΔA) is the change of op(A).

// FilterNode keeps the changes whose row satisfies a predicate.
type FilterNode[T any] struct {
	nodeBase
	stateless
	keep  func(T) bool
	forks *forks[func(T) bool] // nil: keep runs on one goroutine
}

// NewFilter returns a filter node over input.
func NewFilter[T any](input NodeID, keep func(T) bool) *FilterNode[T] {
	return &FilterNode[T]{nodeBase: newBase("filter", input), keep: keep}
}

// Parallel lets the node test a large batch in parts that run at the same
// time, as MapNode.Parallel does; fork returns a new copy of the
// predicate. The output is the same as without Parallel.
func (n *FilterNode[T]) Parallel(fork func() func(T) bool) *FilterNode[T] {
	n.forks = &forks[func(T) bool]{fork: fork}
	return n
}

// Step implements Node.
func (n *FilterNode[T]) Step(_ context.Context, inputs []any) (any, error) {
	in, err := batchOf[T](inputs[0])
	if err != nil {
		return nil, err
	}
	parts := 1
	if n.forks != nil {
		parts = chunks(len(in))
	}
	if parts <= 1 {
		// Batches are not changed once made, so while every row passes,
		// the output is the input itself and no copy is made.
		for i, c := range in {
			if n.keep(c.Row) {
				continue
			}
			out := make(zset.Batch[T], i, len(in)-1)
			copy(out, in[:i])
			for _, c := range in[i+1:] {
				if n.keep(c.Row) {
					out = append(out, c)
				}
			}
			if len(out) == 0 {
				return zset.Batch[T](nil), nil
			}
			return out, nil
		}
		return in, nil
	}
	fs := n.forks.get(n.keep, parts)
	// Each part first marks the rows it keeps, at a byte a row, and the
	// output is made once its size is known. Growing a slice in every part
	// allocated several times what the output holds, which for a filter
	// that nearly every row passes was the largest cost of a first load of
	// an AUTO CDC table: its filter only looks for a missing sequence.
	kept := make([]bool, len(in))
	counts := make([]int, parts)
	forChunks(len(in), parts, func(part, lo, hi int) {
		keep, count := fs[part], 0
		for i := lo; i < hi; i++ {
			if keep(in[i].Row) {
				kept[i] = true
				count++
			}
		}
		counts[part] = count
	})
	total := 0
	starts := make([]int, parts) // where the rows of each part go
	for part, count := range counts {
		starts[part] = total
		total += count
	}
	switch total {
	case 0:
		return zset.Batch[T](nil), nil
	case len(in):
		return in, nil // every row passed
	}
	out := make(zset.Batch[T], total)
	forChunks(len(in), parts, func(part, lo, hi int) {
		place := starts[part]
		for i := lo; i < hi; i++ {
			if kept[i] {
				out[place] = in[i]
				place++
			}
		}
	})
	return out, nil
}

// MapNode applies a function to every row.
type MapNode[T, U any] struct {
	nodeBase
	stateless
	f     func(T) U
	forks *forks[func(T) U] // nil: f runs on one goroutine
}

// NewMap returns a map node over input.
func NewMap[T, U any](input NodeID, f func(T) U) *MapNode[T, U] {
	return &MapNode[T, U]{nodeBase: newBase("map", input), f: f}
}

// Parallel lets the node split a large batch into parts that run at the
// same time. fork returns a new copy of the node's function: each part
// calls its own copy, so the function may keep scratch state, but copies
// must give the same results. The output is the same as without Parallel.
func (n *MapNode[T, U]) Parallel(fork func() func(T) U) *MapNode[T, U] {
	n.forks = &forks[func(T) U]{fork: fork}
	return n
}

// Step implements Node.
func (n *MapNode[T, U]) Step(_ context.Context, inputs []any) (any, error) {
	in, err := batchOf[T](inputs[0])
	if err != nil {
		return nil, err
	}
	if len(in) == 0 {
		return zset.Batch[U](nil), nil
	}
	out := make(zset.Batch[U], len(in))
	parts := 1
	if n.forks != nil {
		parts = chunks(len(in))
	}
	fs := []func(T) U{n.f}
	if parts > 1 {
		fs = n.forks.get(n.f, parts)
	}
	forChunks(len(in), parts, func(part, lo, hi int) {
		f := fs[part]
		for i, c := range in[lo:hi] {
			out[lo+i] = zset.Change[U]{Row: f(c.Row), Weight: c.Weight}
		}
	})
	return out, nil
}

// FlatMapNode turns every row into zero or more rows. Each output row has the
// weight of its input row.
type FlatMapNode[T, U any] struct {
	nodeBase
	stateless
	f func(T) []U
}

// NewFlatMap returns a flat-map node over input.
func NewFlatMap[T, U any](input NodeID, f func(T) []U) *FlatMapNode[T, U] {
	return &FlatMapNode[T, U]{nodeBase: newBase("flat_map", input), f: f}
}

// Step implements Node.
func (n *FlatMapNode[T, U]) Step(_ context.Context, inputs []any) (any, error) {
	in, err := batchOf[T](inputs[0])
	if err != nil {
		return nil, err
	}
	var out zset.Batch[U]
	for _, c := range in {
		for _, u := range n.f(c.Row) {
			out = append(out, zset.Change[U]{Row: u, Weight: c.Weight})
		}
	}
	return out, nil
}

// UnionNode adds its inputs together (a multiset union, like UNION ALL).
type UnionNode[T any] struct {
	nodeBase
	stateless
}

// NewUnion returns a union node over inputs.
func NewUnion[T any](inputs ...NodeID) *UnionNode[T] {
	return &UnionNode[T]{nodeBase: newBase("union", inputs...)}
}

// Step implements Node.
func (n *UnionNode[T]) Step(_ context.Context, inputs []any) (any, error) {
	bs := make([]zset.Batch[T], len(inputs))
	for i, v := range inputs {
		b, err := batchOf[T](v)
		if err != nil {
			return nil, err
		}
		bs[i] = b
	}
	return zset.Concat(bs...), nil
}
