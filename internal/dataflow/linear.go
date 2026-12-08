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
	keep func(T) bool
}

// NewFilter returns a filter node over input.
func NewFilter[T any](input NodeID, keep func(T) bool) *FilterNode[T] {
	return &FilterNode[T]{nodeBase: newBase("filter", input), keep: keep}
}

// Step implements Node.
func (n *FilterNode[T]) Step(_ context.Context, inputs []any) (any, error) {
	in, err := batchOf[T](inputs[0])
	if err != nil {
		return nil, err
	}
	// Batches are not changed once made, so while every row passes, the
	// output is the input itself and no copy is made.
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
		return out, nil
	}
	return in, nil
}

// MapNode applies a function to every row.
type MapNode[T, U any] struct {
	nodeBase
	stateless
	f func(T) U
}

// NewMap returns a map node over input.
func NewMap[T, U any](input NodeID, f func(T) U) *MapNode[T, U] {
	return &MapNode[T, U]{nodeBase: newBase("map", input), f: f}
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
	for i, c := range in {
		out[i] = zset.Change[U]{Row: n.f(c.Row), Weight: c.Weight}
	}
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
