package typed

import (
	"cmp"

	"github.com/uhstray-io/stream/internal/dataflow"
)

// Grouped is a stream whose rows are grouped by a key. Its methods aggregate
// each group into one KV row. Every result is kept up to date: when a group
// changes, its old row is retracted and the new one added; when a group
// becomes empty, its row is retracted.
type Grouped[T, K comparable] struct {
	s   Stream[T]
	key func(T) K
}

// GroupBy groups the rows of s by key.
func (s Stream[T]) GroupBy[K comparable](key func(T) K) Grouped[T, K] {
	need(s.pipeline(), key != nil, "GroupBy", "the key function")
	return Grouped[T, K]{s: s, key: key}
}

// Count counts the rows of each group.
func (g Grouped[T, K]) Count() Stream[KV[K, int64]] {
	return aggregate(g, "Count", true, dataflow.CountAgg[T]())
}

// Sum adds up value over the rows of each group. An epoch that leaves a sum
// an int64 cannot hold fails, and its error names the group.
func (g Grouped[T, K]) Sum(value func(T) int64) Stream[KV[K, int64]] {
	return aggregate(g, "Sum", value != nil, dataflow.SumAgg(value))
}

// SumFloat adds up value over the rows of each group. The sum is exact and
// rounded once, so it depends only on the rows of the group: not on the
// order they came in, nor on rows that have left it.
func (g Grouped[T, K]) SumFloat(value func(T) float64) Stream[KV[K, float64]] {
	return aggregate(g, "SumFloat", value != nil, dataflow.SumFloatAgg(value))
}

// Avg is the mean of value over the rows of each group, exact and rounded
// once as in SumFloat.
func (g Grouped[T, K]) Avg(value func(T) float64) Stream[KV[K, float64]] {
	return aggregate(g, "Avg", value != nil, dataflow.AvgAgg(value))
}

// Min is the smallest value over the rows of each group. It keeps all values
// of each group, so that removing the smallest one is correct.
func (g Grouped[T, K]) Min[V cmp.Ordered](value func(T) V) Stream[KV[K, V]] {
	return aggregate(g, "Min", value != nil, dataflow.MinAgg(value))
}

// Max is the largest value over the rows of each group. It keeps all values
// of each group, so that removing the largest one is correct.
func (g Grouped[T, K]) Max[V cmp.Ordered](value func(T) V) Stream[KV[K, V]] {
	return aggregate(g, "Max", value != nil, dataflow.MaxAgg(value))
}

// Aggregator is a user-defined aggregate. The accumulator of a new group is
// the zero value of A. Add folds a new row into the accumulator, Remove
// takes a removed row out of it, and Result returns the group's value.
// Accumulators are saved in checkpoints, so A must be gob-encodable.
type Aggregator[T, A, R any] interface {
	Add(acc A, row T) A
	Remove(acc A, row T) A
	Result(acc A) R
}

// Aggregate computes a user-defined aggregate for each group.
func (g Grouped[T, K]) Aggregate[A any, R comparable](agg Aggregator[T, A, R]) Stream[KV[K, R]] {
	if agg == nil {
		return aggregate(g, "Aggregate", false, dataflow.Agg[T, A, R]{})
	}
	return aggregate(g, "Aggregate", true, dataflow.Agg[T, A, R]{
		Add: func(acc A, row T, w int64) A {
			for ; w > 0; w-- {
				acc = agg.Add(acc, row)
			}
			for ; w < 0; w++ {
				acc = agg.Remove(acc, row)
			}
			return acc
		},
		Result: func(acc A, _ int64) (R, error) { return agg.Result(acc), nil },
	})
}

func aggregate[T, K comparable, A any, R comparable](g Grouped[T, K], op string, ok bool, agg dataflow.Agg[T, A, R]) Stream[KV[K, R]] {
	p := g.s.pipeline()
	need(p, ok, op, "the argument")
	in, key := g.s.id, g.key
	return newStream[KV[K, R]](p, nodeDef{
		build: func(*graphBuild) dataflow.Node {
			return dataflow.NewGroup(in, key, agg, func(k K, r R) KV[K, R] { return KV[K, R]{Key: k, Value: r} })
		},
		retracts: op + " updates its results",
	})
}
