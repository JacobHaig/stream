package stream_test

import (
	"fmt"
	"maps"
	"testing"

	"github.com/uhstray-io/stream/stream"
	"github.com/uhstray-io/stream/stream/streamtest"
	"github.com/uhstray-io/stream/stream/streamtest/ref"
	"github.com/uhstray-io/stream/zset"
)

func isEven(i item) bool                             { return i.Val%2 == 0 }
func doubled(i item) int64                           { return 2 * i.Val }
func valFloat(i item) float64                        { return float64(i.Val) }
func valPlusKey(i item) []int64                      { return []int64{i.Val, i.Key, i.Val} }
func keyAndVal(i item) [2]int64                      { return [2]int64{i.Key, i.Val} }
func positive(i item) bool                           { return i.Val > 0 }
func notPositive(i item) bool                        { return i.Val <= 0 }
func keyOfItemPair(p stream.Pair[item, other]) int64 { return p.Left.Key }

func TestFilterProperty(t *testing.T) {
	checkUnary(t,
		func(s stream.Stream[item]) stream.Stream[item] { return s.Filter(isEven) },
		func(in ref.Multiset[item]) ref.Multiset[item] { return ref.Filter(in, isEven) })
}

func TestMapProperty(t *testing.T) {
	checkUnary(t,
		func(s stream.Stream[item]) stream.Stream[int64] { return s.Map(doubled) },
		func(in ref.Multiset[item]) ref.Multiset[int64] { return ref.Map(in, doubled) })
}

func TestFlatMapProperty(t *testing.T) {
	checkUnary(t,
		func(s stream.Stream[item]) stream.Stream[int64] { return s.FlatMap(valPlusKey) },
		func(in ref.Multiset[item]) ref.Multiset[int64] { return ref.FlatMap(in, valPlusKey) })
}

func TestUnionProperty(t *testing.T) {
	checkUnary(t,
		func(s stream.Stream[item]) stream.Stream[item] {
			return s.Filter(positive).Union(s.Filter(notPositive), s.Filter(isEven))
		},
		func(in ref.Multiset[item]) ref.Multiset[item] {
			return ref.Union(ref.Filter(in, positive), ref.Filter(in, notPositive), ref.Filter(in, isEven))
		})
}

func TestCountProperty(t *testing.T) {
	checkUnary(t,
		func(s stream.Stream[item]) stream.Stream[stream.KV[int64, int64]] { return s.GroupBy(itemKey).Count() },
		func(in ref.Multiset[item]) ref.Multiset[stream.KV[int64, int64]] { return ref.Count(in, itemKey) })
}

func TestSumProperty(t *testing.T) {
	checkUnary(t,
		func(s stream.Stream[item]) stream.Stream[stream.KV[int64, int64]] {
			return s.GroupBy(itemKey).Sum(itemVal)
		},
		func(in ref.Multiset[item]) ref.Multiset[stream.KV[int64, int64]] {
			return ref.Sum(in, itemKey, itemVal)
		})
}

func TestSumFloatProperty(t *testing.T) {
	checkUnary(t,
		func(s stream.Stream[item]) stream.Stream[stream.KV[int64, float64]] {
			return s.GroupBy(itemKey).SumFloat(valFloat)
		},
		func(in ref.Multiset[item]) ref.Multiset[stream.KV[int64, float64]] {
			return ref.SumFloat(in, itemKey, valFloat)
		})
}

func TestAvgProperty(t *testing.T) {
	checkUnary(t,
		func(s stream.Stream[item]) stream.Stream[stream.KV[int64, float64]] {
			return s.GroupBy(itemKey).Avg(valFloat)
		},
		func(in ref.Multiset[item]) ref.Multiset[stream.KV[int64, float64]] {
			return ref.Avg(in, itemKey, valFloat)
		})
}

func TestMinProperty(t *testing.T) {
	checkUnary(t,
		func(s stream.Stream[item]) stream.Stream[stream.KV[int64, int64]] {
			return s.GroupBy(itemKey).Min(itemVal)
		},
		func(in ref.Multiset[item]) ref.Multiset[stream.KV[int64, int64]] {
			return ref.Min(in, itemKey, itemVal)
		})
}

func TestMaxProperty(t *testing.T) {
	checkUnary(t,
		func(s stream.Stream[item]) stream.Stream[stream.KV[int64, int64]] {
			return s.GroupBy(itemKey).Max(itemVal)
		},
		func(in ref.Multiset[item]) ref.Multiset[stream.KV[int64, int64]] {
			return ref.Max(in, itemKey, itemVal)
		})
}

// sumOfSquares is a user-defined aggregate.
type sumOfSquares struct{}

func (sumOfSquares) Add(acc int64, i item) int64    { return acc + i.Val*i.Val }
func (sumOfSquares) Remove(acc int64, i item) int64 { return acc - i.Val*i.Val }
func (sumOfSquares) Result(acc int64) int64         { return acc }

func TestAggregateProperty(t *testing.T) {
	checkUnary(t,
		func(s stream.Stream[item]) stream.Stream[stream.KV[int64, int64]] {
			return s.GroupBy(itemKey).Aggregate(stream.Aggregator[item, int64, int64](sumOfSquares{}))
		},
		func(in ref.Multiset[item]) ref.Multiset[stream.KV[int64, int64]] {
			return ref.Aggregate(in, itemKey, stream.Aggregator[item, int64, int64](sumOfSquares{}))
		})
}

func TestChainProperty(t *testing.T) {
	// Filter, then Map, then a grouped Max over the mapped rows.
	key := func(kv [2]int64) int64 { return kv[0] }
	val := func(kv [2]int64) int64 { return kv[1] }
	checkUnary(t,
		func(s stream.Stream[item]) stream.Stream[stream.KV[int64, int64]] {
			return s.Filter(positive).Map(keyAndVal).GroupBy(key).Max(val)
		},
		func(in ref.Multiset[item]) ref.Multiset[stream.KV[int64, int64]] {
			return ref.Max(ref.Map(ref.Filter(in, positive), keyAndVal), key, val)
		})
}

func TestDistinctByProperty(t *testing.T) {
	for seed := range seeds {
		rng := rngFor(seed)
		src := streamtest.NewSource[item]("items").AllowRetractions()
		p := stream.NewPipeline("prop")
		out := p.MaterializedView("out", p.Read(src).DistinctBy(itemKey))
		h := streamtest.MustNew(t, p)
		g := newGen(rng, randItem)
		for epoch := 1; epoch <= epochs; epoch++ {
			src.Push(g.next())
			h.MustStep(t)
			where := fmt.Sprintf("seed %d epoch %d", seed, epoch)
			got := streamtest.Contents(h, out)
			keys := map[int64]bool{}
			for r, w := range got {
				if w != 1 {
					t.Fatalf("%s: row %+v has weight %d, want 1", where, r, w)
				}
				if g.live[r] <= 0 {
					t.Fatalf("%s: row %+v is not in the input", where, r)
				}
				if keys[r.Key] {
					t.Fatalf("%s: key %d appears twice", where, r.Key)
				}
				keys[r.Key] = true
			}
			if want := ref.Keys(g.live, itemKey); !maps.Equal(keys, want) {
				t.Fatalf("%s: keys %v, want %v", where, keys, want)
			}
		}
	}
}

func TestJoinProperty(t *testing.T) {
	checkBinary(t,
		func(a stream.Stream[item], b stream.Stream[other]) stream.Stream[stream.Pair[item, other]] {
			return stream.Join(a, b, itemKey, otherKey)
		},
		func(a ref.Multiset[item], b ref.Multiset[other]) ref.Multiset[stream.Pair[item, other]] {
			return ref.Join(a, b, itemKey, otherKey)
		})
}

func TestLeftJoinProperty(t *testing.T) {
	checkBinary(t,
		func(a stream.Stream[item], b stream.Stream[other]) stream.Stream[stream.Pair[item, stream.Opt[other]]] {
			return stream.LeftJoin(a, b, itemKey, otherKey)
		},
		func(a ref.Multiset[item], b ref.Multiset[other]) ref.Multiset[stream.Pair[item, stream.Opt[other]]] {
			return ref.LeftJoin(a, b, itemKey, otherKey)
		})
}

func TestFullJoinProperty(t *testing.T) {
	type P = stream.Pair[stream.Opt[item], stream.Opt[other]]
	checkBinary(t,
		func(a stream.Stream[item], b stream.Stream[other]) stream.Stream[P] {
			return stream.FullJoin(a, b, itemKey, otherKey)
		},
		func(a ref.Multiset[item], b ref.Multiset[other]) ref.Multiset[P] {
			return ref.FullJoin(a, b, itemKey, otherKey)
		})
}

func TestSemiJoinProperty(t *testing.T) {
	checkBinary(t,
		func(a stream.Stream[item], b stream.Stream[other]) stream.Stream[item] {
			return a.SemiJoin(b, itemKey, otherKey)
		},
		func(a ref.Multiset[item], b ref.Multiset[other]) ref.Multiset[item] {
			return ref.SemiJoin(a, b, itemKey, otherKey)
		})
}

func TestAntiJoinProperty(t *testing.T) {
	checkBinary(t,
		func(a stream.Stream[item], b stream.Stream[other]) stream.Stream[item] {
			return a.AntiJoin(b, itemKey, otherKey)
		},
		func(a ref.Multiset[item], b ref.Multiset[other]) ref.Multiset[item] {
			return ref.AntiJoin(a, b, itemKey, otherKey)
		})
}

func TestJoinThenAggregateProperty(t *testing.T) {
	checkBinary(t,
		func(a stream.Stream[item], b stream.Stream[other]) stream.Stream[stream.KV[int64, int64]] {
			return stream.Join(a, b, itemKey, otherKey).GroupBy(keyOfItemPair).Count()
		},
		func(a ref.Multiset[item], b ref.Multiset[other]) ref.Multiset[stream.KV[int64, int64]] {
			return ref.Count(ref.Join(a, b, itemKey, otherKey), keyOfItemPair)
		})
}

// LookupJoin is not a function of the integrated inputs: each left change is
// joined with the right side as it is in that epoch. The reference sums,
// over epochs, ΔL ⋈ R(after the epoch).
func TestLookupJoinProperty(t *testing.T) {
	for seed := range seeds {
		rng := rngFor(seed)
		left := streamtest.NewSource[item]("left").AllowRetractions()
		right := streamtest.NewSource[other]("right").AllowRetractions()
		p := stream.NewPipeline("prop")
		out := p.MaterializedView("out", stream.LookupJoin(p.Read(left), p.Read(right), itemKey, otherKey))
		h := streamtest.MustNew(t, p)
		gl, gr := newGen(rng, randItem), newGen(rng, randOther)
		want := ref.Multiset[stream.Pair[item, other]]{}
		for epoch := 1; epoch <= epochs; epoch++ {
			dl := gl.next()
			left.Push(dl)
			right.Push(gr.next())
			h.MustStep(t)
			for r, w := range ref.Join(zset.ToMap(dl), gr.live, itemKey, otherKey) {
				zset.Integrate(want, zset.Batch[stream.Pair[item, other]]{{Row: r, Weight: w}})
			}
			assertMultiset(t, fmt.Sprintf("seed %d epoch %d", seed, epoch), streamtest.Contents(h, out), want)
		}
	}
}

// With append-only inputs, a LookupJoin's output is append-only even when
// the right side changes later, so it can feed a streaming table.
func TestLookupJoinIsAppendOnly(t *testing.T) {
	orders := streamtest.NewSource[item]("orders")
	dims := streamtest.NewSource[other]("dims").AllowRetractions()
	p := stream.NewPipeline("lookup")
	dimTable := p.MaterializedView("dims", p.Read(dims))
	enriched := p.StreamingTable("enriched", stream.LookupJoin(p.Read(orders), dimTable, itemKey, otherKey))
	h := streamtest.MustNew(t, p)

	dims.Insert(other{ID: 1, Key: 1, Tag: "a"})
	orders.Insert(item{ID: 1, Key: 1, Val: 5})
	h.MustStep(t)
	dims.Push(zset.Update(other{ID: 1, Key: 1, Tag: "a"}, other{ID: 1, Key: 1, Tag: "b"}))
	orders.Insert(item{ID: 2, Key: 1, Val: 6})
	h.MustStep(t)

	want := map[stream.Pair[item, other]]int64{
		{Left: item{ID: 1, Key: 1, Val: 5}, Right: other{ID: 1, Key: 1, Tag: "a"}}: 1,
		{Left: item{ID: 2, Key: 1, Val: 6}, Right: other{ID: 1, Key: 1, Tag: "b"}}: 1,
	}
	assertMultiset(t, "enriched", streamtest.Contents(h, enriched), want)
}
