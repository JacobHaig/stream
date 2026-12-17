// Package ref is the reference evaluator for property tests: each function
// computes a query from scratch over integrated inputs (multisets of rows
// with weights). Property tests compare the integrated output of an
// incremental pipeline with these functions applied to the integrated
// inputs.
//
// The functions favour obviously-correct code over speed.
package ref

import (
	"cmp"
	"math/big"
	"slices"

	"github.com/uhstray-io/stream/typed"
)

// Multiset is the integrated contents of a stream: each row with its total
// weight. Rows with weight 0 are absent.
type Multiset[T comparable] = map[T]int64

func add[T comparable](m Multiset[T], r T, w int64) {
	if w == 0 {
		return
	}
	if n := m[r] + w; n != 0 {
		m[r] = n
	} else {
		delete(m, r)
	}
}

// Filter keeps the rows for which keep is true.
func Filter[T comparable](in Multiset[T], keep func(T) bool) Multiset[T] {
	out := Multiset[T]{}
	for r, w := range in {
		if keep(r) {
			add(out, r, w)
		}
	}
	return out
}

// Map applies f to every row.
func Map[T, U comparable](in Multiset[T], f func(T) U) Multiset[U] {
	out := Multiset[U]{}
	for r, w := range in {
		add(out, f(r), w)
	}
	return out
}

// FlatMap applies f to every row and keeps all results.
func FlatMap[T, U comparable](in Multiset[T], f func(T) []U) Multiset[U] {
	out := Multiset[U]{}
	for r, w := range in {
		for _, u := range f(r) {
			add(out, u, w)
		}
	}
	return out
}

// Union adds the inputs together.
func Union[T comparable](ins ...Multiset[T]) Multiset[T] {
	out := Multiset[T]{}
	for _, in := range ins {
		for r, w := range in {
			add(out, r, w)
		}
	}
	return out
}

// Keys returns the keys that have at least one row with a positive weight.
// It is the reference for DistinctBy, whose choice of row per key is not
// fixed: check the keys of the output against Keys, and that each output
// row is in the input.
func Keys[T, K comparable](in Multiset[T], key func(T) K) map[K]bool {
	out := map[K]bool{}
	for r, w := range in {
		if w > 0 {
			out[key(r)] = true
		}
	}
	return out
}

// Group computes one KV row per group with a positive total weight. f gets
// the group's rows, each repeated by its weight, in no particular order.
func Group[T, K, V comparable](in Multiset[T], key func(T) K, f func(rows []T) V) Multiset[typed.KV[K, V]] {
	groups := map[K][]T{}
	totals := map[K]int64{}
	for r, w := range in {
		k := key(r)
		totals[k] += w
		for range max(w, 0) {
			groups[k] = append(groups[k], r)
		}
	}
	out := Multiset[typed.KV[K, V]]{}
	for k, n := range totals {
		if n > 0 {
			add(out, typed.KV[K, V]{Key: k, Value: f(groups[k])}, 1)
		}
	}
	return out
}

// Count counts the rows of each group.
func Count[T, K comparable](in Multiset[T], key func(T) K) Multiset[typed.KV[K, int64]] {
	return Group(in, key, func(rows []T) int64 { return int64(len(rows)) })
}

// Sum adds up value per group.
func Sum[T, K comparable](in Multiset[T], key func(T) K, value func(T) int64) Multiset[typed.KV[K, int64]] {
	return Group(in, key, func(rows []T) int64 {
		var s int64
		for _, r := range rows {
			s += value(r)
		}
		return s
	})
}

// SumFloat adds up value per group. It rounds once, at the end.
func SumFloat[T, K comparable](in Multiset[T], key func(T) K, value func(T) float64) Multiset[typed.KV[K, float64]] {
	return Group(in, key, func(rows []T) float64 {
		nearest, _ := exactSum(rows, value).Float64()
		return nearest
	})
}

// Avg is the mean of value per group. It rounds once, at the end.
func Avg[T, K comparable](in Multiset[T], key func(T) K, value func(T) float64) Multiset[typed.KV[K, float64]] {
	return Group(in, key, func(rows []T) float64 {
		total := exactSum(rows, value)
		nearest, _ := total.Quo(total, new(big.Rat).SetInt64(int64(len(rows)))).Float64()
		return nearest
	})
}

// exactSum adds up finite values without rounding.
func exactSum[T any](rows []T, value func(T) float64) *big.Rat {
	total := new(big.Rat)
	for _, one := range rows {
		total.Add(total, new(big.Rat).SetFloat64(value(one)))
	}
	return total
}

// Min is the smallest value per group.
func Min[T, K comparable, V cmp.Ordered](in Multiset[T], key func(T) K, value func(T) V) Multiset[typed.KV[K, V]] {
	return Group(in, key, func(rows []T) V {
		vs := make([]V, len(rows))
		for i, r := range rows {
			vs[i] = value(r)
		}
		return slices.Min(vs)
	})
}

// Max is the largest value per group.
func Max[T, K comparable, V cmp.Ordered](in Multiset[T], key func(T) K, value func(T) V) Multiset[typed.KV[K, V]] {
	return Group(in, key, func(rows []T) V {
		vs := make([]V, len(rows))
		for i, r := range rows {
			vs[i] = value(r)
		}
		return slices.Max(vs)
	})
}

// Aggregate folds the rows of each group with agg.Add from the zero
// accumulator. The order of rows is unspecified, so agg must not depend on
// it.
func Aggregate[T, K comparable, A any, R comparable](in Multiset[T], key func(T) K, agg typed.Aggregator[T, A, R]) Multiset[typed.KV[K, R]] {
	return Group(in, key, func(rows []T) R {
		var acc A
		for _, r := range rows {
			acc = agg.Add(acc, r)
		}
		return agg.Result(acc)
	})
}

// Join is the inner equi-join.
func Join[L, R, K comparable](l Multiset[L], r Multiset[R], lk func(L) K, rk func(R) K) Multiset[typed.Pair[L, R]] {
	out := Multiset[typed.Pair[L, R]]{}
	for a, wa := range l {
		for b, wb := range r {
			if lk(a) == rk(b) {
				add(out, typed.Pair[L, R]{Left: a, Right: b}, wa*wb)
			}
		}
	}
	return out
}

// totals returns the total weight per key.
func totals[T, K comparable](m Multiset[T], key func(T) K) map[K]int64 {
	out := map[K]int64{}
	for r, w := range m {
		out[key(r)] += w
	}
	return out
}

// LeftJoin is the left outer equi-join. A key is matched when the right
// rows with that key have a positive total weight.
func LeftJoin[L, R, K comparable](l Multiset[L], r Multiset[R], lk func(L) K, rk func(R) K) Multiset[typed.Pair[L, typed.Opt[R]]] {
	out := Multiset[typed.Pair[L, typed.Opt[R]]]{}
	rt := totals(r, rk)
	for a, wa := range l {
		if rt[lk(a)] <= 0 {
			add(out, typed.Pair[L, typed.Opt[R]]{Left: a}, wa)
		}
	}
	for p, w := range Join(l, r, lk, rk) {
		add(out, typed.Pair[L, typed.Opt[R]]{Left: p.Left, Right: typed.Some(p.Right)}, w)
	}
	return out
}

// FullJoin is the full outer equi-join.
func FullJoin[L, R, K comparable](l Multiset[L], r Multiset[R], lk func(L) K, rk func(R) K) Multiset[typed.Pair[typed.Opt[L], typed.Opt[R]]] {
	type P = typed.Pair[typed.Opt[L], typed.Opt[R]]
	out := Multiset[P]{}
	lt, rt := totals(l, lk), totals(r, rk)
	for a, wa := range l {
		if rt[lk(a)] <= 0 {
			add(out, P{Left: typed.Some(a)}, wa)
		}
	}
	for b, wb := range r {
		if lt[rk(b)] <= 0 {
			add(out, P{Right: typed.Some(b)}, wb)
		}
	}
	for p, w := range Join(l, r, lk, rk) {
		add(out, P{Left: typed.Some(p.Left), Right: typed.Some(p.Right)}, w)
	}
	return out
}

// SemiJoin keeps the left rows whose key has a positive total weight on the
// right.
func SemiJoin[L, R, K comparable](l Multiset[L], r Multiset[R], lk func(L) K, rk func(R) K) Multiset[L] {
	rt := totals(r, rk)
	return Filter(l, func(a L) bool { return rt[lk(a)] > 0 })
}

// AntiJoin keeps the left rows whose key has no positive total weight on
// the right.
func AntiJoin[L, R, K comparable](l Multiset[L], r Multiset[R], lk func(L) K, rk func(R) K) Multiset[L] {
	rt := totals(r, rk)
	return Filter(l, func(a L) bool { return rt[lk(a)] <= 0 })
}

// sortedEvents groups events by key and sorts each group by sequence,
// keeping only the first event of each sequence value.
func sortedEvents[T, K comparable](events []T, key func(T) K, seq func(T) int64) map[K][]T {
	byKey := map[K][]T{}
	for _, e := range events {
		byKey[key(e)] = append(byKey[key(e)], e)
	}
	for k, evs := range byKey {
		slices.SortStableFunc(evs, func(a, b T) int { return cmp.Compare(seq(a), seq(b)) })
		byKey[k] = slices.CompactFunc(evs, func(a, b T) bool { return seq(a) == seq(b) })
	}
	return byKey
}

// SCD1 is the reference for AutoCDC: per key, the event with the greatest
// sequence wins; the key is absent when that event is a delete. isDelete
// may be nil.
func SCD1[T, K comparable](events []T, key func(T) K, seq func(T) int64, isDelete func(T) bool) Multiset[T] {
	out := Multiset[T]{}
	for _, evs := range sortedEvents(events, key, seq) {
		last := evs[len(evs)-1]
		if isDelete == nil || !isDelete(last) {
			add(out, last, 1)
		}
	}
	return out
}

// SCD2 is the reference for AutoCDCHistory: per key, events sorted by
// sequence; every non-delete event is a version valid until the next event,
// and the last one is current.
func SCD2[T, K comparable](events []T, key func(T) K, seq func(T) int64, isDelete func(T) bool) Multiset[typed.Versioned[T]] {
	out := Multiset[typed.Versioned[T]]{}
	for _, evs := range sortedEvents(events, key, seq) {
		for i, e := range evs {
			if isDelete != nil && isDelete(e) {
				continue
			}
			v := typed.Versioned[T]{Row: e, ValidFrom: seq(e), Current: true}
			if i+1 < len(evs) {
				v.ValidTo, v.Current = seq(evs[i+1]), false
			}
			add(out, v, 1)
		}
	}
	return out
}
