// Package zset is the data model of the stream engine: every dataset, at
// every point of a pipeline, is described per epoch by a Z-set delta, which is
// a multiset of rows with integer weights.
//
// A weight of +1 means "this row was added" and -1 means "this row was
// removed". An update is a -1 for the old row plus a +1 for the new row. The
// contents of a table are the sum (integration) of all its deltas.
//
// All functions keep the order in which rows first appear, so the output of a
// deterministic input is deterministic. The engine relies on this when it
// replays an epoch after a crash.
package zset

import (
	"iter"
	"maps"
)

// Change is one row with a weight: +1 means "this row was added", -1 means
// "this row was removed". Weights can be larger than 1 (duplicates).
type Change[T any] struct {
	Row    T
	Weight int64
}

// Batch is the set of changes for one epoch. A nil Batch is an empty delta.
type Batch[T any] []Change[T]

// Len returns the number of changes in b. Because it is a method, an erased
// batch (a Batch boxed in an interface) can report its size without knowing T.
func (b Batch[T]) Len() int { return len(b) }

// Rows yields each row of b with its weight.
func (b Batch[T]) Rows() iter.Seq2[T, int64] {
	return func(yield func(T, int64) bool) {
		for _, c := range b {
			if !yield(c.Row, c.Weight) {
				return
			}
		}
	}
}

// Insert returns a batch that adds each row once (weight +1).
func Insert[T any](rows ...T) Batch[T] {
	b := make(Batch[T], len(rows))
	for i, r := range rows {
		b[i] = Change[T]{Row: r, Weight: 1}
	}
	return b
}

// Delete returns a batch that removes each row once (weight -1).
func Delete[T any](rows ...T) Batch[T] {
	b := make(Batch[T], len(rows))
	for i, r := range rows {
		b[i] = Change[T]{Row: r, Weight: -1}
	}
	return b
}

// Update returns the batch that replaces old with new: -1 old, +1 new.
func Update[T any](old, new T) Batch[T] {
	return Batch[T]{{Row: old, Weight: -1}, {Row: new, Weight: 1}}
}

// Consolidate merges equal rows by adding their weights and drops rows whose
// weight sums to zero. Rows keep the order of their first appearance.
func Consolidate[T comparable](b Batch[T]) Batch[T] {
	return ConsolidateBy(b, func(r T) T { return r })
}

// ConsolidateBy is Consolidate for rows that are equal when their keys are
// equal. The first row seen for a key represents all rows with that key.
func ConsolidateBy[T any, K comparable](b Batch[T], key func(T) K) Batch[T] {
	if len(b) < 2 {
		if len(b) == 1 && b[0].Weight == 0 {
			return nil
		}
		return b
	}
	pos := make(map[K]int, len(b))
	out := make(Batch[T], 0, len(b))
	for _, c := range b {
		k := key(c.Row)
		if i, ok := pos[k]; ok {
			out[i].Weight += c.Weight
			continue
		}
		pos[k] = len(out)
		out = append(out, c)
	}
	n := 0
	for _, c := range out {
		if c.Weight != 0 {
			out[n] = c
			n++
		}
	}
	clear(out[n:])
	return out[:n]
}

// Negate returns a new batch with every weight negated.
func Negate[T any](b Batch[T]) Batch[T] {
	out := make(Batch[T], len(b))
	for i, c := range b {
		out[i] = Change[T]{Row: c.Row, Weight: -c.Weight}
	}
	return out
}

// Concat returns the union (sum) of the batches without consolidating.
func Concat[T any](bs ...Batch[T]) Batch[T] {
	n := 0
	for _, b := range bs {
		n += len(b)
	}
	if n == 0 {
		return nil
	}
	out := make(Batch[T], 0, n)
	for _, b := range bs {
		out = append(out, b...)
	}
	return out
}

// Add returns the consolidated sum of the batches.
func Add[T comparable](bs ...Batch[T]) Batch[T] {
	return Consolidate(Concat(bs...))
}

// Scale returns a new batch with every weight multiplied by w.
func Scale[T any](b Batch[T], w int64) Batch[T] {
	out := make(Batch[T], len(b))
	for i, c := range b {
		out[i] = Change[T]{Row: c.Row, Weight: c.Weight * w}
	}
	return out
}

// HasRetractions reports whether any change in b has a negative weight.
func HasRetractions[T any](b Batch[T]) bool {
	for _, c := range b {
		if c.Weight < 0 {
			return true
		}
	}
	return false
}

// Integrate adds the changes of b into the multiset m and deletes rows whose
// weight becomes zero. m is the integrated contents of a table; b is a delta.
func Integrate[T comparable](m map[T]int64, b Batch[T]) {
	for _, c := range b {
		if w := m[c.Row] + c.Weight; w != 0 {
			m[c.Row] = w
		} else {
			delete(m, c.Row)
		}
	}
}

// ToMap returns the integrated contents of b as a multiset.
func ToMap[T comparable](b Batch[T]) map[T]int64 {
	m := make(map[T]int64, len(b))
	Integrate(m, b)
	return m
}

// FromMap returns the multiset m as a batch, in no particular order.
func FromMap[T comparable](m map[T]int64) Batch[T] {
	out := make(Batch[T], 0, len(m))
	for r, w := range m {
		if w != 0 {
			out = append(out, Change[T]{Row: r, Weight: w})
		}
	}
	return out
}

// Diff returns the delta that turns multiset from into multiset to.
func Diff[T comparable](from, to map[T]int64) Batch[T] {
	var out Batch[T]
	for r, w := range to {
		if d := w - from[r]; d != 0 {
			out = append(out, Change[T]{Row: r, Weight: d})
		}
	}
	for r, w := range from {
		if _, ok := to[r]; !ok {
			out = append(out, Change[T]{Row: r, Weight: -w})
		}
	}
	return out
}

// Equal reports whether a and b describe the same multiset.
func Equal[T comparable](a, b Batch[T]) bool {
	return maps.Equal(ToMap(a), ToMap(b))
}
