package typed

import (
	"github.com/uhstray-io/stream/internal/dataflow"
)

// Stream is a typed stream of changes inside a pipeline. Streams come from
// Pipeline methods and from operators; the zero Stream is not usable.
//
// A Stream is a definition: operators only add nodes to the pipeline.
type Stream[T comparable] struct {
	p        *Pipeline
	id       dataflow.NodeID
	table    string
	location string
}

// newStream adds a node definition to p and returns its stream.
func newStream[T comparable](p *Pipeline, d nodeDef) Stream[T] {
	return Stream[T]{p: p, id: p.add(d)}
}

// pipeline returns s's pipeline, panicking on the zero Stream.
func (s Stream[T]) pipeline() *Pipeline {
	if s.p == nil {
		panic("stream: the zero Stream is not a stream; streams come from Pipeline methods")
	}
	return s.p
}

// Table returns the name of the table that s is the output of, or "" when s
// is not a table.
func (s Stream[T]) Table() string { return s.table }

// Location returns where the table that s is the output of is stored: its
// Location option, or the pipeline's Storage joined with the table name (see
// stream.TableLocation). It is "" when s is not a table or no location was given.
// A pipeline that reads this table can use it as the table's URL.
func (s Stream[T]) Location() string { return s.location }

// Pipeline returns the pipeline that s belongs to.
func (s Stream[T]) Pipeline() *Pipeline { return s.p }

// Filter keeps the rows for which keep returns true.
func (s Stream[T]) Filter(keep func(T) bool) Stream[T] {
	p := s.pipeline()
	need(p, keep != nil, "Filter", "the function")
	in := s.id
	return newStream[T](p, nodeDef{
		build:    func(*graphBuild) dataflow.Node { return dataflow.NewFilter(in, keep) },
		retracts: p.retracts(in),
	})
}

// Map applies f to every row.
func (s Stream[T]) Map[U comparable](f func(T) U) Stream[U] {
	p := s.pipeline()
	need(p, f != nil, "Map", "the function")
	in := s.id
	return newStream[U](p, nodeDef{
		build:    func(*graphBuild) dataflow.Node { return dataflow.NewMap(in, f) },
		retracts: p.retracts(in),
	})
}

// FlatMap turns every row into zero or more rows.
func (s Stream[T]) FlatMap[U comparable](f func(T) []U) Stream[U] {
	p := s.pipeline()
	need(p, f != nil, "FlatMap", "the function")
	in := s.id
	return newStream[U](p, nodeDef{
		build:    func(*graphBuild) dataflow.Node { return dataflow.NewFlatMap(in, f) },
		retracts: p.retracts(in),
	})
}

// Union combines s with others, keeping duplicates (like UNION ALL).
func (s Stream[T]) Union(others ...Stream[T]) Stream[T] {
	p := s.pipeline()
	ids := []dataflow.NodeID{s.id}
	retracts := p.retracts(s.id)
	for _, o := range others {
		owns(p, "Union", o)
		ids = append(ids, o.id)
		if retracts == "" && o.p == p {
			retracts = p.retracts(o.id)
		}
	}
	return newStream[T](p, nodeDef{
		build:    func(*graphBuild) dataflow.Node { return dataflow.NewUnion[T](ids...) },
		retracts: retracts,
	})
}

// DistinctBy keeps one row per key. The row kept for a key is the first one
// that arrived for it; if that row is removed while other rows with the same
// key remain, another of them replaces it.
func (s Stream[T]) DistinctBy[K comparable](key func(T) K) Stream[T] {
	p := s.pipeline()
	need(p, key != nil, "DistinctBy", "the key function")
	in := s.id
	return newStream[T](p, nodeDef{
		build:    func(*graphBuild) dataflow.Node { return dataflow.NewDistinct(in, key) },
		retracts: p.retracts(in),
	})
}

// SemiJoin keeps the rows of s whose key (lk) matches the key (rk) of at
// least one row of other. A row of s is kept once, however many rows of
// other match it.
func (s Stream[T]) SemiJoin[U, K comparable](other Stream[U], lk func(T) K, rk func(U) K) Stream[T] {
	return semiJoin(s, other, lk, rk, false)
}

// AntiJoin keeps the rows of s whose key (lk) matches no row of other (rk).
func (s Stream[T]) AntiJoin[U, K comparable](other Stream[U], lk func(T) K, rk func(U) K) Stream[T] {
	return semiJoin(s, other, lk, rk, true)
}

func semiJoin[T, U, K comparable](s Stream[T], other Stream[U], lk func(T) K, rk func(U) K, anti bool) Stream[T] {
	op := "SemiJoin"
	if anti {
		op = "AntiJoin"
	}
	p := s.pipeline()
	owns(p, op, other)
	need(p, lk != nil, op, "the left key function")
	need(p, rk != nil, op, "the right key function")
	retracts := p.retracts(s.id)
	if retracts == "" && other.p == p {
		retracts = p.retracts(other.id)
	}
	if anti {
		retracts = "an AntiJoin retracts rows when a match appears"
	}
	l, r := s.id, other.id
	return newStream[T](p, nodeDef{
		build:    func(*graphBuild) dataflow.Node { return dataflow.NewSemiJoin(anti, l, r, lk, rk) },
		retracts: retracts,
	})
}
