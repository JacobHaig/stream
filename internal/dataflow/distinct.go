package dataflow

import (
	"bytes"
	"context"
	"fmt"
	"io"

	"github.com/uhstray-io/stream/zset"
)

// DistinctNode keeps one row per key: the first row (in arrival order) that
// is present for that key. When that row is removed while other rows with
// the same key remain, the node switches to another one with -old +new. When
// no row is left for a key, the node retracts its row.
//
// A top-one node (NewTopOne) keeps, for each key, the row that sorts first
// by its order instead: when a row that sorts before it arrives, or the
// kept row is removed, the node switches with -old +new.
type DistinctNode[T, K comparable] struct {
	nodeBase
	key func(T) K
	// order, when it is set, picks the row a key keeps: the present row
	// that sorts first. It must be a total order, so that the kept row
	// does not depend on the order in which rows arrived.
	order func(first, second T) int
	// onlyInserts, with order set, says the input never removes a row.
	// A row that does not sort first then never will, so a key keeps
	// only its kept row.
	onlyInserts bool
	state       map[K]*distinctGroup[T]
	dirty       map[K]struct{} // keys changed since the last snapshot
	counts      stateCount     // what the last Step did to the keys
	expiry      expiry[K]
	ttl         *StateTTL // nil: keys live until no row is left (see ExpireAfter)
	sweep       ttlSweep
}

type distinctGroup[T comparable] struct {
	rows    bag[T]
	rep     T
	hasRep  bool
	touched lastTouch // with a time to live: when a Step last touched it
}

// NewDistinct returns a distinct-by-key node over input.
func NewDistinct[T, K comparable](input NodeID, key func(T) K) *DistinctNode[T, K] {
	return &DistinctNode[T, K]{nodeBase: newBase("distinct", input), key: key, state: map[K]*distinctGroup[T]{}}
}

// NewTopOne returns a node that keeps, for each key, the present row that
// sorts first by order: the row that row_number() over the key, in that
// order, numbers 1. order must be a total order on the rows.
func NewTopOne[T, K comparable](input NodeID, key func(T) K, order func(first, second T) int) *DistinctNode[T, K] {
	node := &DistinctNode[T, K]{nodeBase: newBase("top one", input), key: key, order: order, state: map[K]*distinctGroup[T]{}}
	return node
}

// OnlyInserts tells a top-one node that its input never removes a row, so
// that each key keeps one row instead of every row it has seen. A change
// with a negative weight is then an error. It returns the node.
func (node *DistinctNode[T, K]) OnlyInserts() *DistinctNode[T, K] {
	node.onlyInserts = true
	return node
}

// Stateful implements Node.
func (n *DistinctNode[T, K]) Stateful() bool { return true }

// StateSize implements StateSizer: the number of keys.
func (n *DistinctNode[T, K]) StateSize() int { return len(n.state) }

// StateChanges implements StateChanger: the keys the last Step added or
// changed, and the keys it dropped because no row was left for them. A key
// the Step both created and dropped counts in neither.
func (node *DistinctNode[T, K]) StateChanges() (updated, removed int64) { return node.counts.changes() }

// Step implements Node.
func (n *DistinctNode[T, K]) Step(_ context.Context, inputs []any) (any, error) {
	n.counts.begin()
	n.expiry.dropped = 0
	in, err := batchOf[T](inputs[0])
	if err != nil {
		return nil, err
	}
	var touched keyOrder[K]
	for _, c := range in {
		if n.onlyInserts && c.Weight < 0 {
			return nil, fmt.Errorf("%s: a row was removed from an input that only inserts", n.label)
		}
		k := n.key(c.Row)
		g := n.state[k]
		if g == nil {
			g = &distinctGroup[T]{}
			n.state[k] = g
		}
		touched.add(k)
		g.rows.add(c.Row, c.Weight)
	}
	if n.dirty == nil {
		n.dirty = map[K]struct{}{}
	}
	for _, k := range touched.keys {
		n.dirty[k] = struct{}{}
	}
	var out zset.Batch[T]
	// Every key left from an earlier epoch has a row, so hasRep tells a
	// key this Step emptied from one it also created.
	for _, k := range touched.keys {
		g := n.state[k]
		if g.rows.total <= 0 {
			if g.hasRep {
				out = append(out, zset.Change[T]{Row: g.rep, Weight: -1})
				n.counts.dropped()
			}
			delete(n.state, k)
			continue
		}
		n.counts.changed()
		n.touch(g)
		var rep T
		var ok bool
		if n.order != nil {
			rep, ok = firstInOrder(g.rows.rows, n.order)
			if ok && n.onlyInserts {
				g.rows.keepOnly(rep)
			}
		} else {
			if g.hasRep && g.rows.weight(g.rep) > 0 {
				continue
			}
			rep, ok = firstPositive(g.rows.rows)
		}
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
	for _, key := range dropExpired(n.state, &n.expiry) {
		n.dirty[key] = struct{}{}
	}
	for _, key := range n.dropUntouched() {
		n.dirty[key] = struct{}{}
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

// firstInOrder returns the row of positive weight that sorts first by
// order.
func firstInOrder[T any](rows []zset.Change[T], order func(first, second T) int) (T, bool) {
	var best T
	found := false
	for _, change := range rows {
		if change.Weight > 0 && (!found || order(change.Row, best) < 0) {
			best, found = change.Row, true
		}
	}
	return best, found
}

type distinctEntry[T, K comparable] struct {
	Key    K
	Rows   []zset.Change[T]
	Rep    T
	HasRep bool
	// Touched and TouchKnown are the group's last touch, for a time to
	// live. Binary states of version 2 and before have none.
	Touched    int64
	TouchKnown bool
}

// Snapshot implements Node.
func (n *DistinctNode[T, K]) Snapshot(w io.Writer) error {
	keys := make([]K, 0, len(n.state))
	for k := range n.state {
		keys = append(keys, k)
	}
	return n.write(w, keys, nil, false)
}

// write writes the groups of keys, then (delta) the keys in del, of groups
// that went away.
func (n *DistinctNode[T, K]) write(w io.Writer, keys, del []K, delta bool) error {
	tc, ok1 := codecOf[T]()
	kc, ok2 := codecOf[K]()
	if !ok1 || !ok2 {
		d := distinctDelta[T, K]{Del: del}
		for _, k := range keys {
			g := n.state[k]
			d.Set = append(d.Set, distinctEntry[T, K]{Key: k, Rows: g.rows.rows, Rep: g.rep, HasRep: g.hasRep,
				Touched: g.touched.at, TouchKnown: g.touched.known})
		}
		if !delta {
			return encodeState(w, d.Set) // the full form, as before
		}
		return encodeState(w, d)
	}
	sw := newStateWriter(w)
	sw.count(len(keys))
	// One cell for every representative row: see the comment in scd1's
	// snapshot. The keys are written from the slice, which is on the
	// heap already.
	var rep T
	for i := range keys {
		g := n.state[keys[i]]
		kc.put(sw, &keys[i])
		putChanges(sw, g.rows.rows, tc)
		sw.bool(g.hasRep)
		if g.hasRep {
			rep = g.rep
			tc.put(sw, &rep)
		}
		sw.bool(g.touched.known)
		if g.touched.known {
			sw.varint(g.touched.at)
		}
	}
	sw.count(len(del))
	for i := range del {
		kc.put(sw, &del[i])
	}
	return sw.close()
}

// read reads what write wrote; full is false for a delta.
func (n *DistinctNode[T, K]) read(r io.Reader, full bool) (distinctDelta[T, K], error) {
	var d distinctDelta[T, K]
	b, err := readState(r)
	if err != nil {
		return d, err
	}
	if !isBinaryState(b) {
		if full {
			err = decodeState(bytes.NewReader(b), &d.Set)
		} else {
			err = decodeState(bytes.NewReader(b), &d)
		}
		return d, err
	}
	tc, ok1 := codecOf[T]()
	kc, ok2 := codecOf[K]()
	if !ok1 || !ok2 {
		return d, fmt.Errorf("%w: binary state for a distinct of %T", ErrStateFormat, *new(T))
	}
	sr, err := newStateReader(b)
	if err != nil {
		return d, err
	}
	m := sr.count()
	for range m {
		e := distinctEntry[T, K]{Key: kc.get(sr), Rows: getChanges(sr, tc)}
		if e.HasRep = sr.bool(); e.HasRep {
			e.Rep = tc.get(sr)
		}
		if sr.version >= 3 {
			if e.TouchKnown = sr.bool(); e.TouchKnown {
				e.Touched = sr.varint()
			}
		}
		if sr.err != nil {
			break
		}
		d.Set = append(d.Set, e)
	}
	for range sr.count() {
		d.Del = append(d.Del, kc.get(sr))
	}
	return d, sr.done()
}

// distinctDelta is a set of groups (all of them in a full snapshot) and
// the keys of the groups that went away.
type distinctDelta[T, K comparable] struct {
	Set []distinctEntry[T, K]
	Del []K
}

func (n *DistinctNode[T, K]) apply(d distinctDelta[T, K]) {
	for _, k := range d.Del {
		delete(n.state, k)
	}
	for _, e := range d.Set {
		g := &distinctGroup[T]{rep: e.Rep, hasRep: e.HasRep, touched: lastTouch{at: e.Touched, known: e.TouchKnown}}
		for _, c := range e.Rows {
			g.rows.add(c.Row, c.Weight)
		}
		n.state[e.Key] = g
		if !g.touched.known && n.ttl != nil {
			// A group saved without a time (before the table had a time
			// to live, or before the clock had a value) gets the clock's
			// next value.
			n.sweep.unknowns = true
		}
	}
	n.sweep.looked = false
}

// Restore implements Node.
func (n *DistinctNode[T, K]) Restore(r io.Reader) error {
	d, err := n.read(r, true)
	if err != nil {
		return err
	}
	n.state = make(map[K]*distinctGroup[T], len(d.Set))
	n.dirty = nil
	n.apply(d)
	return nil
}

func (n *DistinctNode[T, K]) snapshotDelta(w io.Writer) error {
	var keys, del []K
	for k := range n.dirty {
		if n.state[k] != nil {
			keys = append(keys, k)
		} else {
			del = append(del, k)
		}
	}
	return n.write(w, keys, del, true)
}

func (n *DistinctNode[T, K]) restoreDelta(r io.Reader) error {
	d, err := n.read(r, false)
	if err != nil {
		return err
	}
	n.apply(d)
	return nil
}

func (n *DistinctNode[T, K]) clearDelta() { n.dirty = nil }
