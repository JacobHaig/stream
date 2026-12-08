package dataflow

import (
	"bytes"
	"cmp"
	"fmt"
	"io"
	"slices"

	"github.com/uhstray-io/stream/zset"
)

// AUTO CDC applies a feed of change events to a keyed table. Events are
// ordered per key by their sequence value, not by arrival, so the result does
// not depend on the order in which events arrive. Within one epoch, events
// with equal keys and sequences keep their arrival order and only the first
// one counts.

// SCD1Stage returns the stage of an SCD type 1 table: one current row (the
// latest event) per key. Use it with NewCDCTable(AutoCDC, ...).
//
// An event whose sequence is not greater than the one stored for its key is
// ignored. A delete event (isDelete, which may be nil) removes the row but
// keeps a tombstone with its sequence, so a late, older update cannot bring
// the row back. Tombstones are kept forever.
func SCD1Stage[T, K comparable](key func(T) K, seq func(T) int64, isDelete func(T) bool) Stage[T, T] {
	return &scd1[T, K]{key: key, seq: seq, isDelete: isDelete, state: map[K]scd1Entry[T]{}}
}

// SCD2Stage returns the stage of an SCD type 2 table: every version of every
// key. Use it with NewCDCTable(AutoCDCHistory, ...). version builds an
// output row from an event row and its validity: validFrom is the event's
// sequence; validTo is the sequence of the next event for the key (an
// update or a delete), or 0 when current is true.
//
// A late event is inserted into the history at its place; the versions next
// to it are fixed with -old +new changes. A delete closes the current
// version and creates no version of its own.
func SCD2Stage[T, K, O comparable](key func(T) K, seq func(T) int64, isDelete func(T) bool, version func(row T, validFrom, validTo int64, current bool) O) Stage[T, O] {
	return &scd2[T, K, O]{key: key, seq: seq, isDelete: isDelete, version: version, state: map[K][]scd2Event[T]{}}
}

// groupEvents splits a batch of events by key, keeping the order of keys and,
// within a key, the arrival order. Changes with weight 0 are skipped; a
// weight above 1 counts as one event.
func groupEvents[T any, K comparable](in zset.Batch[T], key func(T) K) ([]K, map[K][]T) {
	var keys keyOrder[K]
	events := map[K][]T{}
	for _, c := range in {
		if c.Weight <= 0 {
			continue
		}
		k := key(c.Row)
		keys.add(k)
		events[k] = append(events[k], c.Row)
	}
	return keys.keys, events
}

type scd1Entry[T any] struct {
	Seq     int64
	Row     T
	Deleted bool
	// mark is, during step, 1 + the place of the key among the keys the
	// batch touched, and 0 at other times. It fits in the padding after
	// Deleted, so it costs no memory. Gob does not save it.
	mark int32
}

// changedEntry reports whether e differs from o in what is saved.
func changedEntry[T comparable](e, o scd1Entry[T]) bool {
	return e.Seq != o.Seq || e.Row != o.Row || e.Deleted != o.Deleted
}

type scd1[T, K comparable] struct {
	key      func(T) K
	seq      func(T) int64
	isDelete func(T) bool
	state    map[K]scd1Entry[T]
	dirty    dirtyKeys[K] // keys changed since the last snapshot
}

// scd1Old is the entry before the batch of a touched key that had one: the
// key is keys[at] of step.
type scd1Old[T any] struct {
	at int32
	e  scd1Entry[T]
}

// step applies the events of in in arrival order. For each key it keeps
// the event with the greatest sequence (the first to arrive among equal
// ones) when that sequence is greater than the stored one. This is what
// sorting a key's events by sequence (stable) and taking each one with a
// greater sequence gives, without building a list of events per key. Keys
// are visited in the order of their first event; only the keys that had an
// entry before keep a copy of it.
func (s *scd1[T, K]) step(in zset.Batch[T]) (zset.Batch[T], error) {
	var keys []K
	var olds []scd1Old[T]
	for _, c := range in {
		if c.Weight <= 0 {
			continue
		}
		e := c.Row
		k := s.key(e)
		cur, has := s.state[k]
		mark := cur.mark
		first := mark == 0
		if first {
			if has {
				olds = append(olds, scd1Old[T]{at: int32(len(keys)), e: cur})
			}
			keys = append(keys, k)
			mark = int32(len(keys))
		}
		q := s.seq(e)
		if has && q <= cur.Seq {
			if first {
				cur.mark = mark
				s.state[k] = cur
			}
			continue
		}
		s.state[k] = scd1Entry[T]{Seq: q, Row: e, Deleted: s.isDelete != nil && s.isDelete(e), mark: mark}
	}
	out := make(zset.Batch[T], 0, len(keys)+len(olds))
	for i, k := range keys {
		cur := s.state[k]
		cur.mark = 0
		s.state[k] = cur
		var old scd1Entry[T]
		had := len(olds) > 0 && olds[0].at == int32(i)
		if had {
			old, olds = olds[0].e, olds[1:]
		}
		if !had || changedEntry(cur, old) {
			s.dirty.add(k, len(s.state))
		}
		oldVisible, newVisible := had && !old.Deleted, !cur.Deleted
		if oldVisible && newVisible && old.Row == cur.Row {
			continue
		}
		if oldVisible {
			out = append(out, zset.Change[T]{Row: old.Row, Weight: -1})
		}
		if newVisible {
			out = append(out, zset.Change[T]{Row: cur.Row, Weight: 1})
		}
	}
	if len(out) == 0 {
		return nil, nil
	}
	return out, nil
}

func (s *scd1[T, K]) stateful() bool { return true }
func (s *scd1[T, K]) stateSize() int { return len(s.state) }

func (s *scd1[T, K]) snapshot(w io.Writer) error {
	kc, ok1 := codecOf[K]()
	tc, ok2 := codecOf[T]()
	if !ok1 || !ok2 {
		return encodeState(w, s.state)
	}
	sw := newStateWriter(w)
	sw.count(len(s.state))
	for k, e := range s.state {
		putSCD1(sw, k, e, kc, tc)
	}
	return sw.close()
}

// putSCD1 writes one key of an SCD type 1 state.
func putSCD1[T, K any](sw *stateWriter, k K, e scd1Entry[T], kc codec[K], tc codec[T]) {
	kc.put(sw, &k)
	sw.varint(e.Seq)
	sw.bool(e.Deleted)
	tc.put(sw, &e.Row)
}

func (s *scd1[T, K]) restore(r io.Reader) error {
	b, err := readState(r)
	if err != nil {
		return err
	}
	var st map[K]scd1Entry[T]
	if isBinaryState(b) {
		st, err = s.read(b, nil)
	} else {
		err = decodeState(bytes.NewReader(b), &st)
	}
	if err != nil {
		return err
	}
	if st == nil {
		st = map[K]scd1Entry[T]{}
	}
	s.state = st
	s.dirty.clear()
	return nil
}

// read reads a binary state or delta into st (a new map when st is nil).
func (s *scd1[T, K]) read(b []byte, st map[K]scd1Entry[T]) (map[K]scd1Entry[T], error) {
	kc, ok1 := codecOf[K]()
	tc, ok2 := codecOf[T]()
	if !ok1 || !ok2 {
		return nil, fmt.Errorf("%w: binary state for AUTO CDC of %T", errState, *new(T))
	}
	sr, err := newStateReader(b)
	if err != nil {
		return nil, err
	}
	n := sr.count()
	if st == nil {
		st = make(map[K]scd1Entry[T], n)
	}
	for range n {
		k := kc.get(sr)
		e := scd1Entry[T]{Seq: sr.varint(), Deleted: sr.bool()}
		e.Row = tc.get(sr)
		if sr.err != nil {
			break
		}
		st[k] = e
	}
	return st, sr.done()
}

// deltas implements deltaStage: AUTO CDC saves deltas when its types have
// a binary codec.
func (s *scd1[T, K]) deltas() deltaNode {
	if !hasCodecs[K, T]() {
		return nil
	}
	return s
}

// snapshotDelta writes the keys changed since the last snapshot, in the
// form of a full snapshot: restoreDelta sets them.
func (s *scd1[T, K]) snapshotDelta(w io.Writer) error {
	if s.dirty.all {
		return s.snapshot(w)
	}
	kc, _ := codecOf[K]()
	tc, _ := codecOf[T]()
	keys := s.dirty.unique()
	sw := newStateWriter(w)
	sw.count(len(keys))
	for _, k := range keys {
		putSCD1(sw, k, s.state[k], kc, tc)
	}
	return sw.close()
}

func (s *scd1[T, K]) restoreDelta(r io.Reader) error {
	b, err := readState(r)
	if err != nil {
		return err
	}
	_, err = s.read(b, s.state)
	return err
}

func (s *scd1[T, K]) clearDelta() { s.dirty.clear() }

// hasCodecs reports whether K and T both have a binary codec.
func hasCodecs[K, T any]() bool {
	_, ok1 := codecOf[K]()
	_, ok2 := codecOf[T]()
	return ok1 && ok2
}

// dirtyKeys records the keys whose state changed since the last snapshot,
// for a delta. Once they are more than half of all keys (as in a first
// load) it stops recording them, and the delta holds every key: it would
// be about as large as a full snapshot anyway.
type dirtyKeys[K comparable] struct {
	keys []K
	all  bool
}

// minDirty is the number of keys that are always recorded one by one.
const minDirty = 1024

// add records k; total is the number of keys of the state.
func (d *dirtyKeys[K]) add(k K, total int) {
	if d.all {
		return
	}
	d.keys = append(d.keys, k)
	if len(d.keys) > minDirty && len(d.keys) > total/2 {
		d.keys, d.all = nil, true
	}
}

func (d *dirtyKeys[K]) clear() { d.keys, d.all = nil, false }

// unique returns the recorded keys without repeats, in the order first
// recorded.
func (d *dirtyKeys[K]) unique() []K {
	seen := make(map[K]struct{}, len(d.keys))
	out := make([]K, 0, len(d.keys))
	for _, k := range d.keys {
		if _, ok := seen[k]; !ok {
			seen[k] = struct{}{}
			out = append(out, k)
		}
	}
	return out
}

type scd2Event[T any] struct {
	Seq    int64
	Row    T
	Delete bool
}

type scd2[T, K, O comparable] struct {
	key      func(T) K
	seq      func(T) int64
	isDelete func(T) bool
	version  func(T, int64, int64, bool) O
	state    map[K][]scd2Event[T] // per key, sorted by Seq, unique Seq
	dirty    dirtyKeys[K]         // keys changed since the last snapshot
}

func (s *scd2[T, K, O]) step(in zset.Batch[T]) (zset.Batch[O], error) {
	keys, events := groupEvents(in, s.key)
	var out zset.Batch[O]
	for _, k := range keys {
		old := s.state[k]
		fresh := s.newEvents(old, events[k])
		if len(fresh) == 0 {
			continue
		}
		// Events before the first new one are unchanged, and so are their
		// versions, except the one just before it: its ValidTo changes.
		p, _ := slices.BinarySearchFunc(old, fresh[0].Seq, func(e scd2Event[T], q int64) int { return cmp.Compare(e.Seq, q) })
		start := max(p-1, 0)
		out = s.versions(out, old[start:], -1)
		merged := mergeEvents(old, fresh)
		s.state[k] = merged
		s.dirty.add(k, len(s.state))
		out = s.versions(out, merged[start:], 1)
	}
	return zset.Consolidate(out), nil
}

// newEvents returns the events of evs whose sequence is not in old, sorted
// by sequence, without duplicate sequences.
func (s *scd2[T, K, O]) newEvents(old []scd2Event[T], evs []T) []scd2Event[T] {
	fresh := make([]scd2Event[T], 0, len(evs))
	for _, e := range evs {
		fresh = append(fresh, scd2Event[T]{Seq: s.seq(e), Row: e, Delete: s.isDelete != nil && s.isDelete(e)})
	}
	slices.SortStableFunc(fresh, func(a, b scd2Event[T]) int { return cmp.Compare(a.Seq, b.Seq) })
	n := 0
	for i, e := range fresh {
		if i > 0 && e.Seq == fresh[i-1].Seq {
			continue
		}
		if _, found := slices.BinarySearchFunc(old, e.Seq, func(o scd2Event[T], q int64) int { return cmp.Compare(o.Seq, q) }); found {
			continue
		}
		fresh[n] = e
		n++
	}
	return fresh[:n]
}

// mergeEvents merges two sorted event lists into a new slice.
func mergeEvents[T any](old, fresh []scd2Event[T]) []scd2Event[T] {
	out := make([]scd2Event[T], 0, len(old)+len(fresh))
	if len(old) == 0 || fresh[0].Seq > old[len(old)-1].Seq {
		return append(append(out, old...), fresh...)
	}
	i, j := 0, 0
	for i < len(old) && j < len(fresh) {
		if old[i].Seq < fresh[j].Seq {
			out = append(out, old[i])
			i++
		} else {
			out = append(out, fresh[j])
			j++
		}
	}
	out = append(out, old[i:]...)
	return append(out, fresh[j:]...)
}

// versions appends to out the versions described by evs, each with weight w.
// The last event of evs must be the last event of its key.
func (s *scd2[T, K, O]) versions(out zset.Batch[O], evs []scd2Event[T], w int64) zset.Batch[O] {
	for i, e := range evs {
		if e.Delete {
			continue
		}
		var v O
		if i+1 < len(evs) {
			v = s.version(e.Row, e.Seq, evs[i+1].Seq, false)
		} else {
			v = s.version(e.Row, e.Seq, 0, true)
		}
		out = append(out, zset.Change[O]{Row: v, Weight: w})
	}
	return out
}

func (s *scd2[T, K, O]) stateful() bool { return true }
func (s *scd2[T, K, O]) stateSize() int { return len(s.state) }

func (s *scd2[T, K, O]) snapshot(w io.Writer) error {
	kc, ok1 := codecOf[K]()
	tc, ok2 := codecOf[T]()
	if !ok1 || !ok2 {
		return encodeState(w, s.state)
	}
	sw := newStateWriter(w)
	sw.count(len(s.state))
	for k, evs := range s.state {
		putSCD2(sw, k, evs, kc, tc)
	}
	return sw.close()
}

// putSCD2 writes one key of an SCD type 2 state: its events in order.
func putSCD2[T, K any](sw *stateWriter, k K, evs []scd2Event[T], kc codec[K], tc codec[T]) {
	kc.put(sw, &k)
	sw.count(len(evs))
	for i := range evs {
		sw.varint(evs[i].Seq)
		sw.bool(evs[i].Delete)
		tc.put(sw, &evs[i].Row)
	}
}

func (s *scd2[T, K, O]) restore(r io.Reader) error {
	b, err := readState(r)
	if err != nil {
		return err
	}
	var st map[K][]scd2Event[T]
	if isBinaryState(b) {
		st, err = s.read(b, nil)
	} else {
		err = decodeState(bytes.NewReader(b), &st)
	}
	if err != nil {
		return err
	}
	if st == nil {
		st = map[K][]scd2Event[T]{}
	}
	s.state = st
	s.dirty.clear()
	return nil
}

// read reads a binary state or delta into st (a new map when st is nil).
func (s *scd2[T, K, O]) read(b []byte, st map[K][]scd2Event[T]) (map[K][]scd2Event[T], error) {
	kc, ok1 := codecOf[K]()
	tc, ok2 := codecOf[T]()
	if !ok1 || !ok2 {
		return nil, fmt.Errorf("%w: binary state for AUTO CDC of %T", errState, *new(T))
	}
	sr, err := newStateReader(b)
	if err != nil {
		return nil, err
	}
	n := sr.count()
	if st == nil {
		st = make(map[K][]scd2Event[T], n)
	}
	for range n {
		k := kc.get(sr)
		evs := make([]scd2Event[T], sr.count())
		for i := range evs {
			evs[i].Seq = sr.varint()
			evs[i].Delete = sr.bool()
			evs[i].Row = tc.get(sr)
		}
		if sr.err != nil {
			break
		}
		if len(evs) > 0 {
			st[k] = evs
		}
	}
	return st, sr.done()
}

// deltas implements deltaStage: AUTO CDC saves deltas when its types have
// a binary codec.
func (s *scd2[T, K, O]) deltas() deltaNode {
	if !hasCodecs[K, T]() {
		return nil
	}
	return s
}

// snapshotDelta writes the keys changed since the last snapshot, with all
// their events, in the form of a full snapshot: restoreDelta sets them.
func (s *scd2[T, K, O]) snapshotDelta(w io.Writer) error {
	if s.dirty.all {
		return s.snapshot(w)
	}
	kc, _ := codecOf[K]()
	tc, _ := codecOf[T]()
	keys := s.dirty.unique()
	sw := newStateWriter(w)
	sw.count(len(keys))
	for _, k := range keys {
		putSCD2(sw, k, s.state[k], kc, tc)
	}
	return sw.close()
}

func (s *scd2[T, K, O]) restoreDelta(r io.Reader) error {
	b, err := readState(r)
	if err != nil {
		return err
	}
	_, err = s.read(b, s.state)
	return err
}

func (s *scd2[T, K, O]) clearDelta() { s.dirty.clear() }
