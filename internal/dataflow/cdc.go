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
	return newSCD1(key, seq, isDelete)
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
	counts   stateCount           // what the last step did to the keys
}

func (s *scd2[T, K, O]) step(in zset.Batch[T]) (zset.Batch[O], error) {
	s.counts.begin()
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
		s.counts.changed()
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

// stateChanges returns the keys whose history the last step added events
// to, new keys included. A key's history is never taken out of the state,
// a delete only closes the current version, so removed is always 0.
func (scd *scd2[T, K, O]) stateChanges() (updated, removed int64) { return scd.counts.changes() }

func (s *scd2[T, K, O]) snapshot(w io.Writer) error {
	kc, ok1 := codecOf[K]()
	tc, ok2 := codecOf[T]()
	if !ok1 || !ok2 {
		return encodeState(w, s.state)
	}
	sw := newStateWriter(w)
	sw.count(len(s.state))
	// One cell for every key: see the comment in scd1's snapshot.
	var key K
	for k, evs := range s.state {
		key = k
		putSCD2(sw, &key, evs, kc, tc)
	}
	return sw.close()
}

// putSCD2 writes one key of an SCD type 2 state: its events in order. It
// takes the key by pointer so that the caller can reuse the cell.
func putSCD2[T, K any](writer *stateWriter, key *K, evs []scd2Event[T], keyCodec codec[K], rowCodec codec[T]) {
	keyCodec.put(writer, key)
	writer.count(len(evs))
	for i := range evs {
		writer.varint(evs[i].Seq)
		writer.bool(evs[i].Delete)
		rowCodec.put(writer, &evs[i].Row)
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
	for i := range keys {
		putSCD2(sw, &keys[i], s.state[keys[i]], kc, tc)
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
