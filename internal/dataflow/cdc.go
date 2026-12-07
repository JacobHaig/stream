package dataflow

import (
	"cmp"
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
}

type scd1[T, K comparable] struct {
	key      func(T) K
	seq      func(T) int64
	isDelete func(T) bool
	state    map[K]scd1Entry[T]
}

func (s *scd1[T, K]) step(in zset.Batch[T]) (zset.Batch[T], error) {
	keys, events := groupEvents(in, s.key)
	var out zset.Batch[T]
	for _, k := range keys {
		evs := events[k]
		slices.SortStableFunc(evs, func(a, b T) int { return cmp.Compare(s.seq(a), s.seq(b)) })
		old, had := s.state[k]
		cur, has := old, had
		for _, e := range evs {
			q := s.seq(e)
			if has && q <= cur.Seq {
				continue
			}
			cur = scd1Entry[T]{Seq: q, Row: e, Deleted: s.isDelete != nil && s.isDelete(e)}
			has = true
		}
		s.state[k] = cur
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
	return out, nil
}

func (s *scd1[T, K]) stateful() bool             { return true }
func (s *scd1[T, K]) stateSize() int             { return len(s.state) }
func (s *scd1[T, K]) snapshot(w io.Writer) error { return encodeState(w, s.state) }
func (s *scd1[T, K]) restore(r io.Reader) error {
	st := map[K]scd1Entry[T]{}
	if err := decodeState(r, &st); err != nil {
		return err
	}
	s.state = st
	return nil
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

func (s *scd2[T, K, O]) stateful() bool             { return true }
func (s *scd2[T, K, O]) stateSize() int             { return len(s.state) }
func (s *scd2[T, K, O]) snapshot(w io.Writer) error { return encodeState(w, s.state) }
func (s *scd2[T, K, O]) restore(r io.Reader) error {
	st := map[K][]scd2Event[T]{}
	if err := decodeState(r, &st); err != nil {
		return err
	}
	s.state = st
	return nil
}
