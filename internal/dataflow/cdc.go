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
// the row back. Tombstones are kept forever when tombstoneTTL is nil, and
// otherwise until no event has touched them for its length: an older
// update that comes after that is taken as a new row.
func SCD1Stage[T, K comparable](key func(T) K, seq func(T) int64, isDelete func(T) bool, tombstoneTTL *StateTTL) Stage[T, T] {
	return newSCD1(key, seq, isDelete, tombstoneTTL)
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
	return newSCD2(key, seq, isDelete, version)
}

func newSCD2[T, K, O comparable](key func(T) K, seq func(T) int64, isDelete func(T) bool, version func(row T, validFrom, validTo int64, current bool) O) *scd2[T, K, O] {
	return &scd2[T, K, O]{key: key, seq: seq, isDelete: isDelete, version: version, hash: hasher[K]()}
}

// groupEvents splits a batch of events by key, keeping the order of keys and,
// within a key, the arrival order. Changes with weight 0 are skipped; a
// weight above 1 counts as one event.
// The events map is also what says whether a key is new, so there is one
// map here and not two: a keyOrder would hold the same keys a second time.
func groupEvents[T any, K comparable](in zset.Batch[T], key func(T) K) ([]K, map[K][]T) {
	var keys []K
	events := map[K][]T{}
	for _, c := range in {
		if c.Weight <= 0 {
			continue
		}
		k := key(c.Row)
		group, seen := events[k]
		if !seen {
			keys = append(keys, k)
		}
		events[k] = append(group, c.Row)
	}
	return keys, events
}

// cdcGobVersion is the version of the gob layout of the AUTO CDC stages,
// which the tables of a typed pipeline use (their rows have no binary
// codec). Version 7 holds the version, whether a watermark on the
// sequence bounded the state, and the state of each key. Before it, the
// state of SCD types 1 and 2 was a bare map of keys, and that of a stage
// with merge rules carried version 5 and no bound. The number goes on
// from the binary versions, so it is never one a gob state had before.
const cdcGobVersion = 7

// savedCDC is the state of an AUTO CDC stage in the gob format. Bounded
// says that a watermark on the sequence let go of what only events below
// it could need (cdcbound.go): a stage without a watermark must not read
// it, as it would apply such an event to a state that lacks what the
// event needs.
type savedCDC[K comparable, V any] struct {
	Version int
	Bounded bool
	Keys    map[K]V
}

// decodeCDC reads the gob state of an AUTO CDC stage; bounded says whether
// the stage has a watermark on its sequence. A state in a layout before
// version 7, Old, is told apart from damage by reading it as one, and is
// refused with ErrStateFormat, as is a state of another version and a
// bounded state when the stage has no watermark: a full refresh rebuilds
// each of them.
func decodeCDC[K comparable, V, Old any](saved []byte, bounded bool) (map[K]V, error) {
	var state savedCDC[K, V]
	if err := decodeState(bytes.NewReader(saved), &state); err != nil {
		var old Old
		if decodeState(bytes.NewReader(saved), &old) != nil {
			return nil, err
		}
		return nil, fmt.Errorf("%w: the gob layout before version %d, which does not say whether a watermark on the sequence bounded it; a full refresh rebuilds it",
			ErrStateFormat, cdcGobVersion)
	}
	if state.Version != cdcGobVersion {
		return nil, fmt.Errorf("%w: gob state version %d, want %d; a full refresh rebuilds it", ErrStateFormat, state.Version, cdcGobVersion)
	}
	if state.Bounded && !bounded {
		return nil, fmt.Errorf("%w: a watermark on the sequence bounded this state, and the table declares none now; an event below that watermark would meet a state that let go of what it needs, so a full refresh rebuilds it",
			ErrStateFormat)
	}
	return state.Keys, nil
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

// expect says that count keys are about to be added, with total keys in the
// state once they are. When they would make it stop recording, it stops at
// once and returns false: a first load would otherwise record half of its
// keys only to drop them. Otherwise the caller may append them to keys.
func (dirty *dirtyKeys[K]) expect(count, total int) bool {
	if after := len(dirty.keys) + count; count > 0 && after > minDirty && after > total/2 {
		dirty.keys, dirty.all = nil, true
	}
	return !dirty.all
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
	hash     func(K) uint64
	// state holds the events of each key, sorted by Seq with no Seq
	// twice; nil marks a key a watermark took out (cdcbound.go), whose
	// place waits for the keyTable to be built again.
	state  keyTable[K, []scd2Event[T]]
	store  keyStore[K]   // the keys the state took from a batch
	dirty  dirtyKeys[K]  // keys changed since the last snapshot
	counts stateCount    // what the last step did to the keys
	bound  stageBound    // the watermark on the sequence, if the table has one
	due    sweepQueue[K] // with a watermark: the keys a sweep visits
}

func (s *scd2[T, K, O]) step(in zset.Batch[T]) (zset.Batch[O], error) {
	s.counts.begin()
	keys, events := groupEvents(in, s.key)
	var out zset.Batch[O]
	for _, k := range keys {
		hash := s.hash(k)
		place := s.state.find(hash, k)
		var old []scd2Event[T]
		if place >= 0 {
			old = s.state.at(place).value
		}
		fresh := newEvents(old, events[k], s.seq, s.isDelete)
		if len(fresh) == 0 {
			continue
		}
		merged := mergeEvents(old, fresh)
		out = s.versionDelta(out, old, merged, fresh)
		if place < 0 {
			place = s.state.add(hash, s.store.add(k), nil)
		} else if old == nil {
			s.bound.gone-- // taken out by the watermark, and back
		}
		entry := s.state.at(place)
		entry.value = merged
		if s.bound.floor != nil {
			queueChange(&s.due, entry.key, old, merged, true)
		}
		s.counts.changed()
		s.dirty.add(entry.key, s.state.size())
	}
	s.sweep()
	return zset.Consolidate(out), nil
}

// newEvents returns the events of evs whose sequence is not in old, sorted
// by sequence, without duplicate sequences: of the events with equal
// sequences, the first to arrive counts.
func newEvents[T any](old []scd2Event[T], evs []T, seq func(T) int64, isDelete func(T) bool) []scd2Event[T] {
	fresh := make([]scd2Event[T], 0, len(evs))
	for _, e := range evs {
		fresh = append(fresh, scd2Event[T]{Seq: seq(e), Row: e, Delete: isDelete != nil && isDelete(e)})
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

// versionAt builds the version of the event at index i of evs, whose last
// event must be the last event of its key.
func (s *scd2[T, K, O]) versionAt(evs []scd2Event[T], index int) O {
	if index+1 < len(evs) {
		return s.version(evs[index].Row, evs[index].Seq, evs[index+1].Seq, false)
	}
	return s.version(evs[index].Row, evs[index].Seq, 0, true)
}

// versionDelta appends to out the version changes that merging fresh into
// old makes: first the versions that are no longer right, then the ones
// that replace them and the versions of the new events.
//
// A version is its event's row, its sequence, the sequence of the event
// after it, and whether it is the last. So a version changes only when its
// event is new, or when a new event lands right after it. Every other
// version of the key keeps exactly the row it had.
//
// Rebuilding the whole history instead, and letting the consolidation
// cancel what did not change, cost 12 allocations for every version the
// key already had: one late event against a history of 800 cost 9,655
// allocations, where it now costs what the events around it cost.
// TestLateCDCEventCostDoesNotGrowWithHistory holds that.
//
// The changes come out in the order consolidating the old two passes left
// them, so the delta is the one the engine saw before, change for change.
func (s *scd2[T, K, O]) versionDelta(out zset.Batch[O], old, merged, fresh []scd2Event[T]) zset.Batch[O] {
	// The versions of old that a new event lands behind, retracted.
	freshAt := 0
	for i := range old {
		for freshAt < len(fresh) && fresh[freshAt].Seq < old[i].Seq {
			freshAt++
		}
		if freshAt == len(fresh) {
			break
		}
		if i+1 < len(old) && fresh[freshAt].Seq >= old[i+1].Seq {
			continue
		}
		if old[i].Delete {
			continue
		}
		out = append(out, zset.Change[O]{Row: s.versionAt(old, i), Weight: -1})
	}
	// The versions of merged that are new: the new events themselves, and
	// the events a new event landed behind, with their new successor.
	oldAt := 0
	for i := range merged {
		fromOld := oldAt < len(old) && merged[i].Seq == old[oldAt].Seq
		nextIsNew := false
		if i+1 < len(merged) {
			lookAhead := oldAt
			if fromOld {
				lookAhead++
			}
			nextIsNew = lookAhead >= len(old) || merged[i+1].Seq != old[lookAhead].Seq
		}
		if fromOld {
			oldAt++
			if !nextIsNew {
				continue
			}
		}
		if merged[i].Delete {
			continue
		}
		out = append(out, zset.Change[O]{Row: s.versionAt(merged, i), Weight: 1})
	}
	return out
}

func (s *scd2[T, K, O]) stateful() bool { return true }
func (s *scd2[T, K, O]) stateSize() int { return s.state.size() - s.bound.gone }

// stateChanges returns the keys whose history the last step added events
// to, new keys included. A delete only closes the current version, so
// removed is always 0: only a watermark takes a key out (stateExpired).
func (scd *scd2[T, K, O]) stateChanges() (updated, removed int64) { return scd.counts.changes() }

// all returns the state in the gob format.
func (scd *scd2[T, K, O]) all() savedCDC[K, []scd2Event[T]] {
	histories := make(map[K][]scd2Event[T], scd.stateSize())
	for entry := range scd.state.entries() {
		if entry.value != nil {
			histories[entry.key] = entry.value
		}
	}
	return savedCDC[K, []scd2Event[T]]{Version: cdcGobVersion, Bounded: scd.bound.floor != nil, Keys: histories}
}

// scd2StateVersion is the first state version whose layout this stage
// reads: a delta says whether it holds the whole state, and lists the
// keys a watermark took out. A state of an earlier version has neither,
// and is refused, never read as if it were whole or took nothing out.
const scd2StateVersion = 6

func (s *scd2[T, K, O]) snapshot(w io.Writer) error {
	kc, ok1 := codecOf[K]()
	tc, ok2 := codecOf[T]()
	if !ok1 || !ok2 {
		return encodeState(w, s.all())
	}
	sw := newStateWriter(w)
	sw.bool(true) // the whole state
	sw.count(s.stateSize())
	for entry := range s.state.entries() {
		if entry.value != nil {
			putSCD2(sw, &entry.key, entry.value, kc, tc)
		}
	}
	sw.count(0) // no keys taken out
	return sw.close()
}

// putSCD2 writes one key of an SCD type 2 state: its events in order. It
// takes the key by pointer: see scd1.putEntry.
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
	if isBinaryState(b) {
		s.reset(0)
		err = s.read(b)
	} else {
		var histories map[K][]scd2Event[T]
		if histories, err = decodeCDC[K, []scd2Event[T], map[K][]scd2Event[T]](b, s.bound.floor != nil); err == nil {
			s.reset(len(histories))
			for key, events := range histories {
				if len(events) > 0 {
					s.put(key, events)
				}
			}
		}
	}
	if err != nil {
		return err
	}
	s.dirty.clear()
	return nil
}

// reset empties the state, with room for about count keys.
func (scd *scd2[T, K, O]) reset(count int) {
	scd.state, scd.store = keyTable[K, []scd2Event[T]]{}, keyStore[K]{}
	scd.bound.restart()
	scd.due.clear()
	if count > 0 {
		scd.state.reserve(count)
	}
}

// read reads a binary state or delta into the state.
func (s *scd2[T, K, O]) read(b []byte) error {
	kc, ok1 := codecOf[K]()
	tc, ok2 := codecOf[T]()
	if !ok1 || !ok2 {
		return fmt.Errorf("%w: binary state for AUTO CDC of %T", ErrStateFormat, *new(T))
	}
	sr, err := newStateReader(b)
	if err != nil {
		return err
	}
	if sr.version < scd2StateVersion {
		return fmt.Errorf("%w: version %d of the SCD type 2 state does not say which keys a delta took out (version %d); a full refresh rebuilds it",
			ErrStateFormat, sr.version, scd2StateVersion)
	}
	if whole := sr.bool(); whole {
		s.reset(0)
	}
	n := sr.count()
	if s.state.size() == 0 {
		s.reset(n)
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
			s.put(k, evs)
		}
	}
	for range sr.count() {
		key := kc.get(sr)
		if sr.err != nil {
			break
		}
		s.drop(key)
	}
	return sr.done()
}

// put sets the events of a key.
func (scd *scd2[T, K, O]) put(key K, events []scd2Event[T]) {
	if scd.bound.floor != nil {
		queueChange(&scd.due, key, nil, events, true)
	}
	hash := scd.hash(key)
	if place := scd.state.find(hash, key); place >= 0 {
		if scd.state.at(place).value == nil {
			scd.bound.gone--
		}
		scd.state.at(place).value = events
		return
	}
	scd.state.add(hash, key, events)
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
// their events, and the keys taken out: restoreDelta sets the first and
// takes out the others.
func (s *scd2[T, K, O]) snapshotDelta(w io.Writer) error {
	if s.dirty.all {
		return s.snapshot(w)
	}
	kc, _ := codecOf[K]()
	tc, _ := codecOf[T]()
	var kept []int
	var dropped []K
	for _, key := range s.dirty.unique() {
		place := s.state.find(s.hash(key), key)
		if place < 0 || s.state.at(place).value == nil {
			dropped = append(dropped, key)
			continue
		}
		kept = append(kept, place)
	}
	sw := newStateWriter(w)
	sw.bool(false) // only the keys that changed
	sw.count(len(kept))
	for _, place := range kept {
		entry := s.state.at(place)
		putSCD2(sw, &entry.key, entry.value, kc, tc)
	}
	sw.count(len(dropped))
	for index := range dropped {
		kc.put(sw, &dropped[index])
	}
	return sw.close()
}

func (s *scd2[T, K, O]) restoreDelta(r io.Reader) error {
	b, err := readState(r)
	if err != nil {
		return err
	}
	return s.read(b)
}

func (s *scd2[T, K, O]) clearDelta() { s.dirty.clear() }
