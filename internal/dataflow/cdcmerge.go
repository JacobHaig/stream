package dataflow

import (
	"bytes"
	"fmt"
	"io"
	"math"
	"slices"

	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/zset"
)

// An AUTO CDC table with merge rules (ON UPDATE SET, ADR-0037) does not
// take the latest event of a key as its row. It folds the key's events in
// sequence order: the first event after a delete (or the first of all) is
// the row as it is, each later event that is not a delete gives the row
// merge(row so far, event), and a delete ends the row.
//
// The row is a function of the set of events, not of the order in which
// they arrive: a late event is put at its place by sequence, and the rows
// after it are folded again. So the stage keeps the events of each key,
// as the SCD type 2 stage does, and not only its row. With a watermark on
// the sequence, the stage keeps only the events above it, and for history
// the last event below it (cdcbound.go).

// SCD1MergeStage returns the stage of an SCD type 1 table with merge rules:
// one row per key, the fold of its events since its last delete. current
// builds an output row from a folded row. merge must be a pure function.
//
// The stage keeps the events of each key from its last delete on. That
// delete is the key's tombstone: an event older than it changes nothing.
// BoundedSCD1MergeStage keeps only the events above a watermark.
func SCD1MergeStage[T, K, O comparable](key func(T) K, seq func(T) int64, isDelete func(T) bool, merge func(target, source T) T, current func(T) O) Stage[T, O] {
	return newSCD1Merge(key, seq, isDelete, merge, current)
}

func newSCD1Merge[T, K, O comparable](key func(T) K, seq func(T) int64, isDelete func(T) bool, merge func(target, source T) T, current func(T) O) *cdcMerge[T, K, O] {
	version := func(folded T, _, _ int64, _ bool) O { return current(folded) }
	return &cdcMerge[T, K, O]{key: key, seq: seq, isDelete: isDelete, merge: merge, version: version, hash: hasher[K]()}
}

// SCD2MergeStage returns the stage of an SCD type 2 table with merge
// rules: one version per event that is not a delete, holding the fold of
// the key's events up to it. version is as for SCD2Stage, but its row is
// the folded row, not the event. merge must be a pure function.
func SCD2MergeStage[T, K, O comparable](key func(T) K, seq func(T) int64, isDelete func(T) bool, merge func(target, source T) T, version func(row T, validFrom, validTo int64, current bool) O) Stage[T, O] {
	return newSCD2Merge(key, seq, isDelete, merge, version)
}

func newSCD2Merge[T, K, O comparable](key func(T) K, seq func(T) int64, isDelete func(T) bool, merge func(target, source T) T, version func(row T, validFrom, validTo int64, current bool) O) *cdcMerge[T, K, O] {
	return &cdcMerge[T, K, O]{key: key, seq: seq, isDelete: isDelete, merge: merge, version: version, history: true, hash: hasher[K]()}
}

// mergeKey is the state of one key: its events, sorted by sequence with
// no sequence twice, and the folded row after the last of them when that
// one is not a delete. The folded row is not saved: a restore folds the
// events again.
//
// A table with a watermark on its sequence lets go of the events below it
// (see cdcbound.go). base is the folded row of the events it let go, and
// hasBase says whether there is one: false when there were none, or the
// last of them was a delete. The kept events fold onto it. gone marks a key taken out of the state: the keyTable keeps its
// place until it is built again.
type mergeKey[T any] struct {
	events  []scd2Event[T]
	last    T
	live    bool
	base    T
	hasBase bool
	gone    bool
}

type cdcMerge[T, K, O comparable] struct {
	key      func(T) K
	seq      func(T) int64
	isDelete func(T) bool
	merge    func(target, source T) T
	version  func(T, int64, int64, bool) O
	history  bool // SCD type 2: every version, and every event kept
	hash     func(K) uint64
	state    keyTable[K, mergeKey[T]]
	store    keyStore[K]   // the keys the state took from a batch
	dirty    dirtyKeys[K]  // keys changed since the last snapshot
	counts   stateCount    // what the last step did to the keys
	bound    stageBound    // the watermark on the sequence, if the table has one
	due      sweepQueue[K] // with a watermark: the keys a sweep visits
}

// fold walks events from index from on, starting from the folded row
// before it (base, when hasBase), and calls each with the folded row of
// every event that is not a delete. It stops before the first event whose
// sequence is at least until. It returns the folded row after the last
// event it walked, and whether there is one (false after a delete).
func (stage *cdcMerge[T, K, O]) fold(events []scd2Event[T], from int, until int64, base T, hasBase bool, each func(index int, folded T)) (T, bool) {
	for index := from; index < len(events) && events[index].Seq < until; index++ {
		event := &events[index]
		if event.Delete {
			var none T
			base, hasBase = none, false
			continue
		}
		if hasBase {
			base = stage.merge(base, event.Row)
		} else {
			base, hasBase = event.Row, true
		}
		if each != nil {
			each(index, base)
		}
	}
	return base, hasBase
}

// baseAt returns the folded row after events[index-1], and whether there
// is one. It folds from the start of that event's row: the delete before
// it, or the first event, onto base, the folded row before the first
// event (see cdcbound.go).
func (stage *cdcMerge[T, K, O]) baseAt(events []scd2Event[T], index int, base T, hasBase bool) (T, bool) {
	start := index
	for start > 0 && !events[start-1].Delete {
		start--
	}
	if start > 0 {
		var none T
		base, hasBase = none, false
	}
	return stage.fold(events[:index], start, math.MaxInt64, base, hasBase, nil)
}

// versionOf builds the version of events[index] from its folded row.
func (stage *cdcMerge[T, K, O]) versionOf(events []scd2Event[T], index int, folded T) O {
	if index+1 < len(events) {
		return stage.version(folded, events[index].Seq, events[index+1].Seq, false)
	}
	return stage.version(folded, events[index].Seq, 0, true)
}

// fromLastDelete returns the events from the last delete on (all of them
// when there is none): what an SCD type 1 table keeps. The events before
// the delete are copied out, so that their memory is let go.
func fromLastDelete[T any](events []scd2Event[T]) []scd2Event[T] {
	for index := len(events) - 1; index > 0; index-- {
		if events[index].Delete {
			return slices.Clone(events[index:])
		}
	}
	return events
}

func (stage *cdcMerge[T, K, O]) step(in zset.Batch[T]) (zset.Batch[O], error) {
	stage.counts.begin()
	keys, events := groupEvents(in, stage.key)
	var out zset.Batch[O]
	for _, key := range keys {
		hash := stage.hash(key)
		place := stage.state.find(hash, key)
		var old mergeKey[T]
		revived := false
		if place >= 0 {
			old = stage.state.at(place).value
			if revived = old.gone; revived {
				old = mergeKey[T]{}
			}
		}
		fresh := newEvents(old.events, events[key], stage.seq, stage.isDelete)
		if len(fresh) == 0 {
			continue
		}
		var merged []scd2Event[T]
		if count := len(old.events); count > 0 && fresh[0].Seq > old.events[count-1].Seq {
			// In order: append in place, so that a key's events grow at
			// an amortized cost. The old events stay as they are below
			// their length, which is all the step reads of them.
			merged = append(old.events, fresh...)
		} else {
			merged = mergeEvents(old.events, fresh)
		}
		var next mergeKey[T]
		if stage.history {
			next, out = stage.stepHistory(out, old, merged, fresh)
		} else {
			merged = fromLastDelete(merged)
			if fresh[len(fresh)-1].Seq < merged[0].Seq {
				continue // every new event is older than the tombstone
			}
			next, out = stage.stepCurrent(out, old, merged, fresh)
		}
		if place < 0 {
			place = stage.state.add(hash, stage.store.add(key), mergeKey[T]{})
		}
		if revived {
			stage.bound.gone--
		}
		entry := stage.state.at(place)
		entry.value = next
		if stage.bound.floor != nil {
			queueChange(&stage.due, entry.key, old.events, next.events, stage.history)
		}
		stage.counts.changed()
		stage.dirty.add(entry.key, stage.state.size())
	}
	stage.sweep()
	return zset.Consolidate(out), nil
}

// stepCurrent works out the new row of a key of an SCD type 1 table, whose
// events are now merged (from its last delete on), and appends the change
// of its row to out.
func (stage *cdcMerge[T, K, O]) stepCurrent(out zset.Batch[O], old mergeKey[T], merged, fresh []scd2Event[T]) (mergeKey[T], zset.Batch[O]) {
	next := mergeKey[T]{events: merged, base: old.base, hasBase: old.hasBase}
	if merged[0].Delete {
		// The row starts again at the delete: the events let go before
		// it count no more.
		var none T
		next.base, next.hasBase = none, false
	}
	if count := len(old.events); count > 0 && fresh[0].Seq > old.events[count-1].Seq && len(merged) == count+len(fresh) {
		// The new events all come after the old ones: fold them onto the
		// row the key has.
		next.last, next.live = stage.fold(merged, count, math.MaxInt64, old.last, old.live, nil)
	} else {
		next.last, next.live = stage.fold(merged, 0, math.MaxInt64, next.base, next.hasBase, nil)
	}
	if old.live && next.live && old.last == next.last {
		return next, out
	}
	if old.live {
		out = append(out, zset.Change[O]{Row: stage.version(old.last, 0, 0, true), Weight: -1})
	}
	if next.live {
		out = append(out, zset.Change[O]{Row: stage.version(next.last, 0, 0, true), Weight: 1})
	}
	return next, out
}

// stepHistory works out the new versions of a key of an SCD type 2 table
// and appends the version changes to out: the old versions of the part of
// the history that the new events change, retracted, and the new ones.
//
// That part starts at the event before the first new one, whose version
// ends where the new event starts, and ends before the first delete that
// comes after every new event: a delete starts a new row, so the versions
// after it are folded from the same events as before. Within it, the
// versions after a new event can all change, since each one is folded
// from the one before. Versions that do not change cancel out in the
// consolidation.
func (stage *cdcMerge[T, K, O]) stepHistory(out zset.Batch[O], old mergeKey[T], merged, fresh []scd2Event[T]) (mergeKey[T], zset.Batch[O]) {
	next := mergeKey[T]{events: merged, last: old.last, live: old.live, base: old.base, hasBase: old.hasBase}
	before := 0 // the old events before the first new one
	for before < len(old.events) && old.events[before].Seq < fresh[0].Seq {
		before++
	}
	until := int64(math.MaxInt64)
	lastFresh := fresh[len(fresh)-1].Seq
	for index := before; index < len(old.events); index++ {
		if event := old.events[index]; event.Delete && event.Seq > lastFresh {
			until = event.Seq
			break
		}
	}
	// The folded row after the event before the first new one: the row
	// the key has when the new events all come last, else folded again.
	base, hasBase := old.last, old.live
	if before < len(old.events) {
		base, hasBase = stage.baseAt(old.events, before, old.base, old.hasBase)
	}
	if before > 0 && !old.events[before-1].Delete {
		out = append(out,
			zset.Change[O]{Row: stage.versionOf(old.events, before-1, base), Weight: -1},
			zset.Change[O]{Row: stage.versionOf(merged, before-1, base), Weight: 1})
	}
	stage.fold(old.events, before, until, base, hasBase, func(index int, folded T) {
		out = append(out, zset.Change[O]{Row: stage.versionOf(old.events, index, folded), Weight: -1})
	})
	last, live := stage.fold(merged, before, until, base, hasBase, func(index int, folded T) {
		out = append(out, zset.Change[O]{Row: stage.versionOf(merged, index, folded), Weight: 1})
	})
	if until == math.MaxInt64 {
		next.last, next.live = last, live
	}
	return next, out
}

func (stage *cdcMerge[T, K, O]) stateful() bool { return true }
func (stage *cdcMerge[T, K, O]) stateSize() int { return stage.state.size() - stage.bound.gone }

// stateChanges returns the keys whose events the last step changed, new
// keys included. A delete is kept as the key's tombstone, so removed is
// always 0: only a watermark takes a key out (stateExpired).
func (stage *cdcMerge[T, K, O]) stateChanges() (updated, removed int64) {
	return stage.counts.changes()
}

func (stage *cdcMerge[T, K, O]) stateMemory() int64 {
	return stage.state.memory() + sliceBytes(stage.dirty.keys) + sliceBytes(stage.due.items)
}

func (stage *cdcMerge[T, K, O]) rowKeys() []func(row.Row) row.Row { return rowKeyFuncs(stage.key) }

// mergeStateVersion is the first state version whose layout this stage
// reads: per key, the folded row of the events a watermark let go, then
// the events kept; and a delta that lists the keys it took out. A state of
// an earlier version holds only events, and is refused, never read as if
// it had no folded row.
const mergeStateVersion = 5

// savedMerges is the state in the gob format, for types with no binary
// codec. It carries the version of its layout, as the binary format does.
type savedMerges[K comparable, T any] struct {
	Version int
	Keys    map[K]savedMerge[T]
}

// savedMerge is the saved state of one key in the gob format.
type savedMerge[T any] struct {
	Events  []scd2Event[T]
	Base    T
	HasBase bool
}

// all returns the state of every key (for the gob format).
func (stage *cdcMerge[T, K, O]) all() savedMerges[K, T] {
	keys := make(map[K]savedMerge[T], stage.stateSize())
	for entry := range stage.state.entries() {
		if value := &entry.value; !value.gone {
			keys[entry.key] = savedMerge[T]{Events: value.events, Base: value.base, HasBase: value.hasBase}
		}
	}
	return savedMerges[K, T]{Version: mergeStateVersion, Keys: keys}
}

// decodeMerges reads a state in the gob format. A state written before
// version 5 is the events of each key as a bare map: it is told apart
// from damage by reading it as one, and refused with ErrStateFormat,
// never read into this layout.
func decodeMerges[K comparable, T any](saved []byte) (map[K]savedMerge[T], error) {
	var state savedMerges[K, T]
	err := decodeState(bytes.NewReader(saved), &state)
	if err != nil {
		var events map[K][]scd2Event[T]
		if decodeState(bytes.NewReader(saved), &events) != nil {
			return nil, err
		}
		return nil, fmt.Errorf("%w: the events of each key in the gob layout before version %d, without the row a watermark folds them to; a full refresh rebuilds it",
			ErrStateFormat, mergeStateVersion)
	}
	if state.Version != mergeStateVersion {
		return nil, fmt.Errorf("%w: gob state version %d, want %d; a full refresh rebuilds it", ErrStateFormat, state.Version, mergeStateVersion)
	}
	return state.Keys, nil
}

// snapshot writes the whole state: per key, its folded row if it has
// one, and its events. The rows the events fold to are not written.
func (stage *cdcMerge[T, K, O]) snapshot(writer io.Writer) error {
	keyCodec, ok1 := codecOf[K]()
	rowCodec, ok2 := codecOf[T]()
	if !ok1 || !ok2 {
		return encodeState(writer, stage.all())
	}
	state := newStateWriter(writer)
	state.bool(true) // the whole state
	state.count(stage.stateSize())
	for entry := range stage.state.entries() {
		if !entry.value.gone {
			putMerge(state, &entry.key, &entry.value, keyCodec, rowCodec)
		}
	}
	state.count(0) // no keys taken out
	return state.close()
}

func putMerge[T, K any](writer *stateWriter, key *K, value *mergeKey[T], keyCodec codec[K], rowCodec codec[T]) {
	keyCodec.put(writer, key)
	writer.bool(value.hasBase)
	if value.hasBase {
		rowCodec.put(writer, &value.base)
	}
	writer.count(len(value.events))
	for index := range value.events {
		event := &value.events[index]
		writer.varint(event.Seq)
		writer.bool(event.Delete)
		rowCodec.put(writer, &event.Row)
	}
}

// put sets the state of a key and folds its events for its row.
func (stage *cdcMerge[T, K, O]) put(key K, value mergeKey[T]) {
	value.last, value.live = stage.fold(value.events, 0, math.MaxInt64, value.base, value.hasBase, nil)
	if stage.bound.floor != nil {
		queueChange(&stage.due, key, nil, value.events, stage.history)
	}
	hash := stage.hash(key)
	if place := stage.state.find(hash, key); place >= 0 {
		if stage.state.at(place).value.gone {
			stage.bound.gone--
		}
		stage.state.at(place).value = value
		return
	}
	stage.state.add(hash, key, value)
}

func (stage *cdcMerge[T, K, O]) restore(reader io.Reader) error {
	saved, err := readState(reader)
	if err != nil {
		return err
	}
	if isBinaryState(saved) {
		stage.reset(0)
		err = stage.read(saved)
	} else {
		var keys map[K]savedMerge[T]
		if keys, err = decodeMerges[K, T](saved); err == nil {
			stage.reset(len(keys))
			for key, value := range keys {
				stage.put(key, mergeKey[T]{events: value.Events, base: value.Base, hasBase: value.HasBase})
			}
		}
	}
	if err != nil {
		return err
	}
	stage.dirty.clear()
	return nil
}

// reset empties the state, with room for about count keys.
func (stage *cdcMerge[T, K, O]) reset(count int) {
	stage.state, stage.store = keyTable[K, mergeKey[T]]{}, keyStore[K]{}
	stage.bound.restart()
	stage.due.clear()
	if count > 0 {
		stage.state.reserve(count)
	}
}

// read reads a binary state or delta into the state.
func (stage *cdcMerge[T, K, O]) read(saved []byte) error {
	keyCodec, ok1 := codecOf[K]()
	rowCodec, ok2 := codecOf[T]()
	if !ok1 || !ok2 {
		return fmt.Errorf("%w: binary state for AUTO CDC of %T", ErrStateFormat, *new(T))
	}
	reader, err := newStateReader(saved)
	if err != nil {
		return err
	}
	if reader.version < mergeStateVersion {
		return fmt.Errorf("%w: version %d holds the events of each key without the row a watermark folds them to (version %d); a full refresh rebuilds it",
			ErrStateFormat, reader.version, mergeStateVersion)
	}
	if whole := reader.bool(); whole {
		stage.reset(0)
	}
	count := reader.count()
	if stage.state.size() == 0 {
		stage.reset(count)
	}
	for range count {
		key := keyCodec.get(reader)
		var value mergeKey[T]
		if value.hasBase = reader.bool(); value.hasBase {
			value.base = rowCodec.get(reader)
		}
		value.events = make([]scd2Event[T], reader.count())
		for index := range value.events {
			value.events[index].Seq = reader.varint()
			value.events[index].Delete = reader.bool()
			value.events[index].Row = rowCodec.get(reader)
		}
		if reader.err != nil {
			break
		}
		stage.put(key, value)
	}
	for range reader.count() {
		key := keyCodec.get(reader)
		if reader.err != nil {
			break
		}
		stage.drop(key)
	}
	return reader.done()
}

// deltas implements deltaStage: the stage saves deltas when its types
// have a binary codec.
func (stage *cdcMerge[T, K, O]) deltas() deltaNode {
	if !hasCodecs[K, T]() {
		return nil
	}
	return stage
}

// snapshotDelta writes the keys changed since the last snapshot, with all
// their state, and the keys taken out: restoreDelta sets the first and
// takes out the others.
func (stage *cdcMerge[T, K, O]) snapshotDelta(writer io.Writer) error {
	if stage.dirty.all {
		return stage.snapshot(writer)
	}
	keyCodec, _ := codecOf[K]()
	rowCodec, _ := codecOf[T]()
	var kept []int
	var dropped []K
	for _, key := range stage.dirty.unique() {
		place := stage.state.find(stage.hash(key), key)
		if place < 0 || stage.state.at(place).value.gone {
			dropped = append(dropped, key)
			continue
		}
		kept = append(kept, place)
	}
	state := newStateWriter(writer)
	state.bool(false) // only the keys that changed
	state.count(len(kept))
	for _, place := range kept {
		entry := stage.state.at(place)
		putMerge(state, &entry.key, &entry.value, keyCodec, rowCodec)
	}
	state.count(len(dropped))
	for index := range dropped {
		keyCodec.put(state, &dropped[index])
	}
	return state.close()
}

func (stage *cdcMerge[T, K, O]) restoreDelta(reader io.Reader) error {
	saved, err := readState(reader)
	if err != nil {
		return err
	}
	return stage.read(saved)
}

func (stage *cdcMerge[T, K, O]) clearDelta() { stage.dirty.clear() }
