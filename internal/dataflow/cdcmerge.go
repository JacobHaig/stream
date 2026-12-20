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
// as the SCD type 2 stage does, and not only its row.

// SCD1MergeStage returns the stage of an SCD type 1 table with merge rules:
// one row per key, the fold of its events since its last delete. current
// builds an output row from a folded row. merge must be a pure function.
//
// The stage keeps the events of each key from its last delete on. That
// delete is the key's tombstone: an event older than it changes nothing.
func SCD1MergeStage[T, K, O comparable](key func(T) K, seq func(T) int64, isDelete func(T) bool, merge func(target, source T) T, current func(T) O) Stage[T, O] {
	version := func(folded T, _, _ int64, _ bool) O { return current(folded) }
	return &cdcMerge[T, K, O]{key: key, seq: seq, isDelete: isDelete, merge: merge, version: version, hash: hasher[K]()}
}

// SCD2MergeStage returns the stage of an SCD type 2 table with merge
// rules: one version per event that is not a delete, holding the fold of
// the key's events up to it. version is as for SCD2Stage, but its row is
// the folded row, not the event. merge must be a pure function.
func SCD2MergeStage[T, K, O comparable](key func(T) K, seq func(T) int64, isDelete func(T) bool, merge func(target, source T) T, version func(row T, validFrom, validTo int64, current bool) O) Stage[T, O] {
	return &cdcMerge[T, K, O]{key: key, seq: seq, isDelete: isDelete, merge: merge, version: version, history: true, hash: hasher[K]()}
}

// mergeKey is the state of one key: its events, sorted by sequence with
// no sequence twice, and the folded row after the last of them when that
// one is not a delete. The folded row is not saved: a restore folds the
// events again.
type mergeKey[T any] struct {
	events []scd2Event[T]
	last   T
	live   bool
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
	store    keyStore[K]  // the keys the state took from a batch
	dirty    dirtyKeys[K] // keys changed since the last snapshot
	counts   stateCount   // what the last step did to the keys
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
// it, or the first event.
func (stage *cdcMerge[T, K, O]) baseAt(events []scd2Event[T], index int) (T, bool) {
	start := index
	for start > 0 && !events[start-1].Delete {
		start--
	}
	var none T
	if start == index {
		return none, false
	}
	return stage.fold(events[:index], start, math.MaxInt64, none, false, nil)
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
		if place >= 0 {
			old = stage.state.at(place).value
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
		entry := stage.state.at(place)
		entry.value = next
		stage.counts.changed()
		stage.dirty.add(entry.key, stage.state.size())
	}
	return zset.Consolidate(out), nil
}

// stepCurrent works out the new row of a key of an SCD type 1 table, whose
// events are now merged (from its last delete on), and appends the change
// of its row to out.
func (stage *cdcMerge[T, K, O]) stepCurrent(out zset.Batch[O], old mergeKey[T], merged, fresh []scd2Event[T]) (mergeKey[T], zset.Batch[O]) {
	next := mergeKey[T]{events: merged}
	var none T
	if count := len(old.events); count > 0 && fresh[0].Seq > old.events[count-1].Seq && len(merged) == count+len(fresh) {
		// The new events all come after the old ones: fold them onto the
		// row the key has.
		next.last, next.live = stage.fold(merged, count, math.MaxInt64, old.last, old.live, nil)
	} else {
		next.last, next.live = stage.fold(merged, 0, math.MaxInt64, none, false, nil)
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
	next := mergeKey[T]{events: merged, last: old.last, live: old.live}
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
		base, hasBase = stage.baseAt(old.events, before)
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
func (stage *cdcMerge[T, K, O]) stateSize() int { return stage.state.size() }

// stateChanges returns the keys whose events the last step changed, new
// keys included. A key is never taken out of the state: a delete is kept
// as the key's tombstone, so removed is always 0.
func (stage *cdcMerge[T, K, O]) stateChanges() (updated, removed int64) {
	return stage.counts.changes()
}

func (stage *cdcMerge[T, K, O]) stateMemory() int64 {
	return stage.state.memory() + sliceBytes(stage.dirty.keys)
}

func (stage *cdcMerge[T, K, O]) rowKeys() []func(row.Row) row.Row { return rowKeyFuncs(stage.key) }

// all returns the events of every key as one map (for the gob format).
func (stage *cdcMerge[T, K, O]) all() map[K][]scd2Event[T] {
	histories := make(map[K][]scd2Event[T], stage.state.size())
	for entry := range stage.state.entries() {
		histories[entry.key] = entry.value.events
	}
	return histories
}

// snapshot writes the events of every key in the layout of the SCD type 2
// state. The folded rows are not written.
func (stage *cdcMerge[T, K, O]) snapshot(writer io.Writer) error {
	keyCodec, ok1 := codecOf[K]()
	rowCodec, ok2 := codecOf[T]()
	if !ok1 || !ok2 {
		return encodeState(writer, stage.all())
	}
	state := newStateWriter(writer)
	state.count(stage.state.size())
	for entry := range stage.state.entries() {
		putSCD2(state, &entry.key, entry.value.events, keyCodec, rowCodec)
	}
	return state.close()
}

// put sets the events of a key and folds them for its row.
func (stage *cdcMerge[T, K, O]) put(key K, events []scd2Event[T]) {
	var none T
	entry := mergeKey[T]{events: events}
	entry.last, entry.live = stage.fold(events, 0, math.MaxInt64, none, false, nil)
	stage.state.put(stage.hash(key), key, entry)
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
		var histories map[K][]scd2Event[T]
		if err = decodeState(bytes.NewReader(saved), &histories); err == nil {
			stage.reset(len(histories))
			for key, events := range histories {
				stage.put(key, events)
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
	count := reader.count()
	if stage.state.size() == 0 {
		stage.reset(count)
	}
	for range count {
		key := keyCodec.get(reader)
		events := make([]scd2Event[T], reader.count())
		for index := range events {
			events[index].Seq = reader.varint()
			events[index].Delete = reader.bool()
			events[index].Row = rowCodec.get(reader)
		}
		if reader.err != nil {
			break
		}
		if len(events) > 0 {
			stage.put(key, events)
		}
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
// their events, in the form of a full snapshot: restoreDelta sets them.
func (stage *cdcMerge[T, K, O]) snapshotDelta(writer io.Writer) error {
	if stage.dirty.all {
		return stage.snapshot(writer)
	}
	keyCodec, _ := codecOf[K]()
	rowCodec, _ := codecOf[T]()
	keys := stage.dirty.unique()
	state := newStateWriter(writer)
	state.count(len(keys))
	for index := range keys {
		place := stage.state.find(stage.hash(keys[index]), keys[index])
		putSCD2(state, &keys[index], stage.state.at(place).value.events, keyCodec, rowCodec)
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
