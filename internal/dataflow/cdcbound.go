package dataflow

import (
	"math"
	"slices"
)

// An AUTO CDC table with a watermark on its sequence (ADR-0051, ADR-0056).
//
// A watermark on the sequence column says that no event below it arrives
// any more: the watermark node drops it, or holds it back for the
// quarantine table, as for any table with a watermark. So the events of a
// key below the watermark are final, and nothing can come between them.
// Each stage lets go of the state that only such events could need, after
// each step in which the watermark moved:
//
//   - SCD type 1 with merge rules keeps the events of each key, because a
//     late event goes in at its place by sequence and the events after it
//     are folded again (see cdcmerge.go). The stage folds the events below
//     the watermark, in order, into one row per key (the base) and lets
//     them go; the events at or above it are kept, and fold onto that row.
//     The fold is the same left fold in sequence order, cut in two, so any
//     rule kind may be bounded this way: order-free rules with a delete
//     rule, IGNORE NULL UPDATES, or rules that depend on the order.
//   - SCD type 2, with merge rules or without, keeps the events of each
//     key, because a late event ends the version before it sooner and
//     starts its own. The versions that end below the watermark are final.
//     The stage keeps the last event below the watermark when it is not a
//     delete, since a new event can still end its version sooner, and the
//     events at or above it. With merge rules the events let go are folded
//     into the base, the row the kept events fold onto.
//   - Plain SCD type 1 keeps the latest event of each key, and a tombstone
//     for a deleted key. The stage drops a tombstone below the watermark,
//     or, with a time to live as well, once that time has passed it, if
//     that comes first (ADR-0061).
//
// In each case a key left with nothing is taken out: a tombstone is there
// only to turn away older events, which can no longer come. Its place in
// the keyTable is marked gone, and the keyTable is built again once a
// quarter of its places are gone.
//
// The floor is read at the end of each step. The watermark moves only at
// the end of an epoch (or of the last round of one), before the table's
// step of that epoch, and every event the table takes in from then on is
// at or above it. So a step that lets go below the floor never lets go of
// an event that a later event could come before, or equal.

// BoundedSCD1MergeStage is SCD1MergeStage for a table whose sequence has
// a watermark. floor returns the smallest sequence an event can still
// have, and false while there is none: the watermark, in the units of
// seq. After each step the stage folds every key's events below it into
// the key's row and lets them go.
func BoundedSCD1MergeStage[T, K, O comparable](key func(T) K, seq func(T) int64, isDelete func(T) bool, merge func(target, source T) T, current func(T) O, floor func() (int64, bool)) Stage[T, O] {
	stage := newSCD1Merge(key, seq, isDelete, merge, current)
	stage.bound.floor = floor
	return stage
}

// BoundedSCD2MergeStage is SCD2MergeStage for a table whose sequence has
// a watermark (floor, as for BoundedSCD1MergeStage). After each step the
// stage folds every key's events below it into the key's base, all but
// the last when that one is not a delete, and lets them go.
func BoundedSCD2MergeStage[T, K, O comparable](key func(T) K, seq func(T) int64, isDelete func(T) bool, merge func(target, source T) T, version func(row T, validFrom, validTo int64, current bool) O, floor func() (int64, bool)) Stage[T, O] {
	stage := newSCD2Merge(key, seq, isDelete, merge, version)
	stage.bound.floor = floor
	return stage
}

// BoundedSCD1Stage is SCD1Stage for a table whose sequence has a
// watermark (floor, as for BoundedSCD1MergeStage): after each step the
// stage drops the tombstones below the watermark.
//
// With a time to live (tombstoneTTL not nil) it also drops the tombstones
// that time has passed, as SCD1Stage does: each tombstone goes when the
// first of the two bounds passes it (ADR-0061). The table then equals
// SCD1Stage with the same time to live fed the events the watermark
// admits, exactly: a tombstone below the watermark turns away only events
// below it, which the watermark node has dropped already, and an event at
// or above it is newer than the delete, so it gives the same row and the
// same output with the tombstone or without.
func BoundedSCD1Stage[T, K comparable](key func(T) K, seq func(T) int64, isDelete func(T) bool, tombstoneTTL *StateTTL, floor func() (int64, bool)) Stage[T, T] {
	stage := newSCD1(key, seq, isDelete, tombstoneTTL)
	stage.bound.floor = floor
	return stage
}

// BoundedSCD2Stage is SCD2Stage for a table whose sequence has a watermark
// (floor, as for BoundedSCD1MergeStage): after each step the stage lets go
// of every key's events below it, all but the last when that one is not a
// delete.
func BoundedSCD2Stage[T, K, O comparable](key func(T) K, seq func(T) int64, isDelete func(T) bool, version func(row T, validFrom, validTo int64, current bool) O, floor func() (int64, bool)) Stage[T, O] {
	stage := newSCD2(key, seq, isDelete, version)
	stage.bound.floor = floor
	return stage
}

// seqBound is the watermark on the sequence of an AUTO CDC table, as its
// stage reads it: floor returns the smallest sequence an event can still
// have, and false while there is none. nil floor: the table has no
// watermark.
type seqBound struct {
	floor func() (int64, bool)
	// swept is the floor of the last sweep; known says there was one
	// since the state was last reset or restored.
	swept int64
	known bool
}

// due returns the floor, and true when a sweep is wanted: the floor is
// known and has moved since the last sweep. It records the sweep.
func (bound *seqBound) due() (int64, bool) {
	if bound.floor == nil {
		return 0, false
	}
	floor, known := bound.floor()
	if !known || bound.known && floor <= bound.swept {
		return 0, false
	}
	bound.swept, bound.known = floor, true
	return floor, true
}

// stageBound is the watermark of an AUTO CDC stage that keeps events, and
// what its sweeps did.
type stageBound struct {
	seqBound
	gone  int   // places in the keyTable of keys taken out
	freed int64 // events (or tombstones) the last step let go
}

// restart forgets what the sweeps did, for a state built again.
func (bound *stageBound) restart() {
	bound.known, bound.gone = false, 0
}

// sweep folds, after a step, the events below the floor into their key's
// row, when the floor has moved since the last sweep. It visits only the
// keys the queue says are due below the floor (cdcsweep.go).
func (stage *cdcMerge[T, K, O]) sweep() {
	stage.bound.freed = 0
	floor, due := stage.bound.due()
	if !due {
		return
	}
	for {
		next, found := stage.due.popBelow(floor)
		if !found {
			break
		}
		place := stage.state.find(stage.hash(next.key), next.key)
		if place < 0 {
			continue
		}
		entry := stage.state.at(place)
		value := &entry.value
		if seq, isDue := dueAt(value.events, stage.history); value.gone || !isDue || seq != next.seq {
			continue // the key changed after this entry, or went
		}
		stage.foldBelow(value, floor)
		if len(value.events) == 0 && !value.hasBase {
			*value = mergeKey[T]{gone: true}
			stage.bound.gone++
		} else if seq, isDue := dueAt(value.events, stage.history); isDue {
			stage.due.push(seq, entry.key)
		}
		stage.dirty.add(entry.key, stage.state.size())
	}
	if stage.bound.gone > max(minCompact, stage.state.size()/4) {
		stage.compact()
	}
}

// foldBelow folds the events of a key below floor into its base and lets
// them go. The key's row does not change.
//
// A table with history (SCD type 2) keeps the last event below the floor
// when it is not a delete: its version is open, or ends at the first event
// kept, and a new event can still come before that one and end it sooner.
// Its base is then the folded row before that event.
func (stage *cdcMerge[T, K, O]) foldBelow(value *mergeKey[T], floor int64) {
	cut := eventsBelow(value.events, floor, stage.history)
	value.base, value.hasBase = stage.fold(value.events[:cut], 0, math.MaxInt64, value.base, value.hasBase, nil)
	stage.bound.freed += int64(cut)
	value.events = letGo(value.events, cut)
}

// eventsBelow returns how many of the first events, sorted by sequence,
// are below floor and can be let go. With history the last of them is
// kept when it is not a delete (see foldBelow).
func eventsBelow[T any](events []scd2Event[T], floor int64, history bool) int {
	cut := 0
	for cut < len(events) && events[cut].Seq < floor {
		cut++
	}
	if history && cut > 0 && !events[cut-1].Delete {
		cut--
	}
	return cut
}

// letGo returns the events after the first cut. It copies them, so that
// the memory of the events let go goes too.
func letGo[T any](events []scd2Event[T], cut int) []scd2Event[T] {
	if cut == len(events) {
		return nil
	}
	return slices.Clone(events[cut:])
}

// drop takes a key out of the state, for a delta that took it out.
func (stage *cdcMerge[T, K, O]) drop(key K) {
	if place := stage.state.find(stage.hash(key), key); place >= 0 && !stage.state.at(place).value.gone {
		stage.state.at(place).value = mergeKey[T]{gone: true}
		stage.bound.gone++
	}
}

// compact builds the keyTable again without the keys taken out. The keys
// are copied into a store of their own, so the old one is let go of.
func (stage *cdcMerge[T, K, O]) compact() {
	before := &stage.state
	var after keyTable[K, mergeKey[T]]
	var store keyStore[K]
	after.reserve(before.size() - stage.bound.gone)
	for entry := range before.entries() {
		if entry.value.gone {
			continue
		}
		key := store.add(entry.key)
		after.add(stage.hash(key), key, entry.value)
	}
	stage.state, stage.store, stage.bound.gone = after, store, 0
}

// stateExpired implements expiringStage: the events the last step folded
// into their key's row and let go, because the watermark passed them.
func (stage *cdcMerge[T, K, O]) stateExpired() int64 { return stage.bound.freed }

// dropPassed drops, after a step, the tombstones below the floor, when the
// floor has moved since the last sweep. It visits only the tombstones the
// queue of each shard says are below the floor (cdcsweep.go).
func (stage *scd1[T, K]) dropPassed() {
	floor, due := stage.bound.due()
	if !due {
		return
	}
	for shard := range stage.state {
		table := &stage.state[shard]
		for {
			next, found := stage.due[shard].popBelow(floor)
			if !found {
				break
			}
			place := table.find(stage.hash(next.key), next.key)
			if place < 0 {
				continue
			}
			entry := table.at(place)
			if value := &entry.value; value.gone || !value.Deleted || value.Seq != next.seq {
				continue // the key changed after this entry, or went
			}
			entry.value = scd1Entry[T]{gone: true}
			if stage.ttl != nil {
				delete(stage.touches[shard], entry.key)
			}
			stage.gone[shard]++
			stage.expired++
			stage.dirty.add(entry.key, stage.len())
		}
		if stage.gone[shard] > max(minCompact, table.size()/4) {
			stage.compact(shard)
		}
	}
}

// sweep lets go, after a step, of the events below the floor, when the
// floor has moved since the last sweep. It visits only the keys the queue
// says are due below the floor (cdcsweep.go).
func (scd *scd2[T, K, O]) sweep() {
	scd.bound.freed = 0
	floor, due := scd.bound.due()
	if !due {
		return
	}
	for {
		next, found := scd.due.popBelow(floor)
		if !found {
			break
		}
		place := scd.state.find(scd.hash(next.key), next.key)
		if place < 0 {
			continue
		}
		entry := scd.state.at(place)
		if seq, isDue := dueAt(entry.value, true); !isDue || seq != next.seq {
			continue // the key changed after this entry, or went
		}
		cut := eventsBelow(entry.value, floor, true)
		scd.bound.freed += int64(cut)
		if entry.value = letGo(entry.value, cut); entry.value == nil {
			scd.bound.gone++
		} else if seq, isDue := dueAt(entry.value, true); isDue {
			scd.due.push(seq, entry.key)
		}
		scd.dirty.add(entry.key, scd.state.size())
	}
	if scd.bound.gone > max(minCompact, scd.state.size()/4) {
		scd.compact()
	}
}

// drop takes a key out of the state, for a delta that took it out.
func (scd *scd2[T, K, O]) drop(key K) {
	if place := scd.state.find(scd.hash(key), key); place >= 0 && scd.state.at(place).value != nil {
		scd.state.at(place).value = nil
		scd.bound.gone++
	}
}

// compact builds the keyTable again without the keys taken out.
func (scd *scd2[T, K, O]) compact() {
	before := &scd.state
	var after keyTable[K, []scd2Event[T]]
	var store keyStore[K]
	after.reserve(before.size() - scd.bound.gone)
	for entry := range before.entries() {
		if entry.value == nil {
			continue
		}
		key := store.add(entry.key)
		after.add(scd.hash(key), key, entry.value)
	}
	scd.state, scd.store, scd.bound.gone = after, store, 0
}

// stateExpired implements expiringStage: the events the last step let go,
// because the watermark passed them.
func (scd *scd2[T, K, O]) stateExpired() int64 { return scd.bound.freed }
