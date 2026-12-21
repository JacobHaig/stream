package dataflow

import "slices"

// An SCD type 1 table with merge rules and a watermark on its sequence.
//
// The table keeps the events of each key, because a late event goes in at
// its place by sequence and the events after it are folded again (see
// cdcmerge.go). A watermark on the sequence column says that no event
// below it arrives any more: the watermark node drops it, or holds it back
// for the quarantine table, as for any table with a watermark. So the
// events of a key below the watermark are final, and nothing can come
// between them. The stage folds them, in order, into one row per key (the
// base) and lets them go; the events at or above the watermark are kept,
// and fold onto that row. A key whose events below the watermark end with
// a delete, and that has none above it, is taken out: its tombstone is
// there only to turn away older events, which can no longer come.
//
// The fold is the same left fold in sequence order, cut in two, so the row
// of every key is the one the stage gives with every event kept, and any
// rule kind may be bounded this way: order-free rules with a delete rule,
// IGNORE NULL UPDATES, or rules that depend on the order of the events.
//
// The floor is read at the end of each step. The watermark moves only at
// the end of an epoch (or of the last round of one), before the table's
// step of that epoch, and every event the table takes in from then on is
// at or above it. So a step that folds below the floor never folds an
// event that a later event could come before.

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

// mergeBound is the watermark of a merge stage and what its sweeps did.
type mergeBound struct {
	floor func() (int64, bool) // nil: the table has no watermark
	// swept is the floor of the last sweep; known says there was one
	// since the state was last reset or restored.
	swept int64
	known bool
	gone  int   // places in the keyTable of keys taken out
	freed int64 // events the last step let go
}

// restart forgets what the sweeps did, for a state built again.
func (bound *mergeBound) restart() {
	bound.known, bound.gone = false, 0
}

// sweep folds, after a step, the events below the floor into their key's
// row, when the floor has moved since the last sweep. It looks at every
// key: a join or an aggregate with a watermark does the same.
func (stage *cdcMerge[T, K, O]) sweep() {
	stage.bound.freed = 0
	if stage.bound.floor == nil {
		return
	}
	floor, known := stage.bound.floor()
	if !known || stage.bound.known && floor <= stage.bound.swept {
		return
	}
	stage.bound.swept, stage.bound.known = floor, true
	for entry := range stage.state.entries() {
		value := &entry.value
		if value.gone || len(value.events) == 0 || value.events[0].Seq >= floor {
			continue
		}
		stage.foldBelow(value, floor)
		if len(value.events) == 0 && !value.hasBase {
			*value = mergeKey[T]{gone: true}
			stage.bound.gone++
		}
		stage.dirty.add(entry.key, stage.state.size())
	}
	if stage.bound.gone > max(minCompact, stage.state.size()/4) {
		stage.compact()
	}
}

// foldBelow folds the events of a key below floor into its base and lets
// them go. The key's row does not change.
func (stage *cdcMerge[T, K, O]) foldBelow(value *mergeKey[T], floor int64) {
	cut := 0
	for cut < len(value.events) && value.events[cut].Seq < floor {
		cut++
	}
	value.base, value.hasBase = stage.fold(value.events, 0, floor, value.base, value.hasBase, nil)
	stage.bound.freed += int64(cut)
	if cut == len(value.events) {
		value.events = nil
		return
	}
	// A copy, so that the memory of the events let go goes too.
	value.events = slices.Clone(value.events[cut:])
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
