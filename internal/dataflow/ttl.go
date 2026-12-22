package dataflow

import "math"

// A time to live for state that no watermark bounds.
//
// Some state has no time in its key: a DISTINCT over rows without the
// watermark column, or the tombstone AUTO CDC keeps for a deleted key. A
// watermark cannot say when such an entry is safe to drop, so a table may
// give it a time to live (the table property pipelines.state.ttl): an entry
// that no change has touched for that long is dropped. This changes results
// on purpose. A DISTINCT then removes duplicates only within the time to
// live, and an AUTO CDC table accepts an old update for a key it deleted
// long ago as a new row.
//
// The clock is event time: the watermark of a streaming table upstream, not
// the time on the wall. So a replay of the same input drops the same
// entries in the same epochs, and a restart does not change what is
// dropped. Each entry keeps the clock of the last epoch that touched it;
// the time is saved with the state. An entry touched while the clock has
// no value yet (before the watermark table has accepted a row) gets the
// clock's first value.

// StateTTL is a time to live for operator state.
type StateTTL struct {
	// Now returns the clock in microseconds, and false while it has no
	// value. It never goes back.
	Now func() (int64, bool)
	// Length is the time to live in microseconds. It is above zero.
	Length int64
}

// passed reports whether an entry last touched at touched has lived longer
// than the time to live at now.
func (ttl *StateTTL) passed(touched, now int64) bool {
	if now < math.MinInt64+ttl.Length {
		return false
	}
	return touched < now-ttl.Length
}

// lastTouch is when an entry of state was last touched, on the clock of a
// StateTTL. known is false for an entry touched before the clock had a
// value.
type lastTouch struct {
	at    int64
	known bool
}

// touchNow returns the touch of an entry touched now.
func touchNow(ttl *StateTTL) lastTouch {
	now, known := ttl.Now()
	return lastTouch{at: now, known: known}
}

// ttlSweep says when a node with a time to live last looked through its
// state, so that it looks again only when there can be something new to do.
type ttlSweep struct {
	last      int64
	looked    bool
	unknowns  bool // some entry was touched before the clock had a value
	nowKnown  bool
	nowMicros int64
}

// due returns whether a sweep is wanted now: the clock has a value, and it
// has moved since the last sweep or some entry waits for its first value.
func (sweep *ttlSweep) due(ttl *StateTTL) bool {
	sweep.nowMicros, sweep.nowKnown = ttl.Now()
	if !sweep.nowKnown {
		return false
	}
	return !sweep.looked || sweep.nowMicros != sweep.last || sweep.unknowns
}

// done records a finished sweep.
func (sweep *ttlSweep) done() {
	sweep.last, sweep.looked, sweep.unknowns = sweep.nowMicros, true, false
}

// ExpireAfter gives the node a time to live: a key no change has touched
// for ttl.Length is dropped without output. A later row with the same key
// is then new, and passes again. It returns the node.
func (distinct *DistinctNode[T, K]) ExpireAfter(ttl StateTTL) *DistinctNode[T, K] {
	distinct.ttl = &ttl
	return distinct
}

// touch records that a Step touched the group of a key.
func (distinct *DistinctNode[T, K]) touch(group *distinctGroup[T]) {
	if distinct.ttl == nil {
		return
	}
	group.touched = touchNow(distinct.ttl)
	if !group.touched.known {
		distinct.sweep.unknowns = true
	}
}

// dropUntouched drops the groups whose time to live has passed, and gives
// the clock's value to the groups touched before it had one. It returns
// the keys it changed.
func (distinct *DistinctNode[T, K]) dropUntouched() []K {
	if distinct.ttl == nil || !distinct.sweep.due(distinct.ttl) {
		return nil
	}
	now := distinct.sweep.nowMicros
	var changed []K
	for key, group := range distinct.state {
		switch {
		case !group.touched.known:
			group.touched = lastTouch{at: now, known: true}
			changed = append(changed, key)
		case distinct.ttl.passed(group.touched.at, now):
			delete(distinct.state, key)
			distinct.expiry.dropped++
			changed = append(changed, key)
		}
	}
	distinct.sweep.done()
	return changed
}

// minCompact is the fewest expired places of a shard of an AUTO CDC state
// that are worth compacting it for.
const minCompact = 64

// noteTombstone records the last touch of a key a step changed: a
// tombstone is touched now, and a key with a row has no touch.
func (stage *scd1[T, K]) noteTombstone(shard int, entry *keyEntry[K, scd1Entry[T]]) {
	if stage.ttl == nil {
		return
	}
	if !entry.value.Deleted {
		delete(stage.touches[shard], entry.key)
		return
	}
	touch := touchNow(stage.ttl)
	stage.touches[shard][entry.key] = touch
	if !touch.known {
		stage.sweep.unknowns = true
	}
}

// dropTombstones drops the tombstones whose time to live has passed, and
// gives the clock's value to those touched before it had one. A shard with
// many dropped places is compacted, so that the memory goes too.
func (stage *scd1[T, K]) dropTombstones() {
	if stage.ttl == nil || !stage.sweep.due(stage.ttl) {
		return
	}
	now := stage.sweep.nowMicros
	for shard := range stage.touches {
		touches := stage.touches[shard]
		table := &stage.state[shard]
		for key, touch := range touches {
			switch {
			case !touch.known:
				touches[key] = lastTouch{at: now, known: true}
				stage.counts.changed() // so the state is saved, as a Step with no events changed it
				stage.dirty.add(key, stage.len())
			case stage.ttl.passed(touch.at, now):
				hash := stage.hash(key)
				if place := table.find(hash, key); place >= 0 {
					table.at(place).value = scd1Entry[T]{gone: true}
					stage.gone[shard]++
				}
				delete(touches, key)
				stage.expired++
				stage.dirty.add(key, stage.len())
			}
		}
		if stage.gone[shard] > max(minCompact, table.size()/4) {
			stage.compact(shard)
		}
	}
	stage.sweep.done()
}

// compact builds a shard's table again without its gone places. The keys
// are copied into a store of their own, so the old one is let go of.
func (stage *scd1[T, K]) compact(shard int) {
	before := &stage.state[shard]
	var after keyTable[K, scd1Entry[T]]
	var store keyStore[K]
	after.reserve(before.size() - stage.gone[shard])
	touches := make(map[K]lastTouch, len(stage.touches[shard]))
	for entry := range before.entries() {
		if entry.value.gone {
			continue
		}
		key := store.add(entry.key)
		after.add(stage.hash(key), key, entry.value)
		if touch, isTombstone := stage.touches[shard][entry.key]; isTombstone {
			touches[key] = touch
		}
	}
	stage.state[shard], stage.stores[shard], stage.gone[shard] = after, store, 0
	stage.touches[shard] = touches
}

// stateExpired returns the tombstones the last step dropped.
func (stage *scd1[T, K]) stateExpired() int64 { return stage.expired }

// expiringStage is implemented by the stages whose state can expire.
type expiringStage interface {
	stateExpired() int64
}

func (stage projectStage[I, M, O]) stateExpired() int64 {
	if inner, ok := stage.inner.(expiringStage); ok {
		return inner.stateExpired()
	}
	return 0
}

// StateExpired implements StateExpirer: the tombstones of an AUTO CDC
// table that the last Step dropped.
func (tableNode *TableNode[I, O]) StateExpired() int64 {
	if stage, ok := tableNode.stage.(expiringStage); ok {
		return stage.stateExpired()
	}
	return 0
}
