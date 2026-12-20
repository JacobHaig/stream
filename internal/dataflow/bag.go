package dataflow

import (
	"runtime"
	"sync"
	"unsafe"

	"github.com/uhstray-io/stream/zset"
)

// smallBag is the size up to which a bag finds rows by linear search instead
// of keeping a map. Most keys hold few rows.
const smallBag = 32

// bag is an ordered multiset of rows: the integrated rows for one key of an
// index. Iteration order is deterministic (it depends only on the sequence of
// add calls), so outputs built from a bag are deterministic too.
type bag[T comparable] struct {
	rows []zset.Change[T]
	// pos finds a row of a bag of more than smallBag rows. It is built by
	// the first search that needs it, so a bag restored from a snapshot
	// and never changed costs no map.
	pos   map[T]int
	total int64  // sum of all weights
	seen  uint64 // the Step that last wrote this bag; see stateCount
}

func (b *bag[T]) find(r T) int {
	if b.pos == nil && len(b.rows) > smallBag {
		b.pos = make(map[T]int, len(b.rows))
		for j, c := range b.rows {
			b.pos[c.Row] = j
		}
	}
	if b.pos != nil {
		if i, ok := b.pos[r]; ok {
			return i
		}
		return -1
	}
	for i := range b.rows {
		if b.rows[i].Row == r {
			return i
		}
	}
	return -1
}

// add changes the weight of r by w and removes r when its weight becomes 0.
func (b *bag[T]) add(r T, w int64) {
	if w == 0 {
		return
	}
	b.total += w
	i := b.find(r)
	if i < 0 {
		b.rows = append(b.rows, zset.Change[T]{Row: r, Weight: w})
		if b.pos != nil {
			b.pos[r] = len(b.rows) - 1
		}
		return
	}
	b.rows[i].Weight += w
	if b.rows[i].Weight != 0 {
		return
	}
	// Remove by moving the last row into the hole: deterministic and O(1).
	last := len(b.rows) - 1
	if b.pos != nil {
		delete(b.pos, r)
		if i != last {
			b.pos[b.rows[last].Row] = i
		}
	}
	b.rows[i] = b.rows[last]
	var zero zset.Change[T]
	b.rows[last] = zero
	b.rows = b.rows[:last]
}

// keepOnly removes every row but r, which keeps its weight.
func (b *bag[T]) keepOnly(r T) {
	if len(b.rows) == 1 {
		return
	}
	weight := b.weight(r)
	b.rows = []zset.Change[T]{{Row: r, Weight: weight}}
	b.pos = nil
	b.total = weight
}

// weight returns the weight of r.
func (b *bag[T]) weight(r T) int64 {
	if i := b.find(r); i >= 0 {
		return b.rows[i].Weight
	}
	return 0
}

// stateCount counts what one Step did to a node's keyed state: the entries
// it added or wrote a new value into, and the entries it dropped. A
// stateful node keeps one and reports it through StateChanges. The counts
// and the stamps below live only in memory: no snapshot holds them.
//
// A node that visits each entry once per Step counts with changed and
// dropped. A node that writes one entry many times in one Step (the bags
// of an index) counts with wrote and vanished, which read and set the
// entry's own stamp. The stamp makes an entry count once without a set of
// keys per Step: it holds the Step that last wrote the entry, and in its
// lowest bit whether that Step was the one that created it.
//
// What the counts mean is the same either way, and is decided by where the
// entry stood when the Step began and where it stands now, never by the
// order of the changes inside the Step: an entry the Step leaves in the
// state counts as updated, one it found and left absent counts as removed,
// and one it both created and emptied counts in neither. An index gets
// that by resolving each key's bag once and deciding after every change
// has been applied (see applyIndex), so a bag that empties and refills
// inside one Step never looks like a removal.
type stateCount struct {
	step    uint64 // the Step now running, counted from 1
	updated int64
	removed int64
}

// begin starts a Step: it takes the next stamp and clears the counts. A
// node calls it at the top of Step.
func (counts *stateCount) begin() {
	counts.step++
	counts.updated, counts.removed = 0, 0
}

// changes returns what the Step that ran last did to the state.
func (counts *stateCount) changes() (updated, removed int64) { return counts.updated, counts.removed }

// changed counts one entry the Step added or wrote a new value into.
func (counts *stateCount) changed() { counts.updated++ }

// dropped counts one entry the Step deleted.
func (counts *stateCount) dropped() { counts.removed++ }

// A stamp holds the Step that last touched an entry, shifted up two, and
// two flags for that Step: bit 0 that the Step created the entry, and bit
// 1 that the entry is already counted. Both flags belong to the Step in
// the stamp, so a stamp left by an earlier Step needs no clearing. A nil
// counter leaves stamps alone and counts nothing, which is what a restore
// wants.
const (
	stampNew   = 1 // this Step created the entry
	stampCount = 2 // this Step has counted the entry
)

// made stamps an entry the Step has just created, so that emptying it
// again in the same Step counts as nothing rather than as a removal.
func (counts *stateCount) made(stamp *uint64) {
	if counts != nil {
		*stamp = counts.step<<2 | stampNew
	}
}

// wrote counts a stamped entry the Step leaves in the state. Visiting it
// again in the same Step does not count again.
func (counts *stateCount) wrote(stamp *uint64) {
	if counts == nil {
		return
	}
	var flags uint64
	if *stamp>>2 == counts.step {
		if *stamp&stampCount != 0 {
			return
		}
		flags = *stamp & stampNew
	}
	*stamp = counts.step<<2 | flags | stampCount
	counts.updated++
}

// vanished counts a stamped entry the Step leaves absent. An entry this
// Step created counts in neither: it was never in the state to lose.
func (counts *stateCount) vanished(stamp *uint64) {
	if counts == nil || (*stamp>>2 == counts.step && *stamp&stampNew != 0) {
		return
	}
	counts.removed++
}

// index maps a key to the bag of rows with that key. It is the integrated,
// key-indexed state of one side of a join.
type index[K, T comparable] map[K]*bag[T]

// addBatch applies every change of batch to ix under the key key gives it,
// and counts in counts what the batch did to the index. It is replayIndex
// for a caller that has not already computed the keys.
func addBatch[K, T comparable](ix index[K, T], counts *stateCount, batch zset.Batch[T], key func(T) K) {
	if len(batch) == 0 {
		return
	}
	keys := make([]K, len(batch))
	for i, change := range batch {
		keys[i] = key(change.Row)
	}
	replayIndex(ix, counts, nil, keys, batch)
}

// addBatchKeyed is addBatch with the keys of the batch's rows already
// computed: a caller that has probed the index already holds them. copyKey
// is as for replayIndex.
func addBatchKeyed[K, T comparable](ix index[K, T], counts *stateCount, copyKey func(K) K, keys []K, batch zset.Batch[T]) {
	if len(batch) == 0 {
		return
	}
	replayIndex(ix, counts, copyKey, keys, batch)
}

// resolve returns the bag for key, making one if the key is new and the
// change is not a no-op. A bag it makes is stamped as new, so that a key
// this Step both creates and empties counts as no change at all. It
// returns nil when there is nothing to do. A new key is kept as copyKey
// returns it (nil: as it is).
func (ix index[K, T]) resolve(counts *stateCount, copyKey func(K) K, key K, weight int64) *bag[T] {
	if existing := ix[key]; existing != nil {
		return existing
	}
	if weight == 0 {
		return nil
	}
	newBag := &bag[T]{}
	counts.made(&newBag.seen)
	ix[ownKey(copyKey, key)] = newBag
	return newBag
}

// settle decides, once per key, what the Step did to the keys in bags, and
// drops the keys it left empty. Every change must already be applied: a
// bag is read here only for whether it ended up with rows, so the counts
// do not depend on the order the changes arrived in. bags[i] is the bag of
// keys[i], or nil where there was nothing to do; a key may repeat, and
// counts once.
func (ix index[K, T]) settle(counts *stateCount, keys []K, bags []*bag[T]) {
	for i, keyBag := range bags {
		if keyBag == nil {
			continue
		}
		if len(keyBag.rows) > 0 {
			counts.wrote(&keyBag.seen)
			continue
		}
		if ix[keys[i]] == keyBag { // the first visit of this key drops it
			delete(ix, keys[i])
			counts.vanished(&keyBag.seen)
		}
	}
}

// total returns the sum of the weights of the rows with key k.
func (ix index[K, T]) total(k K) int64 {
	if b := ix[k]; b != nil {
		return b.total
	}
	return 0
}

// rows returns the rows with key k. The caller must not keep the slice past
// the next add.
func (ix index[K, T]) rows(k K) []zset.Change[T] {
	if b := ix[k]; b != nil {
		return b.rows
	}
	return nil
}

// indexEntry is the gob form of one key of an index.
type indexEntry[K, T comparable] struct {
	Key  K
	Rows []zset.Change[T]
}

// entries returns the index in its gob form.
func (ix index[K, T]) entries() []indexEntry[K, T] {
	out := make([]indexEntry[K, T], 0, len(ix))
	for k, b := range ix {
		out = append(out, indexEntry[K, T]{Key: k, Rows: b.rows})
	}
	return out
}

// loadIndex rebuilds an index from its gob form, keeping each bag's order.
func loadIndex[K, T comparable](es []indexEntry[K, T]) index[K, T] {
	ix := make(index[K, T], len(es))
	for _, e := range es {
		b := &bag[T]{}
		for _, c := range e.Rows {
			b.add(c.Row, c.Weight)
		}
		if len(b.rows) > 0 {
			ix[e.Key] = b
		}
	}
	return ix
}

// keyOrder records the distinct keys touched by a batch in the order of
// their first appearance, so that per-key outputs are deterministic.
type keyOrder[K comparable] struct {
	keys []K
	seen map[K]struct{}
}

// add records k unless it was recorded already. It reports whether k is new.
func (o *keyOrder[K]) add(k K) bool {
	if o.seen == nil {
		o.seen = make(map[K]struct{})
	}
	if _, ok := o.seen[k]; ok {
		return false
	}
	o.seen[k] = struct{}{}
	o.keys = append(o.keys, k)
	return true
}

// replayParallel is the number of changes from which replayIndex works on
// several cores.
const replayParallel = 8192

// replayIndex applies changes to ix in order: cs[i] has key keys[i]. Every
// change's bag is found or made first, then the changes are applied in
// order, then settle drops the keys left empty and counts what the batch
// did. Resolving every bag up front is what makes the counts honest: a key
// whose rows go and come back within the batch is one bag throughout, so
// it is never mistaken for a key that left the state.
//
// A long list is applied on several cores: the map is read in parallel,
// the missing bags are made on this goroutine, and then each worker
// applies the changes of its share of the bags, in order. Bags are
// independent, so only the order of the changes within one bag matters,
// and each bag has one worker. The result is the same either way.
//
// What the changes did to the index is counted in counts (nil counts
// nothing), always on this goroutine: the workers touch no counter. A key
// that is new to the index is kept as copyKey returns it; nil keeps it as it
// is, for keys that do not share their memory with keys that are not kept.
func replayIndex[K, T comparable](ix index[K, T], counts *stateCount, copyKey func(K) K, keys []K, cs []zset.Change[T]) {
	workers := min(runtime.GOMAXPROCS(0), 8)
	if len(cs) < replayParallel {
		workers = 1
	}
	replayIndexWith(ix, counts, copyKey, keys, cs, workers)
}

// replayIndexWith is replayIndex with the number of cores to use given, so
// that a test can run the same changes both ways and compare.
func replayIndexWith[K, T comparable](ix index[K, T], counts *stateCount, copyKey func(K) K, keys []K, cs []zset.Change[T], workers int) {
	bags := make([]*bag[T], len(cs))
	if workers < 2 {
		for i, change := range cs {
			if keyBag := ix.resolve(counts, copyKey, keys[i], change.Weight); keyBag != nil {
				bags[i] = keyBag
				keyBag.add(change.Row, change.Weight)
			}
		}
		ix.settle(counts, keys, bags)
		return
	}
	var wg sync.WaitGroup
	step := (len(cs) + workers - 1) / workers
	for lo := 0; lo < len(cs); lo += step {
		hi := min(lo+step, len(cs))
		wg.Go(func() {
			for i := lo; i < hi; i++ {
				bags[i] = ix[keys[i]]
			}
		})
	}
	wg.Wait()
	for i := range cs {
		if bags[i] != nil || cs[i].Weight == 0 {
			continue
		}
		bags[i] = ix.resolve(counts, copyKey, keys[i], cs[i].Weight)
	}
	for w := range workers {
		wg.Go(func() {
			for i, b := range bags {
				if b != nil && int(uintptr(unsafe.Pointer(b))>>4%uintptr(workers)) == w {
					b.add(cs[i].Row, cs[i].Weight)
				}
			}
		})
	}
	wg.Wait()
	ix.settle(counts, keys, bags)
}
