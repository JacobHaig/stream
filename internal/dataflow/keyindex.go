package dataflow

import (
	"github.com/uhstray-io/stream/zset"
)

// keyIndex is the integrated, key-indexed state of one side of a join: the
// rows of each key with their weights.
//
// Two backends implement it. index, a Go map of bags, is the default and is
// what every pipeline used before the spine existed. spineIndex keeps the
// rows in sorted immutable runs on local disk, with a bounded part in
// memory, so that the state may be larger than the memory the process may
// use. The spine is opt-in: the engine turns it on for a pipeline that is
// given a memory budget (engine.StateOnDisk).
//
// The two backends hold the same Z-set and answer total and the weight of
// every row the same. One thing differs and is named here rather than
// buried: the order of the rows within one key. A map-backed bag keeps the
// order the rows were added in; a spine-backed bag is in row-encoding
// order, because a run is sorted by (key group, key, row) and a bag read
// back from it comes in that order. The Z-set is the same either way, so
// the integrated contents of every table are the same, and both orders
// depend only on the data and never on the number of cores. What can
// differ between the two backends is the order of the changes inside one
// emitted delta, and so the byte layout of the data files that delta
// writes.
type keyIndex[K, T comparable] interface {
	// rows returns the rows of key with their weights, or nil for a key
	// the index does not hold. The caller must not keep the slice past the
	// next apply.
	rows(key K) []zset.Change[T]
	// total returns the sum of the weights of the rows of key.
	total(key K) int64
	// apply integrates changes into the index, changes[i] under keys[i],
	// and counts in counts what it did to the index (nil counts nothing).
	// A key the index comes to hold is kept as copyKey returns it; nil says
	// that keys may be kept as they are.
	// A backend that can fail records the failure for err; it does not
	// stop part-way without saying so.
	apply(counts *stateCount, copyKey func(K) K, keys []K, changes []zset.Change[T])
	// keyCount returns how many keys the index holds.
	keyCount() int
	// memory returns about how many bytes of memory the index holds.
	memory() int64
	// err returns the first error the index met, or nil. A map never
	// fails; a spine reads and writes a disk, and Step asks it once per
	// epoch rather than at every row.
	err() error
	// close releases what the index holds open. A map holds nothing.
	close() error
	// matching returns the rows that test accepts, with their keys and
	// their weights, for a watermark to drop. A spine reads every run.
	matching(test func(T) bool) ([]K, zset.Batch[T])
}

// index implements keyIndex with a Go map. These are the methods of the
// interface that it did not already have.

func (mapped index[K, T]) apply(counts *stateCount, copyKey func(K) K, keys []K, changes []zset.Change[T]) {
	replayIndex(mapped, counts, copyKey, keys, changes)
}

func (mapped index[K, T]) keyCount() int { return len(mapped) }

func (mapped index[K, T]) err() error { return nil }

func (mapped index[K, T]) close() error { return nil }

func (mapped index[K, T]) matching(test func(T) bool) ([]K, zset.Batch[T]) {
	var keys []K
	var found zset.Batch[T]
	for key, held := range mapped {
		for _, change := range held.rows {
			if change.Weight != 0 && test(change.Row) {
				keys = append(keys, key)
				found = append(found, change)
			}
		}
	}
	return keys, found
}
