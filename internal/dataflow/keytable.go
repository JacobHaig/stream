package dataflow

import (
	"iter"
	"reflect"
	"unsafe"
)

// keyTable is a hash table from keys to values for state that only grows:
// a key is never taken out of it. AUTO CDC keeps a tombstone for a deleted
// key, so its state is such a table.
//
// The entries lie next to each other in blocks, in the order their keys
// were added, and the hash slots hold places in those blocks. So a slot
// that is free costs 8 bytes and not a whole entry, and growing moves slots
// and never an entry. A Go map of the same entries keeps between an eighth
// and half of its slots free, each as large as an entry, and copies every
// entry as it grows: for a million AUTO CDC keys that is about 105 bytes a
// key held and as much again allocated on the way, against about 65 here.
//
// The caller gives the hash of each key, so that it is computed once. All
// hashes given to a table must come from one function.
type keyTable[K comparable, V any] struct {
	// slots has a power of two of them. A slot is 0 when free, and
	// otherwise the high half of the key's hash above 1 + its place. The
	// half is what a probe compares first, so it rarely reads an entry that
	// is not the one it looks for, and what growing places a slot by.
	slots  []uint64
	blocks [][]keyEntry[K, V]
	count  int
}

type keyEntry[K comparable, V any] struct {
	key   K
	value V
}

const (
	// keyBlock is how many entries a block holds. The first block of a
	// table grows up to it like any slice, so a small table stays small.
	keyBlock = 512
	// leastSlots is the smallest number of slots of a table in use.
	leastSlots = 16
)

// slotOf returns the slot for a hash and a place.
func slotOf(hash uint64, place int) uint64 { return hash>>32<<32 | uint64(place+1) }

// size returns the number of keys.
func (table *keyTable[K, V]) size() int { return table.count }

// at returns the entry at a place. The pointer is good until the next add.
func (table *keyTable[K, V]) at(place int) *keyEntry[K, V] {
	return &table.blocks[place/keyBlock][place%keyBlock]
}

// find returns the place of key, or -1 when the table does not have it.
func (table *keyTable[K, V]) find(hash uint64, key K) int {
	if table.count == 0 {
		return -1
	}
	mask := uint64(len(table.slots) - 1)
	for probe := hash >> 32 & mask; ; probe = (probe + 1) & mask {
		slot := table.slots[probe]
		if slot == 0 {
			return -1
		}
		if slot>>32 != hash>>32 {
			continue
		}
		if place := int(uint32(slot)) - 1; table.at(place).key == key {
			return place
		}
	}
}

// add adds a key the table does not have, and returns its place. Places
// count up from 0 and never change.
func (table *keyTable[K, V]) add(hash uint64, key K, value V) int {
	if (table.count+1)*4 > len(table.slots)*3 {
		table.grow(max(leastSlots, 2*len(table.slots)))
	}
	place := table.count
	if place == len(table.blocks)*keyBlock {
		var block []keyEntry[K, V]
		if place > 0 {
			block = make([]keyEntry[K, V], 0, keyBlock)
		}
		table.blocks = append(table.blocks, block)
	}
	last := &table.blocks[len(table.blocks)-1]
	*last = append(*last, keyEntry[K, V]{key: key, value: value})
	table.count++
	table.take(slotOf(hash, place))
	return place
}

// put sets the value of key, which the table may have already.
func (table *keyTable[K, V]) put(hash uint64, key K, value V) {
	if place := table.find(hash, key); place >= 0 {
		table.at(place).value = value
		return
	}
	table.add(hash, key, value)
}

// take puts a slot at the first free place for it.
func (table *keyTable[K, V]) take(slot uint64) {
	mask := uint64(len(table.slots) - 1)
	probe := slot >> 32 & mask
	for table.slots[probe] != 0 {
		probe = (probe + 1) & mask
	}
	table.slots[probe] = slot
}

// grow gives the table more slots, a power of two of them.
func (table *keyTable[K, V]) grow(slots int) {
	before := table.slots
	table.slots = make([]uint64, slots)
	for _, slot := range before {
		if slot != 0 {
			table.take(slot)
		}
	}
}

// reserve makes room for that many keys, so that adding them does not grow
// the slots over and over.
func (table *keyTable[K, V]) reserve(keys int) {
	slots := leastSlots
	for slots*3 < keys*4 {
		slots *= 2
	}
	if slots > len(table.slots) {
		table.grow(slots)
	}
}

// entries ranges over the entries in the order their keys were added.
func (table *keyTable[K, V]) entries() iter.Seq[*keyEntry[K, V]] {
	return func(yield func(*keyEntry[K, V]) bool) {
		for _, block := range table.blocks {
			for index := range block {
				if !yield(&block[index]) {
					return
				}
			}
		}
	}
}

// memory returns what the table holds: its own arrays exactly, and what the
// entries refer to from a sample of them.
func (table *keyTable[K, V]) memory() int64 {
	if table.count == 0 {
		return sliceBytes(table.slots)
	}
	var entry keyEntry[K, V]
	total := sliceBytes(table.slots) + sliceBytes(table.blocks)
	for _, block := range table.blocks {
		total += int64(cap(block)) * int64(unsafe.Sizeof(entry))
	}
	return total + table.referred()
}

// referred returns about what the entries refer to: the bytes of their
// strings and slices, from a sample spread over the table.
func (table *keyTable[K, V]) referred() int64 {
	looked := min(table.count, memorySample)
	var total int64
	for step := range looked {
		entry := table.at(step * table.count / looked)
		total += referredBytes(reflect.ValueOf(entry).Elem(), 0)
	}
	return total * int64(table.count) / int64(looked)
}
