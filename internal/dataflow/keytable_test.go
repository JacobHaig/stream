package dataflow

import (
	"hash/maphash"
	"math/rand/v2"
	"testing"
)

// A key table answers every question as a Go map does, whatever the hashes:
// good ones, ones that all start at the same slot, and ones that are equal
// for different keys. Its entries keep the order their keys came in.
func TestKeyTableIsAMap(t *testing.T) {
	seed := maphash.MakeSeed()
	for name, hash := range map[string]func(int64) uint64{
		"spread":          func(key int64) uint64 { return maphash.Comparable(seed, key) },
		"one first slot":  func(key int64) uint64 { return uint64(key) << 48 },
		"equal hashes":    func(key int64) uint64 { return uint64(key%3) << 32 },
		"every bit set":   func(int64) uint64 { return ^uint64(0) },
		"nothing but low": func(key int64) uint64 { return uint64(key) },
	} {
		t.Run(name, func(t *testing.T) {
			rng := rand.New(rand.NewPCG(5, 6))
			var table keyTable[int64, int64]
			want := map[int64]int64{}
			var order []int64
			if table.find(hash(1), 1) != -1 {
				t.Fatal("an empty table found a key")
			}
			for step := range int64(3 * keyBlock) {
				key := rng.Int64N(2 * keyBlock)
				if _, had := want[key]; !had {
					order = append(order, key)
				}
				want[key] = step
				table.put(hash(key), key, step)
				if step == keyBlock {
					table.reserve(4 * keyBlock) // with keys in it already
				}
			}
			if table.size() != len(want) {
				t.Fatalf("the table has %d keys, want %d", table.size(), len(want))
			}
			for key := range int64(2 * keyBlock) {
				value, had := want[key]
				place := table.find(hash(key), key)
				if had != (place >= 0) {
					t.Fatalf("key %d: found at %d, and the map says %v", key, place, had)
				}
				if had && table.at(place).value != value {
					t.Fatalf("key %d has value %d, want %d", key, table.at(place).value, value)
				}
			}
			at := 0
			for entry := range table.entries() {
				if entry.key != order[at] {
					t.Fatalf("entry %d is key %d, want %d", at, entry.key, order[at])
				}
				at++
			}
			if at != len(order) {
				t.Fatalf("the table ranges over %d entries, want %d", at, len(order))
			}
		})
	}
}

// dirtyKeys.expect gives up recording exactly when adding the keys one at a
// time would, so a delta holds the same keys either way.
func TestDirtyKeysExpect(t *testing.T) {
	for _, total := range []int{0, 1, 2 * minDirty, 2*minDirty + 1, 10 * minDirty} {
		for _, before := range []int{0, 1, minDirty} {
			for _, count := range []int{0, 1, minDirty - 1, minDirty, minDirty + 1, 5*minDirty - 1, 5 * minDirty, 5*minDirty + 1} {
				var single, counted dirtyKeys[int]
				for key := range before {
					single.add(key, 1<<30)
					counted.add(key, 1<<30)
				}
				for key := range count {
					single.add(before+key, total)
				}
				if counted.expect(count, total) {
					for key := range count {
						counted.keys = append(counted.keys, before+key)
					}
				}
				if single.all != counted.all || len(single.keys) != len(counted.keys) {
					t.Fatalf("total %d, %d before and %d more: one at a time gives all=%v with %d keys, expect gives all=%v with %d",
						total, before, count, single.all, len(single.keys), counted.all, len(counted.keys))
				}
			}
		}
	}
}
