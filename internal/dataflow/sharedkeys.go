package dataflow

import (
	"unsafe"

	"github.com/uhstray-io/stream/row"
)

// Keys that share memory.
//
// Most keys an operator builds are looked up and then forgotten: the key is
// in the state already. Building each one in memory of its own costs an
// allocation a row for nothing. So a key function over rows may build its
// keys in a row.Arena, where thousands of them share a block. The block
// stays for as long as any of its keys is used, so nothing can go wrong
// that way, but a key that is kept for long would hold on to all the keys
// built beside it. What is kept is therefore copied, in the one place that
// keeps it:
//
//   - State that loses keys (the index of a join, the groups of an
//     aggregate) keeps a copy in memory of its own (keyCloner).
//   - State that only grows (AUTO CDC), and the keys remembered until the
//     next snapshot, are copied into an arena of their own (keyStore),
//     where nothing but kept keys share a block.
//
// Keys that live as long as their batch, and the log of a join, which keeps
// every key of a batch, hold the keys as they were built.
//
// Assigning to a key a Go map already has replaces the key the map holds
// when keys have strings in them. So an assignment to a long-lived map has
// to use a copy even when the key is not new.

// keyCloner returns the function that copies a key into memory of its own,
// or nil for a type whose keys never share an arena.
func keyCloner[K comparable]() func(K) K {
	var zero K
	if _, isRow := any(zero).(row.Row); !isRow {
		return nil
	}
	return func(key K) K {
		clone := (*(*row.Row)(unsafe.Pointer(&key))).Clone()
		return *(*K)(unsafe.Pointer(&clone))
	}
}

// keySharing is embedded by the nodes that keep keys in state that loses
// them again.
type keySharing[K comparable] struct {
	// copyKey copies a key the state is about to keep. It is nil when the
	// key functions build every key in memory of its own.
	copyKey func(K) K
}

// SharedKeys tells the node that its key functions build keys that share
// memory with each other (see row.Arena), so that it copies the ones its
// state keeps.
func (sharing *keySharing[K]) SharedKeys() { sharing.copyKey = keyCloner[K]() }

// ownKey returns a key to keep: key itself, or its copy.
func ownKey[K comparable](copyKey func(K) K, key K) K {
	if copyKey == nil {
		return key
	}
	return copyKey(key)
}

// keyStore copies keys that are kept together and let go of together. The
// copy of a key costs its bytes and no allocation. Keys that are not rows
// are returned as they are.
type keyStore[K comparable] struct{ arena row.Arena }

// add returns a copy of key to keep.
func (store *keyStore[K]) add(key K) K {
	if _, isRow := any(key).(row.Row); !isRow {
		return key
	}
	stored := store.arena.Copy(*(*row.Row)(unsafe.Pointer(&key)))
	return *(*K)(unsafe.Pointer(&stored))
}

// dirtySet is the keys whose state changed since the last snapshot, for a
// node whose state can lose a key. It holds copies, so that a key that is
// changed once a batch does not hold on to the keys of every batch.
type dirtySet[K comparable] struct {
	keys  map[K]struct{}
	store keyStore[K]
}

// add records keys.
func (dirty *dirtySet[K]) add(keys []K) {
	if dirty.keys == nil {
		dirty.keys = map[K]struct{}{}
	}
	for _, key := range keys {
		if _, known := dirty.keys[key]; !known {
			dirty.keys[dirty.store.add(key)] = struct{}{}
		}
	}
}

// clear forgets the keys.
func (dirty *dirtySet[K]) clear() { *dirty = dirtySet[K]{} }
