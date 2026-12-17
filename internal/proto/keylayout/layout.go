// Package keylayout is a prototype. Nothing in the engine uses it, and its
// files are not a format anything else may read.
//
// Saved operator state holds the key of each entry as a row of its own,
// beside the row the key was taken from (ADR-0009). Two layouts would hold
// less, and both need something the format has no place for: a marker in
// the state of each node that says how its keys are stored, because nothing
// in the bytes of a key tells a reader which layout wrote it.
//
//   - Payload stores only the bytes of the key's one column. The marker
//     holds its kind.
//   - Derived stores no key. The marker holds the columns of the row that
//     make the key, and their kinds, and the reader builds the key again.
//
// The package measures what each layout saves on disk and costs in time,
// and what it would mean to use a payload as the key in memory too, where
// it can be a part of the row and cost no memory of its own. The results
// are in plans/development/2026-12-17-key-encoding.md.
package keylayout

import (
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/uhstray-io/stream/row"
)

// Layout is how the keys of a state are stored.
type Layout byte

// The layouts. Stored is how the engine stores keys today.
const (
	Stored Layout = iota + 1
	Payload
	Derived
)

func (layout Layout) String() string {
	names := [...]string{Stored: "stored", Payload: "payload", Derived: "derived"}
	if layout < Stored || int(layout) >= len(names) {
		return fmt.Sprintf("Layout(%d)", byte(layout))
	}
	return names[layout]
}

// Marker is what a node's state says about its keys: the layout, the
// columns of the row that make the key, and the kind of each.
type Marker struct {
	Layout  Layout
	Columns []int
	Kinds   []row.Kind
}

// Entry is one entry of a keyed state: what AUTO CDC type 1 keeps for a
// key.
type Entry struct {
	Key      row.Row
	Sequence int64
	Deleted  bool
	Row      row.Row
}

// magic starts a state of this package. No format of the engine uses it.
const magic = 0xBF

var (
	// ErrMarker is returned (wrapped) for a state whose keys are stored in
	// another way than the node expects.
	ErrMarker = errors.New("keylayout: the state stores its keys in another way")
	// ErrCorrupt is returned (wrapped) for bytes that are no state.
	ErrCorrupt = errors.New("keylayout: corrupt state")
)

// Append appends the state of entries to dst.
func Append(dst []byte, marker Marker, entries []Entry) ([]byte, error) {
	if marker.Layout == Payload && len(marker.Columns) != 1 {
		return nil, fmt.Errorf("keylayout: a payload key has one column, not %d", len(marker.Columns))
	}
	dst = append(dst, magic, byte(marker.Layout))
	dst = binary.AppendUvarint(dst, uint64(len(marker.Columns)))
	for index, column := range marker.Columns {
		dst = binary.AppendUvarint(dst, uint64(column))
		dst = append(dst, byte(marker.Kinds[index]))
	}
	dst = binary.AppendUvarint(dst, uint64(len(entries)))
	for index := range entries {
		entry := &entries[index]
		switch marker.Layout {
		case Stored:
			dst = appendText(dst, entry.Key.Encoding())
		case Payload:
			// The length counts from one, so that zero is a NULL key.
			payload, present := KeyPayload(entry.Row, marker.Columns[0])
			if !present {
				dst = append(dst, 0)
				break
			}
			dst = binary.AppendUvarint(dst, uint64(len(payload))+1)
			dst = append(dst, payload...)
		case Derived:
		default:
			return nil, fmt.Errorf("keylayout: unknown layout %v", marker.Layout)
		}
		dst = binary.AppendVarint(dst, entry.Sequence)
		dst = append(dst, boolByte(entry.Deleted))
		dst = appendText(dst, entry.Row.Encoding())
	}
	return dst, nil
}

func appendText(dst []byte, text string) []byte {
	return append(binary.AppendUvarint(dst, uint64(len(text))), text...)
}

func boolByte(set bool) byte {
	if set {
		return 1
	}
	return 0
}

// Read reads a state written by Append. want is the marker of the node that
// reads it: a state with another one is refused, because its keys would
// find nothing in the node's own lookups. The rows share the memory of
// state, as they do in the engine; so do stored keys. Keys that have to be
// built are built in an arena.
func Read(state string, want Marker) ([]Entry, error) {
	input := reader{text: state}
	if input.octet() != magic {
		return nil, fmt.Errorf("%w: no magic byte", ErrCorrupt)
	}
	found := Marker{Layout: Layout(input.octet())}
	columns := input.count()
	for range columns {
		found.Columns = append(found.Columns, int(input.uvarint()))
		found.Kinds = append(found.Kinds, row.Kind(input.octet()))
	}
	if input.failed {
		return nil, fmt.Errorf("%w: short header", ErrCorrupt)
	}
	if !found.equal(want) {
		return nil, fmt.Errorf("%w: found %+v, want %+v", ErrMarker, found, want)
	}
	var arena row.Arena
	var builder row.Builder
	entries := make([]Entry, 0, input.count())
	for range cap(entries) {
		var entry Entry
		var err error
		switch found.Layout {
		case Stored:
			entry.Key, err = row.FromEncoding(input.sized())
		case Payload:
			if size := input.uvarint(); size > 0 {
				err = setPayload(&builder, found.Kinds[0], input.take(size-1))
			}
			entry.Key = arena.Build(&builder)
		}
		if err != nil {
			return nil, fmt.Errorf("%w: a key: %v", ErrCorrupt, err)
		}
		entry.Sequence, entry.Deleted = input.varint(), input.octet() == 1
		if entry.Row, err = row.FromEncoding(input.sized()); err != nil {
			return nil, fmt.Errorf("%w: a row: %v", ErrCorrupt, err)
		}
		if found.Layout == Derived {
			for index, column := range found.Columns {
				if kind := entry.Row.Get(column).Kind(); kind != found.Kinds[index] && kind != row.KindNull {
					return nil, fmt.Errorf("%w: column %d holds %v, the marker says %v", ErrCorrupt, column, kind, found.Kinds[index])
				}
			}
			entry.Key = arena.Key(entry.Row, found.Columns)
		}
		if input.failed {
			return nil, fmt.Errorf("%w: short entry", ErrCorrupt)
		}
		entries = append(entries, entry)
	}
	if input.failed || input.offset != len(state) {
		return nil, fmt.Errorf("%w: it ends in the wrong place", ErrCorrupt)
	}
	return entries, nil
}

func (marker Marker) equal(other Marker) bool {
	if marker.Layout != other.Layout || len(marker.Columns) != len(other.Columns) {
		return false
	}
	for index := range marker.Columns {
		if marker.Columns[index] != other.Columns[index] || marker.Kinds[index] != other.Kinds[index] {
			return false
		}
	}
	return true
}
