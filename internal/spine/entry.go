package spine

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/fnv"
	"strings"
	"unsafe"
)

// Entry is one change in the spine: the row of a key, with its weight. Key
// and Row are opaque byte strings; in the engine they would be
// row.Row.Encoding(). Group is the key group the key hashes to, the unit of
// placement of phases 1 and 2.
type Entry struct {
	Group  uint16
	Key    string
	Row    string
	Weight int64
}

func (e Entry) String() string {
	return fmt.Sprintf("{%d %q %q %+d}", e.Group, e.Key, e.Row, e.Weight)
}

// Change is one row of a key with its weight, as Get returns it.
type Change struct {
	Row    string
	Weight int64
}

// ErrFormat is returned (wrapped) for a run file that cannot be read.
var ErrFormat = errors.New("spine: invalid run")

// PartitionKey is the stable hash of a key's canonical bytes: FNV-1a 64,
// specified by the standard library, so it is the same in every process, on
// every build and on every architecture. Phase 1 moves this to
// row.Row.PartitionKey. Never use hash/maphash for routing: its seed is
// random per process.
func PartitionKey(key string) uint64 {
	h := fnv.New64a()
	h.Write(unsafe.Slice(unsafe.StringData(key), len(key)))
	return h.Sum64()
}

// GroupOf returns the key group of a key, for groups key groups.
func GroupOf(key string, groups uint16) uint16 {
	if groups == 0 {
		return 0
	}
	return uint16(PartitionKey(key) % uint64(groups))
}

// compare orders entries by (Group, Key, Row). The weight is not part of
// the order: two entries that compare equal are the same Z-set term and
// their weights add.
func compare(a, b Entry) int {
	if c := compareGK(a.Group, a.Key, b.Group, b.Key); c != 0 {
		return c
	}
	return strings.Compare(a.Row, b.Row)
}

// compareGK orders (group, key) pairs.
func compareGK(ag uint16, ak string, bg uint16, bk string) int {
	switch {
	case ag < bg:
		return -1
	case ag > bg:
		return 1
	}
	return strings.Compare(ak, bk)
}

// appendTriple appends the sort key of an entry: its group, key and row.
func appendTriple(dst []byte, g uint16, key, row string) []byte {
	dst = binary.AppendUvarint(dst, uint64(g))
	dst = binary.AppendUvarint(dst, uint64(len(key)))
	dst = append(dst, key...)
	dst = binary.AppendUvarint(dst, uint64(len(row)))
	return append(dst, row...)
}

// uvarintAt reads a uvarint at b[at:].
func uvarintAt(b []byte, at int) (uint64, int, error) {
	if at < 0 || at >= len(b) {
		return 0, 0, fmt.Errorf("%w: read past the end", ErrFormat)
	}
	v, n := binary.Uvarint(b[at:])
	if n <= 0 {
		return 0, 0, fmt.Errorf("%w: truncated varint", ErrFormat)
	}
	return v, at + n, nil
}

// strAt reads a length-prefixed string at b[at:]. The result shares b's
// memory, so b must not change while the result is used.
func strAt(b []byte, at int) (string, int, error) {
	n, at, err := uvarintAt(b, at)
	if err != nil {
		return "", 0, err
	}
	if n > uint64(len(b)-at) {
		return "", 0, fmt.Errorf("%w: string of %d bytes past the end", ErrFormat, n)
	}
	if n == 0 {
		return "", at, nil
	}
	return unsafe.String(&b[at], int(n)), at + int(n), nil
}

// decodeTriple reads a group, key and row at b[at:], sharing b's memory.
func decodeTriple(b []byte, at int) (g uint16, key, row string, next int, err error) {
	v, at, err := uvarintAt(b, at)
	if err != nil {
		return 0, "", "", 0, err
	}
	if v > 0xFFFF {
		return 0, "", "", 0, fmt.Errorf("%w: key group %d", ErrFormat, v)
	}
	key, at, err = strAt(b, at)
	if err != nil {
		return 0, "", "", 0, err
	}
	row, at, err = strAt(b, at)
	if err != nil {
		return 0, "", "", 0, err
	}
	return uint16(v), key, row, at, nil
}

// decodeEntry reads a triple and its weight at b[at:], sharing b's memory.
func decodeEntry(b []byte, at int) (Entry, int, error) {
	g, key, row, at, err := decodeTriple(b, at)
	if err != nil {
		return Entry{}, 0, err
	}
	if at >= len(b) {
		return Entry{}, 0, fmt.Errorf("%w: missing weight", ErrFormat)
	}
	w, n := binary.Varint(b[at:])
	if n <= 0 {
		return Entry{}, 0, fmt.Errorf("%w: truncated weight", ErrFormat)
	}
	return Entry{Group: g, Key: key, Row: row, Weight: w}, at + n, nil
}

// hashGroupKey is FNV-1a 64 over a key group and a key: the hash the write
// buffer's chains use. It is not PartitionKey, which hashes a key alone
// and is the routing hash that phases 1 and 2 depend on; this one is
// in-process bookkeeping and may change without a format change.
func hashGroupKey(group uint16, key string) uint64 {
	const offset, prime = uint64(14695981039346656037), uint64(1099511628211)
	hash := (offset ^ uint64(group&0xff)) * prime
	hash = (hash ^ uint64(group>>8)) * prime
	for at := range len(key) {
		hash = (hash ^ uint64(key[at])) * prime
	}
	return hash
}
