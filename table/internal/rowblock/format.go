package rowblock

import (
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/uhstray-io/stream/row"
)

// Magic starts every version 2 data file. It begins with a NUL, so no
// reader can mistake it for JSON text such as the JSON Lines of version 1,
// whose first byte is always '{'.
const Magic = "\x00SRB"

// Extension ends the name of every version 2 data file. It is the magic
// in lower case, so a file's name says what its first bytes do, and
// either one leads to this package.
const Extension = ".srb"

// Version is the format version this package writes.
const Version = 2

// HeaderLen is the length of a file header: the magic and the version.
const HeaderLen = len(Magic) + 1

// BlockChanges is how many changes one block holds. A block is encoded
// and decoded as a unit, so this is the trade between the memory one
// block costs and how much a column coding has to work with.
const BlockChanges = 4096

// ErrFormat is returned, wrapped, for a file this package cannot read.
var ErrFormat = errors.New("rowblock: invalid data file")

// The weight modes.
const (
	weightsAllOne = 0
	weightsVarint = 1
)

// The kind modes of a column section.
const (
	kindsUniform  = 0
	kindsNullable = 1
	kindsMixed    = 2
)

// The integer modes.
const (
	intsPlain = 0
	intsDelta = 1
)

// The string modes.
const (
	textPlain = 0
	textDict  = 1
)

// AppendHeader appends a file header.
func AppendHeader(dst []byte) []byte {
	return append(append(dst, Magic...), Version)
}

// IsBlockFile reports whether a data file starts with the version 2
// header. A shorter prefix than HeaderLen is never one.
func IsBlockFile(prefix []byte) bool {
	return len(prefix) >= HeaderLen && string(prefix[:len(Magic)]) == Magic
}

// CheckHeader reads a file header and returns its version.
func CheckHeader(head []byte) (byte, error) {
	if !IsBlockFile(head) {
		return 0, fmt.Errorf("%w: bad magic", ErrFormat)
	}
	version := head[len(Magic)]
	if version != Version {
		return 0, fmt.Errorf("%w: version %d, want %d", ErrFormat, version, Version)
	}
	return version, nil
}

// zigzag maps a signed value onto an unsigned one that is small when the
// value is near zero.
func zigzag(value int64) uint64 { return uint64(value<<1) ^ uint64(value>>63) }

// unzigzag is the inverse of zigzag.
func unzigzag(bits uint64) int64 { return int64(bits>>1) ^ -int64(bits&1) }

// uvarintLen is how many bytes binary.AppendUvarint writes for value.
func uvarintLen(value uint64) int {
	length := 1
	for value >= 0x80 {
		value >>= 7
		length++
	}
	return length
}

// payloadKind groups the kinds that share a payload coding.
type payloadKind int

const (
	payloadNone payloadKind = iota
	payloadBool
	payloadInt
	payloadFloat
	payloadText
)

// kindPayload says how values of a kind are written.
func kindPayload(kind row.Kind) payloadKind {
	switch kind {
	case row.KindNull:
		return payloadNone
	case row.KindBool:
		return payloadBool
	case row.KindInt, row.KindTimestamp, row.KindDate:
		return payloadInt
	case row.KindFloat:
		return payloadFloat
	case row.KindString, row.KindBytes, row.KindDecimal, row.KindArray, row.KindStruct, row.KindMap:
		return payloadText
	}
	return payloadNone
}

// appendBits appends a bitmap of count bits, lowest bit of a byte first,
// taken from set.
func appendBits(dst []byte, count int, set func(index int) bool) []byte {
	start := len(dst)
	dst = append(dst, make([]byte, (count+7)/8)...)
	for index := range count {
		if set(index) {
			dst[start+index/8] |= 1 << (index % 8)
		}
	}
	return dst
}

// bitAt reads bit index of a bitmap written by appendBits.
func bitAt(bits []byte, index int) bool {
	return bits[index/8]&(1<<(index%8)) != 0
}

// reader walks a block body.
type reader struct {
	data   []byte
	cursor int
}

func (reading *reader) uvarint() (uint64, error) {
	value, used := binary.Uvarint(reading.data[reading.cursor:])
	if used <= 0 {
		return 0, fmt.Errorf("%w: truncated varint", ErrFormat)
	}
	reading.cursor += used
	return value, nil
}

func (reading *reader) byteValue() (byte, error) {
	if reading.cursor >= len(reading.data) {
		return 0, fmt.Errorf("%w: truncated", ErrFormat)
	}
	value := reading.data[reading.cursor]
	reading.cursor++
	return value, nil
}

// take returns the next n bytes of the body, which share its memory.
func (reading *reader) take(count int) ([]byte, error) {
	if count < 0 || count > len(reading.data)-reading.cursor {
		return nil, fmt.Errorf("%w: truncated: want %d bytes, %d left", ErrFormat, count, len(reading.data)-reading.cursor)
	}
	out := reading.data[reading.cursor : reading.cursor+count]
	reading.cursor += count
	return out, nil
}

// done reports that the whole body was read.
func (reading *reader) done() error {
	if reading.cursor != len(reading.data) {
		return fmt.Errorf("%w: %d bytes left over in the block", ErrFormat, len(reading.data)-reading.cursor)
	}
	return nil
}
