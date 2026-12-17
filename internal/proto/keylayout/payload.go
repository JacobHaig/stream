package keylayout

import (
	"encoding/binary"
	"fmt"
	"strings"

	"github.com/uhstray-io/stream/row"
)

// KeyPayload returns the stored bytes of one column of a row, and false for
// NULL. The bytes are a part of the row: using them as a key in memory costs
// nothing, and keeps the whole row for as long as the key.
//
// It reads the encoding that package row documents. Only a prototype may:
// the engine would need this as a method of row.Row.
func KeyPayload(source row.Row, column int) (string, bool) {
	encoded := source.Encoding()
	if encoded == "" {
		return "", false
	}
	width := int(encoded[0])
	number := func(offset int) int {
		var wide [4]byte
		copy(wide[:], encoded[offset:offset+width])
		return int(binary.LittleEndian.Uint32(wide[:]))
	}
	columns := number(1)
	if column >= columns || row.Kind(encoded[1+width+column]) == row.KindNull {
		return "", false
	}
	ends := 1 + width + columns
	data, start := ends+columns*width, 0
	if column > 0 {
		start = number(ends + (column-1)*width)
	}
	return encoded[data+start : data+number(ends+column*width)], true
}

// setPayload sets column 0 of builder to the value of kind with the stored
// bytes payload.
func setPayload(builder *row.Builder, kind row.Kind, payload string) error {
	switch kind {
	case row.KindString:
		builder.SetString(0, payload)
		return nil
	case row.KindBytes:
		builder.Set(0, row.BytesString(payload))
		return nil
	}
	// Any other kind goes through a row of one column, whose check refuses
	// bytes that are not how the value is stored.
	if len(payload) > 8 {
		return fmt.Errorf("a %v of %d bytes", kind, len(payload))
	}
	var encoded strings.Builder
	encoded.Write([]byte{1, 1, byte(kind), byte(len(payload))})
	encoded.WriteString(payload)
	whole, err := row.FromEncoding(encoded.String())
	if err != nil {
		return err
	}
	builder.Set(0, whole.Get(0))
	return nil
}

// reader reads the parts of a state. After a read past the end, failed is
// set and every read gives zero.
type reader struct {
	text   string
	offset int
	failed bool
}

func (input *reader) take(size uint64) string {
	if input.failed || size > uint64(len(input.text)-input.offset) {
		input.failed = true
		return ""
	}
	part := input.text[input.offset : input.offset+int(size)]
	input.offset += int(size)
	return part
}

func (input *reader) octet() byte {
	if part := input.take(1); part != "" {
		return part[0]
	}
	return 0
}

func (input *reader) uvarint() uint64 {
	var value uint64
	for shift := uint(0); shift < 64; shift += 7 {
		part := input.octet()
		value |= uint64(part&0x7f) << shift
		if part < 0x80 {
			return value
		}
	}
	input.failed = true
	return 0
}

func (input *reader) varint() int64 {
	value := input.uvarint()
	return int64(value>>1) ^ -int64(value&1)
}

// count reads a number of things that take at least a byte each.
func (input *reader) count() int {
	value := input.uvarint()
	if value > uint64(len(input.text)-input.offset) {
		input.failed = true
		return 0
	}
	return int(value)
}

// sized reads one length and that many bytes.
func (input *reader) sized() string { return input.take(input.uvarint()) }
