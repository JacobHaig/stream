package rowblock

import (
	"encoding/binary"
	"fmt"
	"hash/maphash"
	"math"

	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/zset"
)

// An Encoder writes blocks. It keeps the buffers one block needs, so
// after the first block it allocates nothing per change. It is not safe
// for concurrent use: give each goroutine its own.
type Encoder struct {
	columns []encodeColumn
	// Text columns are written one at a time, so they share one dictionary.
	slots   []int // zero for empty, otherwise one plus the dictionary position
	dict    []string
	indices []byte // dictionary positions, already encoded as varints
}

// encodeColumn holds one column of a block while it is being written.
type encodeColumn struct {
	kinds  []row.Kind
	ints   []int64  // Int, Timestamp, Date and Bool values, by change
	floats []uint64 // Float bits, by change
	texts  []string // String and Bytes payloads, by change
}

// AppendBlock appends the body of one block of changes to dst, without
// its length prefix, and returns it. Weights of 0 must already be gone;
// AppendBlock reports one rather than dropping it, because a caller that
// counts changes would then disagree with the file.
func (encoder *Encoder) AppendBlock(dst []byte, changes zset.Batch[row.Row]) ([]byte, error) {
	if len(changes) == 0 {
		return dst, fmt.Errorf("rowblock: an empty block")
	}
	width := 0
	for _, change := range changes {
		if change.Weight == 0 {
			return dst, fmt.Errorf("rowblock: a change of weight 0")
		}
		width = max(width, change.Row.Len())
	}
	encoder.load(changes, width)

	dst = binary.AppendUvarint(dst, uint64(len(changes)))
	dst = binary.AppendUvarint(dst, uint64(width))
	dst = encoder.appendWeights(dst, changes)
	for position := range width {
		dst = encoder.appendColumn(dst, &encoder.columns[position], len(changes))
	}
	return dst, nil
}

// load transposes the changes into one group of values per column.
func (encoder *Encoder) load(changes zset.Batch[row.Row], width int) {
	for len(encoder.columns) < width {
		encoder.columns = append(encoder.columns, encodeColumn{})
	}
	for position := range width {
		column := &encoder.columns[position]
		column.kinds = resize(column.kinds, len(changes))
		column.ints = resize(column.ints, len(changes))
		column.floats = resize(column.floats, len(changes))
		column.texts = resize(column.texts, len(changes))
		clear(column.kinds)
	}
	for index, change := range changes {
		for position, value := range change.Row.All() {
			column := &encoder.columns[position]
			kind := value.Kind()
			column.kinds[index] = kind
			switch kindPayload(kind) {
			case payloadBool:
				if value.Bool() {
					column.ints[index] = 1
				} else {
					column.ints[index] = 0
				}
			case payloadInt:
				column.ints[index] = intOf(value)
			case payloadFloat:
				column.floats[index] = floatBits(value)
			case payloadText:
				column.texts[index] = textOf(value)
			}
		}
	}
}

// textOf is the bytes a value of a text-like kind is written as: a decimal,
// an array, a struct or a map is written as its payload in an encoded row.
func textOf(value row.Value) string {
	if value.Kind() == row.KindDecimal {
		return string(value.AppendDecimalPayload(nil))
	}
	if value.Kind().Nested() {
		return value.NestedPayload()
	}
	return value.Str()
}

// intOf is the integer a value of an integer-like kind holds.
func intOf(value row.Value) int64 {
	switch value.Kind() {
	case row.KindTimestamp:
		return value.Micros()
	case row.KindDate:
		return value.Days()
	default:
		return value.Int()
	}
}

// floatBits is the canonical bit pattern of a Float value. row.Value
// stores it canonically already, so the round trip through float64 is
// exact, NaN included.
func floatBits(value row.Value) uint64 {
	return math.Float64bits(value.Float())
}

// resize returns a slice of exactly n elements, reusing the capacity.
func resize[Element any](slice []Element, count int) []Element {
	if cap(slice) >= count {
		return slice[:count]
	}
	return make([]Element, count)
}

// appendWeights writes the weight section.
func (encoder *Encoder) appendWeights(dst []byte, changes zset.Batch[row.Row]) []byte {
	allOne := true
	for _, change := range changes {
		if change.Weight != 1 {
			allOne = false
			break
		}
	}
	if allOne {
		return append(dst, weightsAllOne)
	}
	dst = append(dst, weightsVarint)
	for _, change := range changes {
		dst = binary.AppendUvarint(dst, zigzag(change.Weight))
	}
	return dst
}

// appendColumn writes one column section.
func (encoder *Encoder) appendColumn(dst []byte, column *encodeColumn, count int) []byte {
	only, nulls, mixed := surveyKinds(column.kinds)
	switch {
	case mixed:
		dst = append(dst, kindsMixed)
		for _, kind := range column.kinds {
			dst = append(dst, byte(kind))
		}
		return encoder.appendMixedPayload(dst, column)
	case nulls:
		dst = append(dst, kindsNullable, byte(only))
		dst = appendBits(dst, count, func(index int) bool { return column.kinds[index] != row.KindNull })
	default:
		dst = append(dst, kindsUniform, byte(only))
	}
	return encoder.appendPayload(dst, column, only, nulls)
}

// surveyKinds reports the one non-NULL kind of a column, whether any
// value is NULL, and whether more than one non-NULL kind appears.
func surveyKinds(kinds []row.Kind) (only row.Kind, nulls, mixed bool) {
	only = row.KindNull
	for _, kind := range kinds {
		if kind == row.KindNull {
			nulls = true
			continue
		}
		if only == row.KindNull {
			only = kind
			continue
		}
		if kind != only {
			return only, nulls, true
		}
	}
	return only, nulls, false
}

// appendPayload writes the values of a column that all share one kind,
// in change order, skipping the NULLs.
func (encoder *Encoder) appendPayload(dst []byte, column *encodeColumn, kind row.Kind, nulls bool) []byte {
	switch kindPayload(kind) {
	case payloadNone:
		return dst
	case payloadBool:
		present := 0
		for index, each := range column.kinds {
			if each != row.KindNull {
				column.ints[present] = column.ints[index]
				present++
			}
		}
		return appendBits(dst, present, func(index int) bool { return column.ints[index] != 0 })
	case payloadInt:
		if !nulls {
			return appendInts(dst, column.ints)
		}
		present := column.ints[:0]
		for index, each := range column.kinds {
			if each != row.KindNull {
				present = append(present, column.ints[index])
			}
		}
		return appendInts(dst, present)
	case payloadFloat:
		for index, each := range column.kinds {
			if each != row.KindNull {
				dst = binary.LittleEndian.AppendUint64(dst, column.floats[index])
			}
		}
		return dst
	default:
		if !nulls {
			return encoder.appendTexts(dst, column.texts)
		}
		present := column.texts[:0]
		for index, each := range column.kinds {
			if each != row.KindNull {
				present = append(present, column.texts[index])
			}
		}
		return encoder.appendTexts(dst, present)
	}
}

// appendInts writes an integer group in whichever of the two modes is
// smaller, plain winning a tie.
func appendInts(dst []byte, values []int64) []byte {
	plainSize, deltaSize := 0, 0
	previous := int64(0)
	for index, value := range values {
		plainSize += uvarintLen(zigzag(value))
		if index == 0 {
			deltaSize += uvarintLen(zigzag(value))
		} else {
			deltaSize += uvarintLen(zigzag(int64(uint64(value) - uint64(previous))))
		}
		previous = value
	}
	if plainSize <= deltaSize {
		dst = append(dst, intsPlain)
		for _, value := range values {
			dst = binary.AppendUvarint(dst, zigzag(value))
		}
		return dst
	}
	dst = append(dst, intsDelta)
	previous = 0
	for index, value := range values {
		if index == 0 {
			dst = binary.AppendUvarint(dst, zigzag(value))
		} else {
			dst = binary.AppendUvarint(dst, zigzag(int64(uint64(value)-uint64(previous))))
		}
		previous = value
	}
	return dst
}

// appendTexts compares the exact sizes, including every index. Repeats
// can come late in a block, so a sample cannot decide the coding.
func (encoder *Encoder) appendTexts(dst []byte, values []string) []byte {
	// Keep the table at most half full. The seed changes the probe order
	// only. Dictionary positions always follow the first occurrence.
	size := 1
	for size < 2*len(values) {
		size *= 2
	}
	encoder.slots = resize(encoder.slots, size)
	clear(encoder.slots)
	encoder.dict = resize(encoder.dict, len(values))
	encoder.indices = resize(encoder.indices, 2*len(values)) // two bytes cover BlockChanges
	slots, dict, indices := encoder.slots, encoder.dict[:0], encoder.indices[:0]
	seed := maphash.MakeSeed()
	mask := size - 1
	plainSize, dictSize := 0, 0
	for _, value := range values {
		length := uvarintLen(uint64(len(value))) + len(value)
		plainSize += length
		slot := int(maphash.String(seed, value)) & mask
		for slots[slot] != 0 && dict[slots[slot]-1] != value {
			slot = (slot + 1) & mask
		}
		if slots[slot] == 0 {
			dict = append(dict, value)
			slots[slot] = len(dict)
			dictSize += length
		}
		indices = binary.AppendUvarint(indices, uint64(slots[slot]-1))
	}
	dictSize += uvarintLen(uint64(len(dict))) + len(indices)
	if plainSize <= dictSize {
		dst = append(dst, textPlain)
		for _, value := range values {
			dst = binary.AppendUvarint(dst, uint64(len(value)))
			dst = append(dst, value...)
		}
		return dst
	}
	dst = append(dst, textDict)
	dst = binary.AppendUvarint(dst, uint64(len(dict)))
	for _, entry := range dict {
		dst = binary.AppendUvarint(dst, uint64(len(entry)))
		dst = append(dst, entry...)
	}
	return append(dst, indices...)
}

// appendMixedPayload writes a column whose values are of more than one
// kind: each value on its own, in change order.
func (encoder *Encoder) appendMixedPayload(dst []byte, column *encodeColumn) []byte {
	for index, kind := range column.kinds {
		switch kindPayload(kind) {
		case payloadBool:
			dst = append(dst, byte(column.ints[index]))
		case payloadInt:
			dst = binary.AppendUvarint(dst, zigzag(column.ints[index]))
		case payloadFloat:
			dst = binary.LittleEndian.AppendUint64(dst, column.floats[index])
		case payloadText:
			dst = binary.AppendUvarint(dst, uint64(len(column.texts[index])))
			dst = append(dst, column.texts[index]...)
		}
	}
	return dst
}
