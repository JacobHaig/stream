package rowblock

import (
	"fmt"
	"math"
	"slices"
	"unsafe"

	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/zset"
)

// A Decoder reads blocks. It keeps the buffers one block needs, so after
// the first block it allocates one row per change and nothing else. It
// is not safe for concurrent use: give each goroutine its own.
type Decoder struct {
	columns []decodeColumn
	weights []int64
	builder row.Builder
}

// span points at a stretch of the block body.
type span struct {
	start, length int32
}

// decodeColumn holds one column of a block while it is being read.
type decodeColumn struct {
	kind  row.Kind   // the kind of every value, or KindNull when mixed
	kinds []row.Kind // per change, when mixed
	ints  []int64    // Int, Timestamp, Date and Bool values, by change
	texts []span     // String and Bytes payloads, by change
}

// AppendBlock decodes one block body, which must stay unchanged while it
// runs, and appends its changes to into. The rows it builds copy what
// they need, so into outlives the body.
func (decoder *Decoder) AppendBlock(body []byte, into zset.Batch[row.Row]) (zset.Batch[row.Row], error) {
	reading := &reader{data: body}
	changes, err := reading.uvarint()
	if err != nil {
		return into, err
	}
	// A writer never puts more than BlockChanges in a block, so a larger
	// count is corrupt and must not be allocated. A change can take no
	// bytes at all (an empty row with weight 1), so the body length is
	// not a bound here; a column section always takes at least one, so
	// below it is.
	if changes == 0 || changes > BlockChanges {
		return into, fmt.Errorf("%w: %d changes in a block, the most is %d", ErrFormat, changes, BlockChanges)
	}
	count := int(changes)
	width, err := reading.uvarint()
	if err != nil {
		return into, err
	}
	if width > uint64(len(body)) {
		return into, fmt.Errorf("%w: %d columns in a %d byte block", ErrFormat, width, len(body))
	}
	columns := int(width)
	if err := decoder.readWeights(reading, count); err != nil {
		return into, err
	}
	for len(decoder.columns) < columns {
		decoder.columns = append(decoder.columns, decodeColumn{})
	}
	for position := range columns {
		if err := decoder.readColumn(reading, &decoder.columns[position], count); err != nil {
			return into, fmt.Errorf("column %d: %w", position, err)
		}
	}
	if err := reading.done(); err != nil {
		return into, err
	}
	return decoder.build(body, into, count, columns)
}

// readWeights reads the weight section.
func (decoder *Decoder) readWeights(reading *reader, count int) error {
	mode, err := reading.byteValue()
	if err != nil {
		return err
	}
	decoder.weights = resize(decoder.weights, count)
	switch mode {
	case weightsAllOne:
		for index := range decoder.weights {
			decoder.weights[index] = 1
		}
		return nil
	case weightsVarint:
		for index := range decoder.weights {
			bits, err := reading.uvarint()
			if err != nil {
				return err
			}
			if decoder.weights[index] = unzigzag(bits); decoder.weights[index] == 0 {
				// A table never stores a change of weight 0, so one here
				// means the bytes are not what a writer wrote.
				return fmt.Errorf("%w: a change of weight 0", ErrFormat)
			}
		}
		return nil
	}
	return fmt.Errorf("%w: weight mode %d", ErrFormat, mode)
}

// readColumn reads one column section.
func (decoder *Decoder) readColumn(reading *reader, column *decodeColumn, count int) error {
	mode, err := reading.byteValue()
	if err != nil {
		return err
	}
	column.kinds = resize(column.kinds, count)
	switch mode {
	case kindsUniform:
		kind, err := reading.byteValue()
		if err != nil {
			return err
		}
		column.kind = row.Kind(kind)
		for index := range column.kinds {
			column.kinds[index] = column.kind
		}
	case kindsNullable:
		kind, err := reading.byteValue()
		if err != nil {
			return err
		}
		column.kind = row.Kind(kind)
		bits, err := reading.take((count + 7) / 8)
		if err != nil {
			return err
		}
		for index := range column.kinds {
			column.kinds[index] = row.KindNull
			if bitAt(bits, index) {
				column.kinds[index] = column.kind
			}
		}
	case kindsMixed:
		column.kind = row.KindNull
		kinds, err := reading.take(count)
		if err != nil {
			return err
		}
		for index, kind := range kinds {
			column.kinds[index] = row.Kind(kind)
		}
		return decoder.readMixedPayload(reading, column)
	default:
		return fmt.Errorf("%w: kind mode %d", ErrFormat, mode)
	}
	if !column.kind.Valid() {
		return fmt.Errorf("%w: kind %d", ErrFormat, column.kind)
	}
	return decoder.readPayload(reading, column, count)
}

// present is how many values of a column are not NULL.
func present(kinds []row.Kind) int {
	count := 0
	for _, kind := range kinds {
		if kind != row.KindNull {
			count++
		}
	}
	return count
}

// readPayload reads the values of a column that all share one kind.
func (decoder *Decoder) readPayload(reading *reader, column *decodeColumn, count int) error {
	column.ints = resize(column.ints, count)
	column.texts = resize(column.texts, count)
	switch kindPayload(column.kind) {
	case payloadNone:
		return nil
	case payloadBool:
		bits, err := reading.take((present(column.kinds) + 7) / 8)
		if err != nil {
			return err
		}
		seen := 0
		for index, kind := range column.kinds {
			if kind == row.KindNull {
				continue
			}
			column.ints[index] = 0
			if bitAt(bits, seen) {
				column.ints[index] = 1
			}
			seen++
		}
		return nil
	case payloadInt:
		return decoder.readInts(reading, column)
	case payloadFloat:
		values, err := reading.take(8 * present(column.kinds))
		if err != nil {
			return err
		}
		seen := 0
		for index, kind := range column.kinds {
			if kind == row.KindNull {
				continue
			}
			column.ints[index] = int64(leUint64(values[seen:]))
			seen += 8
		}
		return nil
	default:
		return decoder.readTexts(reading, column)
	}
}

// leUint64 reads a little-endian uint64.
func leUint64(data []byte) uint64 {
	return uint64(data[0]) | uint64(data[1])<<8 | uint64(data[2])<<16 | uint64(data[3])<<24 |
		uint64(data[4])<<32 | uint64(data[5])<<40 | uint64(data[6])<<48 | uint64(data[7])<<56
}

// readInts reads an integer group in either mode.
func (decoder *Decoder) readInts(reading *reader, column *decodeColumn) error {
	mode, err := reading.byteValue()
	if err != nil {
		return err
	}
	if mode != intsPlain && mode != intsDelta {
		return fmt.Errorf("%w: integer mode %d", ErrFormat, mode)
	}
	previous := int64(0)
	first := true
	for index, kind := range column.kinds {
		if kind == row.KindNull {
			continue
		}
		bits, err := reading.uvarint()
		if err != nil {
			return err
		}
		value := unzigzag(bits)
		if mode == intsDelta && !first {
			value = int64(uint64(previous) + uint64(value))
		}
		column.ints[index] = value
		previous = value
		first = false
	}
	return nil
}

// readTexts reads a string or bytes group in either mode.
func (decoder *Decoder) readTexts(reading *reader, column *decodeColumn) error {
	mode, err := reading.byteValue()
	if err != nil {
		return err
	}
	switch mode {
	case textPlain:
		for index, kind := range column.kinds {
			if kind == row.KindNull {
				continue
			}
			text, err := decoder.readSpan(reading)
			if err != nil {
				return err
			}
			column.texts[index] = text
		}
		return nil
	case textDict:
		entries, err := reading.uvarint()
		if err != nil {
			return err
		}
		if entries > uint64(len(reading.data)) {
			return fmt.Errorf("%w: a dictionary of %d entries", ErrFormat, entries)
		}
		dict := make([]span, entries)
		for place := range dict {
			if dict[place], err = decoder.readSpan(reading); err != nil {
				return err
			}
		}
		for index, kind := range column.kinds {
			if kind == row.KindNull {
				continue
			}
			place, err := reading.uvarint()
			if err != nil {
				return err
			}
			if place >= entries {
				return fmt.Errorf("%w: dictionary index %d of %d", ErrFormat, place, entries)
			}
			column.texts[index] = dict[place]
		}
		return nil
	}
	return fmt.Errorf("%w: string mode %d", ErrFormat, mode)
}

// readSpan reads a length-prefixed stretch of bytes and returns where it
// is in the block body.
func (decoder *Decoder) readSpan(reading *reader) (span, error) {
	length, err := reading.uvarint()
	if err != nil {
		return span{}, err
	}
	start := reading.cursor
	if _, err := reading.take(int(length)); err != nil {
		return span{}, err
	}
	return span{start: int32(start), length: int32(length)}, nil
}

// readMixedPayload reads a column whose values are of more than one kind.
func (decoder *Decoder) readMixedPayload(reading *reader, column *decodeColumn) error {
	column.ints = resize(column.ints, len(column.kinds))
	column.texts = resize(column.texts, len(column.kinds))
	for index, kind := range column.kinds {
		if !kind.Valid() {
			return fmt.Errorf("%w: kind %d", ErrFormat, kind)
		}
		switch kindPayload(kind) {
		case payloadBool:
			value, err := reading.byteValue()
			if err != nil {
				return err
			}
			column.ints[index] = int64(value)
		case payloadInt:
			bits, err := reading.uvarint()
			if err != nil {
				return err
			}
			column.ints[index] = unzigzag(bits)
		case payloadFloat:
			value, err := reading.take(8)
			if err != nil {
				return err
			}
			column.ints[index] = int64(leUint64(value))
		case payloadText:
			text, err := decoder.readSpan(reading)
			if err != nil {
				return err
			}
			column.texts[index] = text
		}
	}
	return nil
}

// build turns the columns back into rows, in change order.
func (decoder *Decoder) build(body []byte, into zset.Batch[row.Row], count, columns int) (zset.Batch[row.Row], error) {
	into = slices.Grow(into, count)
	for index := range count {
		for position := range columns {
			column := &decoder.columns[position]
			kind := column.kinds[index]
			switch kind {
			case row.KindNull:
				continue
			case row.KindBool:
				decoder.builder.SetBool(position, column.ints[index] != 0)
			case row.KindInt:
				decoder.builder.SetInt(position, column.ints[index])
			case row.KindTimestamp:
				decoder.builder.Set(position, row.TimestampMicros(column.ints[index]))
			case row.KindDate:
				decoder.builder.Set(position, row.Date(column.ints[index]))
			case row.KindFloat:
				decoder.builder.SetFloat(position, math.Float64frombits(uint64(column.ints[index])))
			case row.KindString:
				text := column.texts[index]
				decoder.builder.SetStringBytes(position, body[text.start:text.start+text.length])
			case row.KindBytes:
				text := column.texts[index]
				decoder.builder.SetBytes(position, body[text.start:text.start+text.length])
			case row.KindDecimal:
				text := column.texts[index]
				payload := body[text.start : text.start+text.length]
				// The builder copies the value, so it may share the body.
				value, err := row.DecimalFromPayload(unsafe.String(unsafe.SliceData(payload), len(payload)))
				if err != nil {
					return into, fmt.Errorf("%w: %w", ErrFormat, err)
				}
				decoder.builder.Set(position, value)
			case row.KindArray, row.KindStruct, row.KindMap:
				text := column.texts[index]
				payload := body[text.start : text.start+text.length]
				// The builder copies the value, so it may share the body.
				value, err := row.NestedFromPayload(kind, unsafe.String(unsafe.SliceData(payload), len(payload)))
				if err != nil {
					return into, fmt.Errorf("%w: %w", ErrFormat, err)
				}
				decoder.builder.Set(position, value)
			default:
				return into, fmt.Errorf("%w: kind %d", ErrFormat, kind)
			}
		}
		into = append(into, zset.Change[row.Row]{Row: decoder.builder.Row(), Weight: decoder.weights[index]})
	}
	return into, nil
}
