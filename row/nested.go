package row

import (
	"encoding/binary"
	"encoding/json/jsontext"
	"errors"
	"fmt"
	"slices"
	"strings"
)

// The payload of an array, a struct or a map, in a Value and in an encoded
// row, is a count as a minimal unsigned varint and then an encoded row
// (see Row) of its items:
//
//	Array   count = the number of elements; items = the elements
//	Struct  count = the number of fields; items = name 0, value 0, name 1,
//	        value 1, ..., where each name is a String
//	Map     count = the number of entries; items = key 0, value 0, key 1,
//	        value 1, ..., with the keys in ascending order (Compare), never
//	        NULL and never repeated
//
// The encoded row drops trailing NULLs as every row does, so the count says
// how many items there are. Every choice is forced, so equal values have
// equal payloads and == stays value equality (ADR-0044).

// MaxNestedDepth is how deep values may be nested in one another: a row
// holding an array of structs is two deep.
const MaxNestedDepth = 64

// maxNestedCount bounds the count of a nested value, so that a damaged
// payload cannot claim billions of NULL elements.
const maxNestedCount = 1 << 31

// Nested reports whether k is an array, struct or map kind.
func (kind Kind) Nested() bool { return kind == KindArray || kind == KindStruct || kind == KindMap }

// Field is one field of a struct value: a name and a value.
type Field struct {
	Name  string
	Value Value
}

// NestedBuilder reuses scratch space for arrays, structs and maps. Each
// result owns its payload. The zero value is ready for use. Like Builder,
// a NestedBuilder is for use by one goroutine at a time.
type NestedBuilder struct {
	items Builder
	order []int
}

// Array returns an Array value holding the elements, in order.
func Array(elements ...Value) Value {
	var builder NestedBuilder
	return builder.Array(elements...)
}

// Array is like Array and reuses the builder's scratch space.
func (builder *NestedBuilder) Array(elements ...Value) Value {
	builder.items.Reset()
	for _, element := range elements {
		builder.items.Append(element)
	}
	return builder.value(KindArray, len(elements))
}

// Struct returns a Struct value holding the fields, in order. It panics
// when a name is empty or repeated.
func Struct(fields ...Field) Value {
	var builder NestedBuilder
	return builder.Struct(fields...)
}

// Struct is like Struct and reuses the builder's scratch space.
func (builder *NestedBuilder) Struct(fields ...Field) Value {
	builder.items.Reset()
	for index, field := range fields {
		if field.Name == "" {
			panic("row: a struct field has no name")
		}
		for _, earlier := range fields[:index] {
			if earlier.Name == field.Name {
				panic("row: struct field " + field.Name + " is repeated")
			}
		}
		builder.items.Append(String(field.Name))
		builder.items.Append(field.Value)
	}
	return builder.value(KindStruct, len(fields))
}

// Map returns a Map value of the entries keys[i] to values[i], sorted by
// key. It panics when the lengths differ, or when a key is NULL or the
// same as another key (Compare).
func Map(keys, values []Value) Value {
	var builder NestedBuilder
	return builder.Map(keys, values)
}

// Map is like Map and reuses the builder's scratch space.
func (builder *NestedBuilder) Map(keys, values []Value) Value {
	builder.items.Reset()
	if len(keys) != len(values) {
		panic("row: Map needs as many values as keys")
	}
	builder.order = slices.Grow(builder.order[:0], len(keys))[:len(keys)]
	order := builder.order
	for index := range order {
		if keys[index].IsNull() {
			panic("row: a map key is NULL")
		}
		order[index] = index
	}
	slices.SortFunc(order, func(left, right int) int { return Compare(keys[left], keys[right]) })
	for place, index := range order {
		if place > 0 && Compare(keys[order[place-1]], keys[index]) == 0 {
			panic("row: map key " + keys[index].String() + " is repeated")
		}
		builder.items.Append(keys[index])
		builder.items.Append(values[index])
	}
	return builder.value(KindMap, len(keys))
}

func (builder *NestedBuilder) value(kind Kind, count int) Value {
	var prefix [binary.MaxVarintLen64]byte
	size := binary.PutUvarint(prefix[:], uint64(count))
	return Value{kind: kind, s: builder.items.encode(nil, prefix[:size])}
}

// parts splits a nested payload into its count and its items. The payload
// is canonical: it was checked when it was read or built.
func parts(payload string) (int, Row) {
	count, size := uvarint(payload)
	return int(count), Row{enc: payload[size:]}
}

// uvarint reads an unsigned varint at the start of text.
func uvarint(text string) (uint64, int) {
	var value uint64
	for index := 0; index < len(text) && index < binary.MaxVarintLen64; index++ {
		next := text[index]
		value |= uint64(next&0x7f) << (7 * index)
		if next < 0x80 {
			return value, index + 1
		}
	}
	return 0, 0
}

func (value Value) mustBeNested(kind Kind) {
	if value.kind != kind {
		panic("row: " + kind.String() + " accessor called on " + value.kind.String() + " value")
	}
}

// Len returns the number of elements of an Array, of fields of a Struct or
// of entries of a Map. It panics for other kinds.
func (value Value) Len() int {
	if !value.kind.Nested() {
		panic("row: Len called on " + value.kind.String() + " value")
	}
	count, _ := parts(value.s)
	return count
}

// Element returns element index of an Array, from 0. It panics for other kinds
// and for index out of range.
func (value Value) Element(index int) Value {
	value.mustBeNested(KindArray)
	count, items := parts(value.s)
	if index < 0 || index >= count {
		panic(fmt.Sprintf("row: element %d of an array of %d", index, count))
	}
	return items.Get(index)
}

// FieldAt returns the name and the value of field index of a Struct. It panics
// for other kinds and for index out of range.
func (value Value) FieldAt(index int) (string, Value) {
	value.mustBeNested(KindStruct)
	count, items := parts(value.s)
	if index < 0 || index >= count {
		panic(fmt.Sprintf("row: field %d of a struct of %d", index, count))
	}
	return items.Get(2 * index).s, items.Get(2*index + 1)
}

// Field returns the value of the field of a Struct with exactly this name,
// and false when it has none. It panics for other kinds.
func (value Value) Field(name string) (Value, bool) {
	value.mustBeNested(KindStruct)
	count, items := parts(value.s)
	for index := range count {
		if items.Get(2*index).s == name {
			return items.Get(2*index + 1), true
		}
	}
	return Value{}, false
}

// EntryAt returns entry index of a Map, in key order. It panics for other kinds
// and for index out of range.
func (nested Value) EntryAt(index int) (key, value Value) {
	nested.mustBeNested(KindMap)
	count, items := parts(nested.s)
	if index < 0 || index >= count {
		panic(fmt.Sprintf("row: entry %d of a map of %d", index, count))
	}
	return items.Get(2 * index), items.Get(2*index + 1)
}

// Lookup returns the value of a Map for key, and false when the map has no
// entry whose key Compare finds equal to it. It panics for other kinds.
func (value Value) Lookup(key Value) (Value, bool) {
	value.mustBeNested(KindMap)
	count, items := parts(value.s)
	low, high := 0, count
	for low < high {
		middle := (low + high) / 2
		switch order := Compare(items.Get(2*middle), key); {
		case order == 0:
			return items.Get(2*middle + 1), true
		case order < 0:
			low = middle + 1
		default:
			high = middle
		}
	}
	return Value{}, false
}

// NestedPayload returns the bytes an Array, Struct or Map value is stored
// as in an encoded row, without a copy. It panics for other kinds.
func (value Value) NestedPayload() string {
	if !value.kind.Nested() {
		panic("row: NestedPayload called on " + value.kind.String() + " value")
	}
	return value.s
}

// NestedFromPayload returns the value of a nested kind stored as payload,
// which NestedPayload gave. It checks that the payload is canonical. The
// value shares memory with payload.
func NestedFromPayload(kind Kind, payload string) (Value, error) {
	if !kind.Nested() {
		return Value{}, fmt.Errorf("%w: kind %s is not nested", ErrEncoding, kind)
	}
	if err := checkNested(kind, payload, 1); err != nil {
		return Value{}, fmt.Errorf("%w: %v", ErrEncoding, err)
	}
	return Value{kind: kind, s: payload}, nil
}

// checkNested reports why a payload of a nested kind is not canonical, or
// nil. depth is how deep the value is: 1 for a column of a row.
func checkNested(kind Kind, payload string, depth int) error {
	if depth > MaxNestedDepth {
		return fmt.Errorf("values are nested more than %d deep", MaxNestedDepth)
	}
	count, size := uvarint(payload)
	if size == 0 || size != len(binary.AppendUvarint(nil, count)) {
		return errors.New("bad count")
	}
	if count > maxNestedCount {
		return fmt.Errorf("count %d is too large", count)
	}
	items, err := fromEncoding(payload[size:], depth)
	if err != nil {
		return err
	}
	stored := items.Len()
	if kind == KindArray {
		if uint64(stored) > count {
			return fmt.Errorf("%d elements stored for a count of %d", stored, count)
		}
		return nil
	}
	if pairs := int(count); stored > 2*pairs || (pairs > 0 && stored < 2*pairs-1) {
		return fmt.Errorf("%d items stored for %d entries", stored, count)
	}
	for index := range int(count) {
		name := items.Get(2 * index)
		if kind == KindStruct {
			if name.kind != KindString || name.s == "" {
				return fmt.Errorf("field %d has no name", index)
			}
			for earlier := range index {
				if items.Get(2*earlier).s == name.s {
					return fmt.Errorf("field %s is repeated", name.s)
				}
			}
			continue
		}
		if name.IsNull() {
			return fmt.Errorf("key %d is NULL", index)
		}
		if index > 0 && Compare(items.Get(2*index-2), name) >= 0 {
			return fmt.Errorf("key %d is out of order", index)
		}
	}
	return nil
}

// compareNested compares two values of the same nested kind (see Compare).
func compareNested(left, right Value) int {
	leftCount, leftItems := parts(left.s)
	rightCount, rightItems := parts(right.s)
	shared := min(leftCount, rightCount)
	switch left.kind {
	case KindArray:
		for index := range shared {
			if order := Compare(leftItems.Get(index), rightItems.Get(index)); order != 0 {
				return order
			}
		}
		return cmpI(int64(leftCount), int64(rightCount))
	case KindStruct:
		for index := range shared {
			if order := Compare(leftItems.Get(2*index+1), rightItems.Get(2*index+1)); order != 0 {
				return order
			}
		}
		if order := cmpI(int64(leftCount), int64(rightCount)); order != 0 {
			return order
		}
		// Equal values under other names: order by the names, so that
		// Compare is 0 only for == structs.
		for index := range shared {
			if order := strings.Compare(leftItems.Get(2*index).s, rightItems.Get(2*index).s); order != 0 {
				return order
			}
		}
		return 0
	}
	for index := range 2 * shared {
		if order := Compare(leftItems.Get(index), rightItems.Get(index)); order != 0 {
			return order
		}
	}
	return cmpI(int64(leftCount), int64(rightCount))
}

// appendNestedJSON appends an array as a JSON array, and a struct or a map
// as a JSON object, its parts as AppendJSON writes them.
func appendNestedJSON(dst []byte, value Value) []byte {
	count, items := parts(value.s)
	if value.kind == KindArray {
		dst = append(dst, '[')
		for index := range count {
			if index > 0 {
				dst = append(dst, ',')
			}
			dst = items.Get(index).AppendJSON(dst)
		}
		return append(dst, ']')
	}
	dst = append(dst, '{')
	for index := range count {
		if index > 0 {
			dst = append(dst, ',')
		}
		key := items.Get(2 * index)
		if key.kind == KindString {
			dst, _ = jsontext.AppendQuote(dst, key.s)
		} else {
			dst, _ = jsontext.AppendQuote(dst, key.String())
		}
		dst = append(dst, ':')
		dst = items.Get(2*index + 1).AppendJSON(dst)
	}
	return append(dst, '}')
}
