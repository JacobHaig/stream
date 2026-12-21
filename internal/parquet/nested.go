package parquet

import (
	"encoding/binary"
	"fmt"
	"io"
	"math/bits"

	"github.com/uhstray-io/stream/row"
)

// Nested files: structs, lists and maps, for Delta checkpoints and
// table rows. Both use the same dialect: one row group, one data
// page per column, PLAIN values and RLE levels.
//
// A nested value is stored as Dremel shreds it: each leaf is a column,
// and two levels per value say where it sits. The definition level counts
// how many of the optional and repeated fields on the path are present,
// so a NULL anywhere on the path stops it there. The repetition level
// says at which repeated field on the path a new element starts; 0 starts
// a new record.

// Primitive is the type of a leaf of a nested schema.
type Primitive int

const (
	// Boolean is a BOOLEAN leaf; its values are bool.
	Boolean Primitive = iota + 1
	// Int32 is an INT32 leaf; its values are int32.
	Int32
	// Int64 is an INT64 leaf; its values are int64.
	Int64
	// String is a UTF-8 BYTE_ARRAY leaf; its values are string.
	String
	scalar // a row.Value with the same encoding as a flat column
)

type shape int

const (
	leafShape shape = iota
	structShape
	listShape
	mapShape
)

// Node is one field of a nested schema: a leaf, a struct, a list or a map.
// Every field is optional, as Spark writes a Delta checkpoint, except the
// key of a map, which Parquet requires.
type Node struct {
	Name      string
	primitive Primitive
	column    Column
	shape     shape
	children  []Node
}

// Leaf is a field of one primitive value.
func Leaf(name string, primitive Primitive) Node {
	return Node{Name: name, primitive: primitive, shape: leafShape}
}

// Struct is a field of named fields. Its value is a []any with one value
// per field, in order.
func Struct(name string, fields ...Node) Node {
	return Node{Name: name, shape: structShape, children: fields}
}

// List is a field of elements, in Parquet's three-level LIST form. Its
// value is a []any. The element's name is always "element".
func List(name string, element Node) Node {
	element.Name = "element"
	return Node{Name: name, shape: listShape, children: []Node{element}}
}

// Map is a field of key and value pairs, in Parquet's MAP form. Its value
// is a []KeyValue. The key must be a leaf and is never NULL.
func Map(name string, key, value Node) Node {
	key.Name, value.Name = "key", "value"
	return Node{Name: name, shape: mapShape, children: []Node{key, value}}
}

// KeyValue is one entry of a map value.
type KeyValue struct {
	Key, Value any
}

// schemaNode is a Node placed in the file's schema tree, with its levels.
type schemaNode struct {
	name       string
	primitive  Primitive
	column     Column
	shape      shape
	repetition int32
	definition int // definition level when this field is present
	repeat     int // repetition level of this field (repeated fields above it, and itself)
	children   []*schemaNode
	leaves     []int // the leaf columns under this node, in order
	path       []string
}

// Parquet repetition and converted types of groups.
const (
	required     int32 = 0
	repeated     int32 = 2
	convMap      int32 = 1
	convList     int32 = 3
	logicalMap         = 2
	logicalList        = 3
	logicalUTF8        = 1
	maxNestLevel       = 255 // a level is stored in one byte
)

// leafColumn is one leaf of the file and the values shredded into it.
type leafColumn struct {
	node        *schemaNode
	repetitions []byte
	definitions []byte
	values      []any
	scalars     []row.Value
	maxDef      int
	maxRep      int
}

type nestedFile struct {
	roots  []*schemaNode
	leaves []*leafColumn
}

func (file *nestedFile) place(node Node, repetition int32, parent *schemaNode) (*schemaNode, error) {
	placed := &schemaNode{name: node.Name, primitive: node.primitive, column: node.column, shape: node.shape, repetition: repetition}
	if parent != nil {
		placed.definition, placed.repeat = parent.definition, parent.repeat
		placed.path = append(append([]string(nil), parent.path...), node.Name)
	} else {
		placed.path = []string{node.Name}
	}
	if repetition != required {
		placed.definition++
	}
	if repetition == repeated {
		placed.repeat++
	}
	if placed.definition > maxNestLevel {
		return nil, fmt.Errorf("parquet: field %q is nested too deep", node.Name)
	}
	if node.Name == "" {
		return nil, fmt.Errorf("parquet: a field has no name")
	}
	switch node.shape {
	case leafShape:
		switch node.primitive {
		case scalar:
			if node.column.Name == "" || !writable(node.column.Kind) {
				return nil, fmt.Errorf("parquet: field %q has no scalar type", node.Name)
			}
		case Boolean, Int32, Int64, String:
		default:
			return nil, fmt.Errorf("parquet: field %q has no primitive type", node.Name)
		}
		placed.leaves = []int{len(file.leaves)}
		file.leaves = append(file.leaves, &leafColumn{node: placed, maxDef: placed.definition, maxRep: placed.repeat})
		return placed, nil
	case structShape:
		if len(node.children) == 0 {
			return nil, fmt.Errorf("parquet: struct %q has no fields", node.Name)
		}
		for _, child := range node.children {
			if err := file.addChild(placed, child, optional); err != nil {
				return nil, err
			}
		}
	case listShape:
		group := &schemaNode{name: "list", shape: structShape, repetition: repeated,
			definition: placed.definition + 1, repeat: placed.repeat + 1, path: append(append([]string(nil), placed.path...), "list")}
		if err := file.addChild(group, node.children[0], optional); err != nil {
			return nil, err
		}
		file.adopt(placed, group)
	case mapShape:
		if node.children[0].shape != leafShape {
			return nil, fmt.Errorf("parquet: the key of map %q is not a leaf", node.Name)
		}
		group := &schemaNode{name: "key_value", shape: structShape, repetition: repeated,
			definition: placed.definition + 1, repeat: placed.repeat + 1, path: append(append([]string(nil), placed.path...), "key_value")}
		if err := file.addChild(group, node.children[0], required); err != nil {
			return nil, err
		}
		if err := file.addChild(group, node.children[1], optional); err != nil {
			return nil, err
		}
		file.adopt(placed, group)
	}
	return placed, nil
}

func (file *nestedFile) addChild(parent *schemaNode, child Node, repetition int32) error {
	placed, err := file.place(child, repetition, parent)
	if err != nil {
		return err
	}
	file.adopt(parent, placed)
	return nil
}

func (file *nestedFile) adopt(parent, child *schemaNode) {
	parent.children = append(parent.children, child)
	parent.leaves = append(parent.leaves, child.leaves...)
}

// WriteNested writes records as a Parquet file with the nested schema
// fields. A record has one value per field, in order; nil is NULL. It
// returns the number of bytes written. Like Write, it builds the whole
// file in memory as one row group.
func WriteNested(writer io.Writer, fields []Node, records [][]any, codec Codec) (int64, error) {
	file, err := newNestedFile(fields)
	if err != nil {
		return 0, err
	}
	for index, record := range records {
		if len(record) != len(fields) {
			return 0, fmt.Errorf("parquet: record %d has %d values for %d fields", index, len(record), len(fields))
		}
		for position, root := range file.roots {
			if err := file.shred(root, record[position], 0); err != nil {
				return 0, fmt.Errorf("parquet: record %d: %w", index, err)
			}
		}
	}

	return file.write(writer, len(records), codec)
}

func newNestedFile(fields []Node) (*nestedFile, error) {
	if len(fields) == 0 {
		return nil, fmt.Errorf("parquet: no columns")
	}
	file := &nestedFile{}
	for _, field := range fields {
		placed, err := file.place(field, optional, nil)
		if err != nil {
			return nil, err
		}
		file.roots = append(file.roots, placed)
	}
	return file, nil
}

func (file *nestedFile) write(writer io.Writer, count int, codec Codec) (int64, error) {
	out := &countWriter{writer: writer}
	if _, err := out.Write([]byte("PAR1")); err != nil {
		return out.written, err
	}
	chunks := make([]nestedChunk, len(file.leaves))
	for index, leaf := range file.leaves {
		body, err := leaf.page()
		if err != nil {
			return out.written, err
		}
		stored, err := compress(body, codec)
		if err != nil {
			return out.written, err
		}
		header := pageHeader(len(leaf.definitions), len(body), len(stored))
		chunks[index] = nestedChunk{
			leaf:       leaf,
			offset:     out.written,
			values:     int64(len(leaf.definitions)),
			rawBytes:   int64(len(header) + len(body)),
			storedSize: int64(len(header) + len(stored)),
		}
		if _, err := out.Write(header); err != nil {
			return out.written, err
		}
		if _, err := out.Write(stored); err != nil {
			return out.written, err
		}
	}
	meta := file.metadata(chunks, int64(count), codec)
	if _, err := out.Write(meta); err != nil {
		return out.written, err
	}
	var tail [8]byte
	binary.LittleEndian.PutUint32(tail[:4], uint32(len(meta)))
	copy(tail[4:], "PAR1")
	_, err := out.Write(tail[:])
	return out.written, err
}

// shred adds value, the value of node, to the leaf columns. Its parent is
// present, and repetition is the repetition level of its first leaf value.
func (file *nestedFile) shred(node *schemaNode, value any, repetition int) error {
	if item, ok := value.(row.Value); ok {
		converted, err := node.rowValue(item)
		if err != nil {
			return err
		}
		value = converted
	}
	if value == nil {
		if node.repetition == required {
			return fmt.Errorf("field %q is required and NULL", node.name)
		}
		file.nulls(node, repetition, node.definition-1)
		return nil
	}
	switch node.shape {
	case leafShape:
		if node.primitive != scalar && !fits(node.primitive, value) {
			return fmt.Errorf("field %q holds a %T", node.name, value)
		}
		leaf := file.leaves[node.leaves[0]]
		leaf.add(repetition, node.definition, value)
	case structShape:
		values, ok := value.([]any)
		if !ok || len(values) != len(node.children) {
			return fmt.Errorf("struct %q needs %d values as a []any, not %T", node.name, len(node.children), value)
		}
		for index, child := range node.children {
			if err := file.shred(child, values[index], repetition); err != nil {
				return err
			}
		}
	case listShape:
		items, ok := value.([]any)
		if !ok {
			return fmt.Errorf("list %q needs a []any, not %T", node.name, value)
		}
		group := node.children[0]
		if len(items) == 0 {
			file.nulls(node, repetition, node.definition)
			return nil
		}
		for index, item := range items {
			if index > 0 {
				repetition = group.repeat
			}
			if err := file.shred(group.children[0], item, repetition); err != nil {
				return err
			}
		}
	case mapShape:
		entries, ok := value.([]KeyValue)
		if !ok {
			return fmt.Errorf("map %q needs a []KeyValue, not %T", node.name, value)
		}
		group := node.children[0]
		if len(entries) == 0 {
			file.nulls(node, repetition, node.definition)
			return nil
		}
		for index, entry := range entries {
			if index > 0 {
				repetition = group.repeat
			}
			if err := file.shred(group.children[0], entry.Key, repetition); err != nil {
				return err
			}
			if err := file.shred(group.children[1], entry.Value, repetition); err != nil {
				return err
			}
		}
	}
	return nil
}

// nulls adds one empty value to every leaf under node: present down to
// the definition level, absent from there on.
func (file *nestedFile) nulls(node *schemaNode, repetition, definition int) {
	for _, index := range node.leaves {
		file.leaves[index].add(repetition, definition, nil)
	}
}

func (leaf *leafColumn) add(repetition, definition int, value any) {
	leaf.repetitions = append(leaf.repetitions, byte(repetition))
	leaf.definitions = append(leaf.definitions, byte(definition))
	if item, ok := value.(row.Value); ok {
		leaf.scalars = append(leaf.scalars, item)
	} else if value != nil {
		leaf.values = append(leaf.values, value)
	}
}

func fits(primitive Primitive, value any) bool {
	switch value.(type) {
	case bool:
		return primitive == Boolean
	case int32:
		return primitive == Int32
	case int64:
		return primitive == Int64
	case string:
		return primitive == String
	}
	return false
}

// page builds the body of the leaf's data page: the repetition levels
// when a field on its path repeats, the definition levels, then the PLAIN
// values that are present.
func (leaf *leafColumn) page() ([]byte, error) {
	var body []byte
	if leaf.maxRep > 0 {
		levels := hybridLevels(leaf.repetitions, leaf.maxRep)
		body = binary.LittleEndian.AppendUint32(body, uint32(len(levels)))
		body = append(body, levels...)
	}
	levels := hybridLevels(leaf.definitions, leaf.maxDef)
	body = binary.LittleEndian.AppendUint32(body, uint32(len(levels)))
	body = append(body, levels...)
	switch leaf.node.primitive {
	case scalar:
		data, err := plain(leaf.node.column, leaf.scalars)
		if err != nil {
			return nil, fmt.Errorf("parquet: column %q: %w", leaf.node.name, err)
		}
		body = append(body, data...)
	case Boolean:
		packed := make([]byte, (len(leaf.values)+7)/8)
		for index, value := range leaf.values {
			if value.(bool) {
				packed[index/8] |= 1 << (index % 8)
			}
		}
		body = append(body, packed...)
	case Int32:
		for _, value := range leaf.values {
			body = binary.LittleEndian.AppendUint32(body, uint32(value.(int32)))
		}
	case Int64:
		for _, value := range leaf.values {
			body = binary.LittleEndian.AppendUint64(body, uint64(value.(int64)))
		}
	case String:
		for _, value := range leaf.values {
			text := value.(string)
			body = binary.LittleEndian.AppendUint32(body, uint32(len(text)))
			body = append(body, text...)
		}
	default:
		return nil, fmt.Errorf("parquet: leaf %q has no primitive type", leaf.node.name)
	}
	return body, nil
}

// hybridLevels encodes levels of up to maxLevel as RLE runs of the
// RLE/bit-packing hybrid. A run's value takes the bytes its bit width
// rounds up to, which for a level of at most 255 is one byte: the same
// encoding rleLevels writes for one-bit levels.
func hybridLevels(levels []byte, maxLevel int) []byte {
	if bits.Len(uint(maxLevel)) > 8 {
		panic("parquet: a level wider than one byte") // place refuses such schemas
	}
	return rleLevels(levels)
}

// nestedChunk is what the footer says about one leaf's column chunk.
type nestedChunk struct {
	leaf       *leafColumn
	offset     int64
	values     int64
	rawBytes   int64
	storedSize int64
}

func (node *schemaNode) physical() int32 {
	switch node.primitive {
	case scalar:
		typ, _, _ := physical(node.column)
		return typ
	case Boolean:
		return pBoolean
	case Int32:
		return pInt32
	case Int64:
		return pInt64
	}
	return pByteArray
}

// metadata is the FileMetaData footer of a nested file: the schema tree
// depth first, then one row group with a chunk per leaf.
func (file *nestedFile) metadata(chunks []nestedChunk, records int64, codec Codec) []byte {
	var encoder thrift
	encoder.i32(1, 1) // format version
	var elements []*schemaNode
	var walk func(node *schemaNode)
	walk = func(node *schemaNode) {
		elements = append(elements, node)
		for _, child := range node.children {
			walk(child)
		}
	}
	for _, root := range file.roots {
		walk(root)
	}
	encoder.list(2, tStruct, len(elements)+1)
	encoder.begin() // root schema element
	encoder.str(4, "stream")
	encoder.i32(5, int32(len(file.roots)))
	encoder.end()
	for _, node := range elements {
		if node.primitive == scalar {
			column := node.column
			column.Name = node.name
			scalarSchema(&encoder, column, node.repetition)
			continue
		}
		encoder.begin()
		if node.shape == leafShape {
			encoder.i32(1, node.physical())
		}
		encoder.i32(3, node.repetition)
		encoder.str(4, node.name)
		if node.shape != leafShape {
			encoder.i32(5, int32(len(node.children)))
		}
		switch {
		case node.shape == leafShape && node.primitive == String:
			encoder.i32(6, convUTF8)
			encoder.structField(10)
			encoder.structField(logicalUTF8)
			encoder.end()
			encoder.end()
		case node.shape == mapShape:
			encoder.i32(6, convMap)
			encoder.structField(10)
			encoder.structField(logicalMap)
			encoder.end()
			encoder.end()
		case node.shape == listShape:
			encoder.i32(6, convList)
			encoder.structField(10)
			encoder.structField(logicalList)
			encoder.end()
			encoder.end()
		}
		encoder.end()
	}
	encoder.i64(3, records)

	encoder.list(4, tStruct, 1) // row_groups
	encoder.begin()
	encoder.list(1, tStruct, len(chunks))
	var total, stored int64
	for _, columnChunk := range chunks {
		total += columnChunk.rawBytes
		stored += columnChunk.storedSize
		encoder.begin() // ColumnChunk
		encoder.i64(2, columnChunk.offset)
		encoder.structField(3) // meta_data
		encoder.i32(1, columnChunk.leaf.node.physical())
		encoder.list(2, tI32, 2) // encodings
		encoder.elemI32(encRLE)
		encoder.elemI32(encPlain)
		encoder.list(3, tBinary, len(columnChunk.leaf.node.path)) // path_in_schema
		for _, part := range columnChunk.leaf.node.path {
			encoder.elemStr(part)
		}
		encoder.i32(4, int32(codec))
		encoder.i64(5, columnChunk.values)
		encoder.i64(6, columnChunk.rawBytes)
		encoder.i64(7, columnChunk.storedSize)
		encoder.i64(9, columnChunk.offset) // data_page_offset
		encoder.end()                      // ColumnMetaData
		encoder.end()                      // ColumnChunk
	}
	encoder.i64(2, total)
	encoder.i64(3, records)
	encoder.i64(5, chunks[0].offset) // file_offset
	encoder.i64(6, stored)
	encoder.end() // RowGroup

	encoder.str(6, "stream")
	encoder.buf = append(encoder.buf, 0) // end of FileMetaData
	return encoder.buf
}
