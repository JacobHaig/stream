package parquet

import (
	"bytes"
	"compress/gzip"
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

// Leaf is a field of one primitive value. Its value is of the Go type
// its Primitive names, or a pointer to one (a *[]byte for a String too),
// which is read when the record is added: a caller that reuses one
// variable per field boxes nothing. A nil pointer is NULL.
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
	plain       []byte // the PLAIN values of an Int32, Int64 or String leaf
	flags       []bool // the values of a Boolean leaf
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
// returns the number of bytes written. It builds the whole file in
// memory as one row group; NestedWriter writes a file a row group at a
// time.
func WriteNested(writer io.Writer, fields []Node, records [][]any, codec Codec) (int64, error) {
	nested, err := NewNestedWriter(writer, fields, codec)
	if err != nil {
		return 0, err
	}
	for _, record := range records {
		if err := nested.Add(record); err != nil {
			return nested.out.written, err
		}
	}
	return nested.Close()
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

// NestedWriter writes a Parquet file with a nested schema one row group
// at a time, so that it holds the values of one row group, not of the
// file: Add shreds a record into the open row group, Flush writes the
// group out, and Close writes the last group and the footer. The footer
// keeps a few numbers per column of each group. The file is the one
// WriteNested writes when every record is in one group.
type NestedWriter struct {
	out    *countWriter
	file   *nestedFile
	codec  Codec
	rows   int64 // in the open row group
	total  int64
	groups []nestedGroup
	// Reused from one column chunk to the next.
	body       []byte
	compressed bytes.Buffer
	compressor *gzip.Writer
	failed     error
}

// nestedGroup is what the footer says about one written row group.
type nestedGroup struct {
	rows   int64
	chunks []nestedChunk
}

// NewNestedWriter starts a file with the nested schema fields on writer.
func NewNestedWriter(writer io.Writer, fields []Node, codec Codec) (*NestedWriter, error) {
	file, err := newNestedFile(fields)
	if err != nil {
		return nil, err
	}
	return file.writer(writer, codec), nil
}

func (file *nestedFile) writer(writer io.Writer, codec Codec) *NestedWriter {
	return &NestedWriter{out: &countWriter{writer: writer}, file: file, codec: codec}
}

// Add shreds one record into the open row group: one value per field, in
// order; nil is NULL. The writer keeps the values, not the record, so
// the caller may reuse the record's slices once Add returns.
func (nested *NestedWriter) Add(record []any) error {
	if nested.failed != nil {
		return nested.failed
	}
	if len(record) != len(nested.file.roots) {
		return fmt.Errorf("parquet: record %d has %d values for %d fields", nested.total, len(record), len(nested.file.roots))
	}
	for position, root := range nested.file.roots {
		if err := nested.file.shred(root, record[position], 0); err != nil {
			// Some leaves already hold this record's values.
			nested.failed = fmt.Errorf("parquet: record %d: %w", nested.total, err)
			return nested.failed
		}
	}
	nested.rows++
	nested.total++
	return nil
}

// GroupRows is how many records the open row group holds.
func (nested *NestedWriter) GroupRows() int64 { return nested.rows }

// Flush writes the open row group, if it holds a record.
func (nested *NestedWriter) Flush() error {
	if nested.failed != nil {
		return nested.failed
	}
	if nested.rows == 0 {
		return nil
	}
	if err := nested.flush(); err != nil {
		nested.failed = err
		return err
	}
	return nil
}

func (nested *NestedWriter) flush() error {
	if nested.out.written == 0 {
		if _, err := nested.out.Write([]byte("PAR1")); err != nil {
			return err
		}
	}
	group := nestedGroup{rows: nested.rows, chunks: make([]nestedChunk, len(nested.file.leaves))}
	for index, leaf := range nested.file.leaves {
		body, err := leaf.page(nested.body[:0])
		if err != nil {
			return err
		}
		nested.body = body
		stored, err := nested.compress(body)
		if err != nil {
			return err
		}
		header := pageHeader(len(leaf.definitions), len(body), len(stored))
		group.chunks[index] = nestedChunk{
			leaf:       leaf,
			offset:     nested.out.written,
			values:     int64(len(leaf.definitions)),
			rawBytes:   int64(len(header) + len(body)),
			storedSize: int64(len(header) + len(stored)),
		}
		if _, err := nested.out.Write(header); err != nil {
			return err
		}
		if _, err := nested.out.Write(stored); err != nil {
			return err
		}
		leaf.reset()
	}
	nested.groups = append(nested.groups, group)
	nested.rows = 0
	return nil
}

// compress is compress with one gzip writer for the whole file. A reset
// writer writes the bytes a new one does.
func (nested *NestedWriter) compress(body []byte) ([]byte, error) {
	if nested.codec != GZIP {
		return compress(body, nested.codec)
	}
	nested.compressed.Reset()
	if nested.compressor == nil {
		compressor, err := gzip.NewWriterLevel(&nested.compressed, gzip.BestSpeed)
		if err != nil {
			return nil, err
		}
		nested.compressor = compressor
	} else {
		nested.compressor.Reset(&nested.compressed)
	}
	if _, err := nested.compressor.Write(body); err != nil {
		return nil, err
	}
	if err := nested.compressor.Close(); err != nil {
		return nil, err
	}
	return nested.compressed.Bytes(), nil
}

// Close writes the open row group and the footer, and returns the size
// of the file. A file with no record has one empty row group.
func (nested *NestedWriter) Close() (int64, error) {
	if nested.failed != nil {
		return nested.out.written, nested.failed
	}
	if nested.rows > 0 || len(nested.groups) == 0 {
		if err := nested.flush(); err != nil {
			nested.failed = err
			return nested.out.written, err
		}
	}
	nested.failed = fmt.Errorf("parquet: the file is closed")
	meta := nested.file.metadata(nested.groups, nested.total, nested.codec)
	if _, err := nested.out.Write(meta); err != nil {
		return nested.out.written, err
	}
	var tail [8]byte
	binary.LittleEndian.PutUint32(tail[:4], uint32(len(meta)))
	copy(tail[4:], "PAR1")
	_, err := nested.out.Write(tail[:])
	return nested.out.written, err
}

// write writes the records already shredded into the file's leaves as
// one row group.
func (file *nestedFile) write(writer io.Writer, count int, codec Codec) (int64, error) {
	nested := file.writer(writer, codec)
	nested.rows, nested.total = int64(count), int64(count)
	return nested.Close()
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
	if isNull(value) {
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

// add adds one value to the leaf. A primitive value is encoded at once,
// so the leaf keeps bytes, not the value.
func (leaf *leafColumn) add(repetition, definition int, value any) {
	leaf.repetitions = append(leaf.repetitions, byte(repetition))
	leaf.definitions = append(leaf.definitions, byte(definition))
	switch item := value.(type) {
	case nil:
	case row.Value:
		leaf.scalars = append(leaf.scalars, item)
	case bool:
		leaf.flags = append(leaf.flags, item)
	case *bool:
		leaf.flags = append(leaf.flags, *item)
	case int32:
		leaf.plain = binary.LittleEndian.AppendUint32(leaf.plain, uint32(item))
	case *int32:
		leaf.plain = binary.LittleEndian.AppendUint32(leaf.plain, uint32(*item))
	case int64:
		leaf.plain = binary.LittleEndian.AppendUint64(leaf.plain, uint64(item))
	case *int64:
		leaf.plain = binary.LittleEndian.AppendUint64(leaf.plain, uint64(*item))
	case string:
		leaf.plain = append(binary.LittleEndian.AppendUint32(leaf.plain, uint32(len(item))), item...)
	case *string:
		leaf.plain = append(binary.LittleEndian.AppendUint32(leaf.plain, uint32(len(*item))), *item...)
	case *[]byte:
		leaf.plain = append(binary.LittleEndian.AppendUint32(leaf.plain, uint32(len(*item))), *item...)
	}
}

// reset empties the leaf for the next row group, and drops what its
// values refer to.
func (leaf *leafColumn) reset() {
	leaf.repetitions = leaf.repetitions[:0]
	leaf.definitions = leaf.definitions[:0]
	leaf.plain = leaf.plain[:0]
	leaf.flags = leaf.flags[:0]
	clear(leaf.scalars)
	leaf.scalars = leaf.scalars[:0]
}

// fits reports whether value is a value of a leaf of primitive: its Go
// type, or a pointer to it, read when the value is added. A String leaf
// also takes a *[]byte.
func fits(primitive Primitive, value any) bool {
	switch value.(type) {
	case bool, *bool:
		return primitive == Boolean
	case int32, *int32:
		return primitive == Int32
	case int64, *int64:
		return primitive == Int64
	case string, *string, *[]byte:
		return primitive == String
	}
	return false
}

// isNull reports whether value is NULL: nil, or a nil pointer to a
// primitive value.
func isNull(value any) bool {
	switch item := value.(type) {
	case nil:
		return true
	case *bool:
		return item == nil
	case *int32:
		return item == nil
	case *int64:
		return item == nil
	case *string:
		return item == nil
	case *[]byte:
		return item == nil
	}
	return false
}

// page appends the body of the leaf's data page to body: the repetition
// levels when a field on its path repeats, the definition levels, then
// the PLAIN values that are present.
func (leaf *leafColumn) page(body []byte) ([]byte, error) {
	if leaf.maxRep > 0 {
		body = appendLevels(body, leaf.repetitions, leaf.maxRep)
	}
	body = appendLevels(body, leaf.definitions, leaf.maxDef)
	switch leaf.node.primitive {
	case scalar:
		data, err := plain(leaf.node.column, leaf.scalars)
		if err != nil {
			return nil, fmt.Errorf("parquet: column %q: %w", leaf.node.name, err)
		}
		body = append(body, data...)
	case Boolean:
		start := len(body)
		body = append(body, make([]byte, (len(leaf.flags)+7)/8)...)
		for index, flag := range leaf.flags {
			if flag {
				body[start+index/8] |= 1 << (index % 8)
			}
		}
	case Int32, Int64, String:
		body = append(body, leaf.plain...)
	default:
		return nil, fmt.Errorf("parquet: leaf %q has no primitive type", leaf.node.name)
	}
	return body, nil
}

// appendLevels appends levels of up to maxLevel, as appendHybridLevels
// encodes them, after their length.
func appendLevels(body, levels []byte, maxLevel int) []byte {
	start := len(body)
	body = append(body, 0, 0, 0, 0)
	body = appendHybridLevels(body, levels, maxLevel)
	binary.LittleEndian.PutUint32(body[start:], uint32(len(body)-start-4))
	return body
}

// appendHybridLevels appends levels of up to maxLevel as RLE runs of the
// RLE/bit-packing hybrid. A run's value takes the bytes its bit width
// rounds up to, which for a level of at most 255 is one byte: the same
// encoding rleLevels writes for one-bit levels.
func appendHybridLevels(out, levels []byte, maxLevel int) []byte {
	if bits.Len(uint(maxLevel)) > 8 {
		panic("parquet: a level wider than one byte") // place refuses such schemas
	}
	return appendRLELevels(out, levels)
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
// depth first, then each row group with a chunk per leaf.
func (file *nestedFile) metadata(groups []nestedGroup, records int64, codec Codec) []byte {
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

	encoder.list(4, tStruct, len(groups)) // row_groups
	for _, group := range groups {
		encoder.begin()
		encoder.list(1, tStruct, len(group.chunks))
		var total, stored int64
		for _, columnChunk := range group.chunks {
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
		encoder.i64(3, group.rows)
		encoder.i64(5, group.chunks[0].offset) // file_offset
		encoder.i64(6, stored)
		encoder.end() // RowGroup
	}

	encoder.str(6, "stream")
	encoder.buf = append(encoder.buf, 0) // end of FileMetaData
	return encoder.buf
}
