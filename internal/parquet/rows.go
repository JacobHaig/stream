package parquet

import (
	"fmt"
	"io"

	"github.com/uhstray-io/stream/row"
)

// writeNestedRows shreds one row at a time. A short row ends in NULLs,
// and an empty collection is present even when none of its leaves are.
func writeNestedRows(writer io.Writer, cols []Column, rows []row.Row, codec Codec) (int64, error) {
	fields := make([]Node, len(cols))
	for index, column := range cols {
		typ, err := column.Type()
		if err != nil {
			return 0, err
		}
		if !typ.Kind.Nested() && !writable(typ.Kind) {
			return 0, fmt.Errorf("parquet: column %q: cannot write kind %v", column.Name, typ.Kind)
		}
		fields[index] = rowNode(column.Name, typ)
	}
	file, err := newNestedFile(fields)
	if err != nil {
		return 0, err
	}
	for index, record := range rows {
		for position, root := range file.roots {
			if err := file.shred(root, record.Get(position), 0); err != nil {
				return 0, fmt.Errorf("parquet: record %d, column %q: %w", index, root.name, err)
			}
		}
	}
	return file.write(writer, len(rows), codec)
}

func rowNode(name string, typ row.Type) Node {
	switch typ.Kind {
	case row.KindStruct:
		fields := make([]Node, len(typ.Fields))
		for index, field := range typ.Fields {
			fields[index] = rowNode(field.Name, field.Type)
		}
		return Struct(name, fields...)
	case row.KindArray:
		return List(name, rowNode("element", *typ.Elem))
	case row.KindMap:
		return Map(name, rowNode("key", *typ.Key), rowNode("value", *typ.Elem))
	}
	return Node{Name: name, primitive: scalar, column: Column{Name: name, Kind: typ.Kind, Precision: typ.Precision, Scale: typ.Scale}}
}

// rowValue opens just this level of a row value in WriteNested's form.
// Children stay encoded until shred visits them. Check names as well as
// positions so a different struct cannot silently swap two fields.
func (node *schemaNode) rowValue(value row.Value) (any, error) {
	if value.IsNull() {
		return nil, nil
	}
	switch node.shape {
	case leafShape:
		if node.primitive == scalar && (value.Kind() == node.column.Kind || node.column.Kind == row.KindDecimal && value.Kind() == row.KindInt) {
			return value, nil
		}
	case structShape:
		if value.Kind() != row.KindStruct || value.Len() != len(node.children) {
			break
		}
		fields := make([]any, len(node.children))
		for index, child := range node.children {
			name, item := value.FieldAt(index)
			if name != child.name {
				return nil, fmt.Errorf("struct %q has field %q where %q was expected", node.name, name, child.name)
			}
			fields[index] = item
		}
		return fields, nil
	case listShape:
		if value.Kind() != row.KindArray {
			break
		}
		items := make([]any, value.Len())
		for index := range items {
			items[index] = value.Element(index)
		}
		return items, nil
	case mapShape:
		if value.Kind() != row.KindMap {
			break
		}
		entries := make([]KeyValue, value.Len())
		for index := range entries {
			entries[index].Key, entries[index].Value = value.EntryAt(index)
		}
		return entries, nil
	}
	return nil, fmt.Errorf("a %s value does not fit field %q", value.Kind(), node.name)
}
