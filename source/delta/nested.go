package delta

import (
	"errors"
	"fmt"

	"github.com/parquet-go/parquet-go"
	"github.com/parquet-go/parquet-go/format"
	"github.com/uhstray-io/stream/row"
)

// A decoder matches one Delta field to its Parquet leaves. Definition
// levels count optional and repeated ancestors, including the field itself.
// Repetition levels count just repeated groups.
type decoder struct {
	field      deltaField
	definition int
	repetition int // for the entries of a list or map
	leaves     []int
	children   []decoder
	convert    func(parquet.Value) (row.Value, error)
}

func matchField(field deltaField, stored *parquet.Column) (decoder, error) {
	node := decoder{field: field}
	if stored == nil {
		if field.required {
			return node, errors.New("required field missing from the file")
		}
		return node, nil // added after this file was written
	}
	if stored.Repeated() {
		return node, errors.New("unexpected repeated field")
	}
	node.definition = stored.MaxDefinitionLevel()
	if stored.Leaf() {
		node.leaves = []int{stored.Index()}
		convert, err := converter(row.Column{Name: field.name}.WithType(field.typ), stored.Type())
		node.convert = convert
		return node, err
	}
	columns := stored.Columns()
	var logical format.LogicalTypeValue
	if annotation := stored.Type().LogicalType(); annotation != nil {
		logical = annotation.Value
	}
	switch field.typ.Kind {
	case row.KindStruct:
		if logical != nil {
			return node, errors.New("expected a struct in the file")
		}
	case row.KindArray, row.KindMap:
		_, list := logical.(*format.ListType)
		_, mapping := logical.(*format.MapType)
		if (field.typ.Kind == row.KindArray && !list) || (field.typ.Kind == row.KindMap && !mapping) ||
			len(columns) != 1 || !columns[0].Repeated() || len(columns[0].Columns()) != len(field.children) {
			return node, fmt.Errorf("expected a standard Parquet %s in the file", field.typ.Kind)
		}
		node.repetition = columns[0].MaxRepetitionLevel()
		columns = columns[0].Columns()
		if mapping && !columns[0].Required() {
			return node, errors.New("map keys must be required strings")
		}
	default:
		return node, fmt.Errorf("is nested in the file but the table expects %s", field.typ)
	}
	for index, child := range field.children {
		var storedChild *parquet.Column
		if field.typ.Kind == row.KindStruct {
			storedChild = findColumn(columns, child.name)
		} else {
			storedChild = columns[index]
		}
		part, err := matchField(child, storedChild)
		if err != nil {
			return node, fmt.Errorf("field %q: %w", child.name, err)
		}
		node.children = append(node.children, part)
		node.leaves = append(node.leaves, part.leaves...)
	}
	if len(node.leaves) == 0 {
		return node, errors.New("no matching fields in the file")
	}
	return node, nil
}

// read consumes one occurrence from each leaf below this field. A NULL
// group or an empty collection has one placeholder in every leaf. A
// nonempty collection continues while the next repetition level names
// this collection, not one of its parents.
func (node *decoder) read(values [][]parquet.Value, repetition int) (row.Value, error) {
	if len(node.leaves) == 0 {
		return row.Null(), nil
	}
	first := node.leaves[0]
	if len(values[first]) == 0 {
		return row.Null(), errors.New("missing Parquet value")
	}
	level := values[first][0].DefinitionLevel()
	missing := level < node.definition
	empty := node.repetition != 0 && level == node.definition
	present := node.definition
	if node.repetition != 0 {
		present++ // one more level for an entry of the repeated group
	}
	for _, leaf := range node.leaves {
		cells := values[leaf]
		if len(cells) == 0 || cells[0].RepetitionLevel() != repetition {
			return row.Null(), errors.New("inconsistent Parquet repetition levels")
		}
		if missing || empty {
			if cells[0].DefinitionLevel() != level || !cells[0].IsNull() {
				return row.Null(), errors.New("inconsistent Parquet definition levels")
			}
			values[leaf] = cells[1:]
		} else if cells[0].DefinitionLevel() < present {
			return row.Null(), errors.New("inconsistent Parquet definition levels")
		}
	}
	if missing || (len(node.children) == 0 && node.convert == nil) {
		if !missing {
			values[first] = values[first][1:]
		}
		if node.field.required {
			return row.Null(), fmt.Errorf("required field %q is NULL", node.field.name)
		}
		return row.Null(), nil
	}
	switch node.field.typ.Kind {
	case row.KindStruct:
		fields := make([]row.Field, len(node.children))
		for index := range node.children {
			child := &node.children[index]
			value, err := child.read(values, repetition)
			if err != nil {
				return row.Null(), err
			}
			fields[index] = row.Field{Name: child.field.name, Value: value}
		}
		return row.Struct(fields...), nil
	case row.KindArray, row.KindMap:
		var keys, items []row.Value
		for !empty {
			if node.field.typ.Kind == row.KindMap {
				key, err := node.children[0].read(values, repetition)
				if err != nil {
					return row.Null(), err
				}
				keys = append(keys, key)
			}
			item, err := node.children[len(node.children)-1].read(values, repetition)
			if err != nil {
				return row.Null(), err
			}
			items = append(items, item)
			repetition = node.repetition
			if len(values[first]) == 0 || values[first][0].RepetitionLevel() != repetition {
				break
			}
		}
		if node.field.typ.Kind == row.KindMap {
			return row.Map(keys, items), nil
		}
		return row.Array(items...), nil
	default:
		cell := values[first][0]
		values[first] = values[first][1:]
		if cell.IsNull() {
			return row.Null(), errors.New("unexpected NULL at full definition level")
		}
		return node.convert(cell)
	}
}
