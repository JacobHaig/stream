package delta

import (
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/uhstray-io/stream/row"
)

// kinds maps the Delta types this package reads to row kinds, besides
// decimal(p,s) and the nested types.
var kinds = map[string]row.Kind{
	"string": row.KindString, "boolean": row.KindBool, "binary": row.KindBytes,
	"byte": row.KindInt, "short": row.KindInt, "integer": row.KindInt, "long": row.KindInt,
	"float": row.KindFloat, "double": row.KindFloat,
	"date": row.KindDate, "timestamp": row.KindTimestamp,
}

// describe takes over a metaData action: the table's id, schema and
// partition columns.
func (snap *snapshot) describe(metadata *metadataAction) error {
	if metadata.TableID == "" {
		return errors.New("metaData: the table has no id")
	}
	if provider := metadata.Format.Provider; provider != "parquet" {
		return fmt.Errorf("metaData: data files in format %q are not supported", provider)
	}
	if mode := metadata.Configuration["delta.columnMapping.mode"]; mode != "" && mode != "none" {
		return fmt.Errorf("metaData: column mapping (mode %q) is not supported", mode)
	}
	observed, fields, err := parseSchema(metadata.SchemaString)
	if err != nil {
		return fmt.Errorf("metaData: %w", err)
	}
	for _, name := range metadata.PartitionColumns {
		position, found := observed.Index(name)
		if !found {
			return fmt.Errorf("metaData: partition column %q is not in the schema", name)
		}
		if observed.Column(position).Kind.Nested() {
			return fmt.Errorf("metaData: nested partition column %q is not supported", name)
		}
		if observed.Column(position).Kind == row.KindBytes {
			return fmt.Errorf("metaData: partition column %q is binary, which is not supported", name)
		}
	}
	snap.tableID, snap.partitions = metadata.TableID, metadata.PartitionColumns
	snap.fields = fields
	snap.schema = follow(snap.schema, observed)
	return nil
}

// row.Type has no nullability on its children. Keep Delta's constraints
// beside it for checking data, including elements and map values.
type deltaField struct {
	name     string
	typ      row.Type
	required bool
	children []deltaField
}

type schemaObject struct {
	Type   string
	Fields []struct {
		Name     string
		Type     json.RawMessage
		Nullable *bool
	}
	ElementType, KeyType, ValueType json.RawMessage
	ContainsNull, ValueContainsNull *bool
}

// As before, expose nullable columns to pipelines: Delta can drop a
// NOT NULL later. The constraints used to read a file follow the snapshot.
func parseSchema(text string) (*row.Schema, map[string]deltaField, error) {
	var parsed schemaObject
	if err := json.Unmarshal([]byte(text), &parsed); err != nil {
		return nil, nil, fmt.Errorf("schemaString: %w", err)
	}
	if parsed.Type != "struct" {
		return nil, nil, fmt.Errorf("schemaString: the top level is %q, not a struct", parsed.Type)
	}
	fields := make(map[string]deltaField, len(parsed.Fields))
	var columns []row.Column
	for _, field := range parsed.Fields {
		child, err := parseField(field.Name, field.Type, field.Nullable, 0)
		if err != nil {
			return nil, nil, err
		}
		fields[field.Name] = child
		columns = append(columns, row.Column{Name: field.Name, Nullable: true}.WithType(child.typ))
	}
	schema, err := row.NewSchema(columns...)
	return schema, fields, err
}

func parseField(name string, raw json.RawMessage, nullable *bool, depth int) (deltaField, error) {
	field := deltaField{name: name, required: nullable != nil && !*nullable}
	if depth >= row.MaxNestedDepth {
		return field, fmt.Errorf("column %q exceeds the maximum nesting depth of %d", name, row.MaxNestedDepth)
	}
	var scalar string
	if json.Unmarshal(raw, &scalar) == nil {
		column, err := deltaColumn(name, scalar)
		field.typ = column.Type()
		return field, err
	}
	var nested schemaObject
	if err := json.Unmarshal(raw, &nested); err != nil {
		return field, fmt.Errorf("column %q: %w", name, err)
	}
	switch nested.Type {
	case "struct":
		if len(nested.Fields) == 0 {
			return field, fmt.Errorf("column %q is a struct with no fields", name)
		}
		field.typ.Kind = row.KindStruct
		for _, part := range nested.Fields {
			child, err := parseField(part.Name, part.Type, part.Nullable, depth+1)
			if err != nil {
				return field, fmt.Errorf("column %q: %w", name, err)
			}
			field.children = append(field.children, child)
			field.typ.Fields = append(field.typ.Fields, row.FieldType{Name: part.Name, Type: child.typ})
		}
	case "array":
		child, err := parseField("element", nested.ElementType, nested.ContainsNull, depth+1)
		if err != nil {
			return field, fmt.Errorf("column %q: %w", name, err)
		}
		field.typ = row.Type{Kind: row.KindArray, Elem: &child.typ}
		field.children = []deltaField{child}
	case "map":
		var keyType string
		if json.Unmarshal(nested.KeyType, &keyType) != nil || keyType != "string" {
			return field, fmt.Errorf("column %q: a map key must be STRING, got %s", name, nested.KeyType)
		}
		key := deltaField{name: "key", required: true, typ: row.Type{Kind: row.KindString}}
		value, err := parseField("value", nested.ValueType, nested.ValueContainsNull, depth+1)
		if err != nil {
			return field, fmt.Errorf("column %q: %w", name, err)
		}
		field.typ = row.Type{Kind: row.KindMap, Key: &key.typ, Elem: &value.typ}
		field.children = []deltaField{key, value}
	default:
		return field, fmt.Errorf("column %q has unsupported type %q", name, nested.Type)
	}
	return field, nil
}

// deltaColumn returns the column of a Delta type that is not nested. A
// decimal is written decimal(p,s), as Spark names it.
func deltaColumn(name, typeName string) (row.Column, error) {
	if kind, known := kinds[typeName]; known {
		return row.Column{Name: name, Kind: kind, Nullable: true}, nil
	}
	if arguments, isDecimal := strings.CutPrefix(typeName, "decimal("); isDecimal {
		precisionText, scaleText, _ := strings.Cut(strings.TrimSuffix(arguments, ")"), ",")
		precision, precisionErr := strconv.Atoi(strings.TrimSpace(precisionText))
		scale, scaleErr := strconv.Atoi(strings.TrimSpace(scaleText))
		if !strings.HasSuffix(arguments, ")") || precisionErr != nil || scaleErr != nil ||
			precision < 1 || precision > row.MaxDecimalPrecision || scale < 0 || scale > precision {
			return row.Column{}, fmt.Errorf("column %q has type %s, which is not a decimal stream reads: "+
				"the precision must be 1 to %d and the scale 0 to the precision", name, typeName, row.MaxDecimalPrecision)
		}
		return row.Column{Name: name, Kind: row.KindDecimal, Precision: precision, Scale: scale, Nullable: true}, nil
	}
	return row.Column{}, fmt.Errorf("column %q has type %s, which is not supported", name, typeName)
}

// follow returns the schema that comes after previous when the table's
// columns become observed. Rows are read by position, so a column keeps the
// position it had, and a new one goes to the end even when Delta lists it
// first. A change that rows cannot follow (a dropped column, another type)
// starts over with observed, and the engine then asks for a full refresh.
func follow(previous, observed *row.Schema) *row.Schema {
	for _, name := range previous.Names() {
		if _, kept := observed.Index(name); !kept {
			return observed
		}
	}
	next, _, err := previous.Evolve(observed, row.AddNewColumns)
	if err != nil {
		return observed
	}
	return next
}

// partitionValues returns the values of the partition columns of a file, by
// position in the schema.
func (snap *snapshot) partitionValues(file dataFile) (map[int]row.Value, error) {
	values := make(map[int]row.Value, len(snap.partitions))
	for _, name := range snap.partitions {
		text, given := file.partitions[name]
		if !given {
			return nil, fmt.Errorf("the log gives no value for partition column %q", name)
		}
		position, _ := snap.schema.Index(name)
		value, err := partitionValue(snap.schema.Column(position), text)
		if err != nil {
			return nil, fmt.Errorf("partition column %q: %w", name, err)
		}
		values[position] = value
	}
	return values, nil
}

// partitionValue reads a partition value, which the log holds as text. NULL
// is written as null or as the empty string. A timestamp without a zone is
// taken as UTC.
func partitionValue(column row.Column, given *string) (row.Value, error) {
	if given == nil || *given == "" {
		return row.Null(), nil
	}
	text := *given
	switch column.Kind {
	case row.KindString:
		return row.String(text), nil
	case row.KindBool:
		if text == "true" || text == "false" {
			return row.Bool(text == "true"), nil
		}
	case row.KindInt:
		if number, err := strconv.ParseInt(text, 10, 64); err == nil {
			return row.Int(number), nil
		}
	case row.KindFloat:
		if number, err := strconv.ParseFloat(text, 64); err == nil {
			return row.Float(number), nil
		}
	case row.KindDecimal:
		if number, err := row.ParseDecimal(text, column.Precision, column.Scale); err == nil {
			return number, nil
		}
	case row.KindDate:
		if day, err := time.Parse(time.DateOnly, text); err == nil {
			return row.DateOf(day), nil
		}
	case row.KindTimestamp:
		for _, layout := range []string{time.DateTime, time.RFC3339} {
			if instant, err := time.Parse(layout, text); err == nil {
				return row.Timestamp(instant), nil
			}
		}
	}
	return row.Null(), fmt.Errorf("%q is not a %s", text, column.TypeName())
}

// isPartition reports whether the column's values come from the log.
func (snap *snapshot) isPartition(name string) bool { return slices.Contains(snap.partitions, name) }
