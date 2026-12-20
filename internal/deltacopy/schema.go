package deltacopy

import (
	"encoding/json"
	"fmt"
	"strings"

	"github.com/uhstray-io/stream/internal/parquet"
	"github.com/uhstray-io/stream/row"
)

// columnsOf returns the columns of the copy of a table with schema: the
// table's columns, then _weight in Column mode.
func columnsOf(schema *row.Schema, weights Weights) []parquet.Column {
	cols := parquet.ColumnsOf(schema)
	if weights == Column {
		cols = append(cols, parquet.Column{Name: WeightColumn, Kind: row.KindInt})
	}
	return cols
}

// badNameCharacters are the characters Delta does not allow in a column
// name of a table without column mapping.
const badNameCharacters = " ,;{}()\n\t="

// CheckColumns checks that every column name can be a column of a Delta
// table without column mapping, and that no two names differ only in
// case, which Delta does not allow either. An unnamed expression in SQL
// is named by its text, such as sum(amount), so the error asks for a
// name with AS.
func CheckColumns(names []string) error {
	seen := map[string]string{}
	for _, name := range names {
		if name == "" {
			return fmt.Errorf("a column has no name, and a Delta copy needs one: name it with AS")
		}
		if index := strings.IndexAny(name, badNameCharacters); index >= 0 {
			return fmt.Errorf("column %q has %q in its name, which a Delta table does not allow (none of %q): name it with AS",
				name, name[index:index+1], badNameCharacters)
		}
		folded := strings.ToLower(name)
		if other, ok := seen[folded]; ok {
			return fmt.Errorf("columns %q and %q differ only in case, which a Delta table does not allow", other, name)
		}
		seen[folded] = name
	}
	return nil
}

// CheckSchema checks that a table with this schema can have a Delta copy
// with weights: CheckColumns on the names, in Column mode no column of
// the table named _weight, and a Delta type for the kind of each column.
func CheckSchema(schema *row.Schema, weights Weights) error {
	if err := checkNames(schema.Names(), weights); err != nil {
		return err
	}
	return checkKinds(parquet.ColumnsOf(schema))
}

func checkNames(names []string, weights Weights) error {
	if weights == Column {
		for _, name := range names {
			if strings.EqualFold(name, WeightColumn) {
				return fmt.Errorf("column %q is the column the copy keeps weights in (delta.copy.weights = 'column'): rename it, or use 'rows'", name)
			}
		}
		names = append(names, WeightColumn)
	}
	return CheckColumns(names)
}

// nestedNames names the nested kinds in an error.
var nestedNames = map[row.Kind]string{row.KindArray: "an ARRAY", row.KindStruct: "a STRUCT", row.KindMap: "a MAP"}

// checkKinds refuses a column of a kind the copy has no Delta type for.
// The copy never writes such a column as another type: a reader would
// read the wrong type and not know it. Arrays, structs and maps
// (ADR-0044) are refused until the Parquet writer writes nested columns.
func checkKinds(cols []parquet.Column) error {
	for _, column := range cols {
		if _, hasType := DeltaType(column.Kind, column.Precision, column.Scale); hasType {
			continue
		}
		switch column.Kind {
		case row.KindArray, row.KindStruct, row.KindMap:
			return fmt.Errorf("column %q is %s, and a Delta copy cannot hold arrays, structs or maps yet: write it as JSON text with to_json(%s), select its fields, or turn the copy off",
				column.Name, nestedNames[column.Kind], column.Name)
		}
		return fmt.Errorf("column %q is of type %s, which a Delta copy cannot hold: cast it to STRING, leave it out, or turn the copy off", column.Name, column.Kind)
	}
	return nil
}

// schemaString is the Delta schema of the columns: a JSON struct type, as
// a string. Every column is nullable, as a Parquet column of the copy is.
func schemaString(cols []parquet.Column) (string, error) {
	type field struct {
		Name     string         `json:"name"`
		Type     string         `json:"type"`
		Nullable bool           `json:"nullable"`
		Metadata map[string]any `json:"metadata"`
	}
	if err := checkKinds(cols); err != nil {
		return "", err
	}
	fields := make([]field, len(cols))
	for i, column := range cols {
		name, _ := DeltaType(column.Kind, column.Precision, column.Scale)
		fields[i] = field{Name: column.Name, Type: name, Nullable: true, Metadata: map[string]any{}}
	}
	encoded, err := json.Marshal(map[string]any{"type": "struct", "fields": fields})
	if err != nil {
		panic(err) // only plain values reach this
	}
	return string(encoded), nil
}

// DeltaType names a column's type in Delta's type system, and reports
// false for a kind that has none. The Parquet writer stores each kind in
// the form a reader of that Delta type expects:
//
//	BOOLEAN        boolean        BOOLEAN
//	BIGINT         long           INT64
//	DOUBLE         double         DOUBLE
//	STRING         string         BYTE_ARRAY, UTF8
//	BINARY         binary         BYTE_ARRAY
//	TIMESTAMP      timestamp      INT64, TIMESTAMP(MICROS, UTC)
//	DATE           date           INT32, DATE
//	DECIMAL(p, s)  decimal(p,s)   INT32 (p <= 9), INT64 (p <= 18) or FIXED_LEN_BYTE_ARRAY
//
// A column of NULLs only (KindNull) is a string column of NULLs.
func DeltaType(kind row.Kind, precision, scale int) (string, bool) {
	switch kind {
	case row.KindDecimal:
		return fmt.Sprintf("decimal(%d,%d)", precision, scale), true
	case row.KindBool:
		return "boolean", true
	case row.KindInt:
		return "long", true
	case row.KindFloat:
		return "double", true
	case row.KindBytes:
		return "binary", true
	case row.KindTimestamp:
		return "timestamp", true
	case row.KindDate:
		return "date", true
	case row.KindString, row.KindNull:
		return "string", true
	}
	return "", false
}
