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

func columnNames(cols []parquet.Column) []string {
	names := make([]string, len(cols))
	for i, column := range cols {
		names[i] = column.Name
	}
	return names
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

// CheckSchema checks that a table with these column names can have a
// Delta copy with weights: CheckColumns, and in Column mode no column of
// the table named _weight.
func CheckSchema(names []string, weights Weights) error {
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

// schemaString is the Delta schema of the columns: a JSON struct type, as
// a string. Every column is nullable, as a Parquet column of the copy is.
func schemaString(cols []parquet.Column) string {
	type field struct {
		Name     string         `json:"name"`
		Type     string         `json:"type"`
		Nullable bool           `json:"nullable"`
		Metadata map[string]any `json:"metadata"`
	}
	fields := make([]field, len(cols))
	for i, column := range cols {
		fields[i] = field{Name: column.Name, Type: DeltaType(column.Kind, column.Precision, column.Scale), Nullable: true, Metadata: map[string]any{}}
	}
	encoded, err := json.Marshal(map[string]any{"type": "struct", "fields": fields})
	if err != nil {
		panic(err) // only plain values reach this
	}
	return string(encoded)
}

// DeltaType names a column's type in Delta's type system. The Parquet
// writer stores each kind in the form a reader of that Delta type
// expects:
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
// A column of NULLs only (KindNull) is a string column of NULLs. Nested
// values are JSON text in a stream table, so they are strings too.
func DeltaType(kind row.Kind, precision, scale int) string {
	switch kind {
	case row.KindDecimal:
		return fmt.Sprintf("decimal(%d,%d)", precision, scale)
	case row.KindBool:
		return "boolean"
	case row.KindInt:
		return "long"
	case row.KindFloat:
		return "double"
	case row.KindBytes:
		return "binary"
	case row.KindTimestamp:
		return "timestamp"
	case row.KindDate:
		return "date"
	}
	return "string" // KindString and KindNull
}
