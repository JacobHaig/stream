package delta_test

import (
	"path/filepath"
	"testing"

	"github.com/uhstray-io/stream/internal/proto/deltamirror"
	"github.com/uhstray-io/stream/internal/proto/parquet"
	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/source/delta"
	"github.com/uhstray-io/stream/table"
	"github.com/uhstray-io/stream/zset"
)

// The Delta copy writes a decimal column as Delta's decimal(p,s), in the
// Parquet layout Spark uses for its precision, and this reader takes it
// back exactly: the same values, the same types.
func TestDecimalsRoundTripThroughTheDeltaCopy(t *testing.T) {
	schema := row.MustSchema(
		row.Column{Name: "id", Kind: row.KindInt},
		row.Column{Name: "price", Kind: row.KindDecimal, Precision: 9, Scale: 2, Nullable: true},
		row.Column{Name: "ledger", Kind: row.KindDecimal, Precision: 18, Scale: 4, Nullable: true},
		row.Column{Name: "huge", Kind: row.KindDecimal, Precision: 38, Scale: 10, Nullable: true},
		row.Column{Name: "odd", Kind: row.KindDecimal, Precision: 21, Scale: 0, Nullable: true},
	)
	parse := func(text string, precision, scale int) row.Value {
		value, err := row.ParseDecimal(text, precision, scale)
		if err != nil {
			t.Fatal(err)
		}
		return value
	}
	lines := [][4]string{
		{"12.50", "-0.0001", "1234567890123456789012345678.0123456789", "-999999999999999999999"},
		{"-9999999.99", "99999999999999.9999", "-9999999999999999999999999999.9999999999", "1"},
		{"0.00", "0.0000", "0.0000000001", "0"},
	}
	var changes zset.Batch[row.Row]
	for index, line := range lines {
		changes = append(changes, zset.Change[row.Row]{Row: row.Make(row.Int(int64(index)),
			parse(line[0], 9, 2), parse(line[1], 18, 4), parse(line[2], 38, 10), parse(line[3], 21, 0)), Weight: 1})
	}
	changes = append(changes, zset.Change[row.Row]{Row: row.Make(row.Int(9), row.Null(), row.Null(), row.Null(), row.Null()), Weight: 1})
	folder := t.TempDir()
	location := filepath.Join(folder, "table")
	writer, err := table.OpenWriter(t.Context(), location, table.WriterID{Pipeline: "money", Table: "ledger"})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := writer.CommitRows(t.Context(), 1, schema, changes); err != nil {
		t.Fatal(err)
	}
	copied := filepath.Join(folder, "copy")
	if _, err := deltamirror.Mirror(t.Context(), location, copied, deltamirror.Explode, parquet.None); err != nil {
		t.Fatal(err)
	}
	src, err := delta.New("ledger", copied, nil)
	if err != nil {
		t.Fatal(err)
	}
	read, err := src.Schema(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	for index, column := range schema.Columns() {
		if got := read.Column(index); !got.SameType(column) || got.Name != column.Name {
			t.Errorf("column %d reads as %s %s, want %s %s", index, got.Name, got.TypeName(), column.Name, column.TypeName())
		}
	}
	latest, err := src.Latest(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}
	batch, err := src.Read(t.Context(), nil, latest)
	if err != nil {
		t.Fatal(err)
	}
	want := map[row.Row]int64{}
	for _, change := range changes {
		want[change.Row] += change.Weight
	}
	got := map[row.Row]int64{}
	for _, change := range batch.Rows {
		got[change.Row] += change.Weight
	}
	if len(got) != len(want) {
		t.Fatalf("read %d rows, want %d: %v", len(got), len(want), batch.Rows)
	}
	for line, weight := range want {
		if got[line] != weight {
			t.Errorf("row %v: weight %d, want %d", line, got[line], weight)
		}
	}
}
