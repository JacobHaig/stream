package delta_test

import (
	"context"
	"maps"
	"math"
	"path/filepath"
	"testing"
	"time"

	"github.com/uhstray-io/stream/internal/dataflow"
	"github.com/uhstray-io/stream/internal/deltacopy"
	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/source/delta"
	"github.com/uhstray-io/stream/table"
	"github.com/uhstray-io/stream/zset"
)

// copyPair is a stream table and its Delta copy, written as the engine
// writes them: the table's commit of an epoch, then the copy's.
type copyPair struct {
	test     *testing.T
	location string
	copied   string
	writer   *table.Writer
	sink     *deltacopy.Sink
}

func newCopyPair(t *testing.T, writerID table.WriterID, weights deltacopy.Weights, fileRows int) *copyPair {
	t.Helper()
	folder := t.TempDir()
	location := filepath.Join(folder, "table")
	writer, err := table.OpenWriter(t.Context(), location, writerID)
	if err != nil {
		t.Fatal(err)
	}
	copied := deltacopy.Beside(location)
	sink := deltacopy.New(deltacopy.Config{Table: location, Writer: writerID, Location: copied, Weights: weights, FileRows: fileRows})
	return &copyPair{test: t, location: location, copied: copied, writer: writer, sink: sink}
}

func (pair *copyPair) commit(epoch uint64, schema *row.Schema, changes zset.Batch[row.Row]) {
	pair.test.Helper()
	if _, _, err := pair.writer.CommitRows(pair.test.Context(), epoch, schema, changes); err != nil {
		pair.test.Fatal(err)
	}
	if err := pair.sink.Commit(pair.test.Context(), epoch, dataflow.RowBatch{Schema: schema, Rows: changes}); err != nil {
		pair.test.Fatal(err)
	}
}

// check reads the table and the copy and fails unless they hold the same
// rows, each as often.
func (pair *copyPair) check(when string) {
	pair.test.Helper()
	snapshot, err := table.Read(pair.test.Context(), pair.location)
	if err != nil {
		pair.test.Fatal(err)
	}
	want := map[row.Row]int64{}
	for _, change := range snapshot.Rows {
		want[padded(change.Row, snapshot.Schema.Len())] += change.Weight
	}
	if got := copyContents(pair.test, pair.copied); !maps.Equal(got, want) {
		pair.test.Fatalf("%s: the copy holds\n %v\nand the table\n %v", when, got, want)
	}
	read := copySchema(pair.test, pair.copied)
	for index, column := range snapshot.Schema.Columns() {
		got := read.Column(index)
		if got.Name != column.Name || (column.Kind != row.KindNull && !got.SameType(column)) {
			pair.test.Errorf("%s: column %d reads as %s %s, want %s %s", when, index, got.Name, got.TypeName(), column.Name, column.TypeName())
		}
	}
}

// padded fills a row written under an older, narrower schema with NULLs,
// as a reader of the wider schema reads it.
func padded(line row.Row, width int) row.Row {
	if line.Len() >= width {
		return line
	}
	values := line.Values(nil, width)
	return row.Make(values...)
}

func copySchema(t *testing.T, copied string) *row.Schema {
	t.Helper()
	src, err := delta.New("copy", copied, nil)
	if err != nil {
		t.Fatal(err)
	}
	schema, err := src.Schema(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	return schema
}

// copyContents reads the copy with this package's Delta reader, each
// distinct row with the number of times it is there.
func copyContents(t *testing.T, copied string) map[row.Row]int64 {
	t.Helper()
	return copyContentsFrom(t, t.Context(), copied)
}

func copyContentsFrom(t *testing.T, ctx context.Context, copied string) map[row.Row]int64 {
	t.Helper()
	src, err := delta.New("copy", copied, nil)
	if err != nil {
		t.Fatal(err)
	}
	latest, err := src.Latest(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	batch, err := src.Read(ctx, nil, latest)
	if err != nil {
		t.Fatal(err)
	}
	got := map[row.Row]int64{}
	for _, change := range batch.Rows {
		got[change.Row] += change.Weight
	}
	for key, weight := range got {
		if weight == 0 {
			delete(got, key)
		}
	}
	return got
}

// Every stream type reaches the Delta copy as its Delta type, and this
// package's Delta reader reads the same rows as the table holds after each
// commit: inserts, a row of weight two, an update, a delete, a new column
// and an epoch that removes every row. The files are kept small, so the
// rows spread over many files and a change rewrites some of them.
func TestTheDeltaCopyHoldsTheTableAfterEachCommit(t *testing.T) {
	columns := []row.Column{
		{Name: "id", Kind: row.KindInt},
		{Name: "flag", Kind: row.KindBool, Nullable: true},
		{Name: "ratio", Kind: row.KindFloat, Nullable: true},
		{Name: "name", Kind: row.KindString, Nullable: true},
		{Name: "payload", Kind: row.KindBytes, Nullable: true},
		{Name: "placed_at", Kind: row.KindTimestamp, Nullable: true},
		{Name: "due_on", Kind: row.KindDate, Nullable: true},
		{Name: "price", Kind: row.KindDecimal, Precision: 9, Scale: 2, Nullable: true},
		{Name: "ledger", Kind: row.KindDecimal, Precision: 18, Scale: 4, Nullable: true},
		{Name: "huge", Kind: row.KindDecimal, Precision: 38, Scale: 10, Nullable: true},
		{Name: "never_set", Kind: row.KindNull, Nullable: true},
	}
	schema := row.MustSchema(columns...)
	decimalOf := func(text string, precision, scale int) row.Value {
		value, err := row.ParseDecimal(text, precision, scale)
		if err != nil {
			t.Fatal(err)
		}
		return value
	}
	base := time.Date(2026, 12, 20, 9, 30, 0, 123456000, time.UTC)
	line := func(key int64, name string) row.Row {
		return row.Make(row.Int(key), row.Bool(key%2 == 0), row.Float(float64(key)/8-1), row.String(name),
			row.Bytes([]byte{byte(key), 0, 0xff}), row.Timestamp(base.Add(time.Duration(key)*time.Hour)),
			row.Date(int64(20000+key)), decimalOf("12.50", 9, 2), decimalOf("-0.0001", 18, 4),
			decimalOf("1234567890123456789012345678.0123456789", 38, 10), row.Null())
	}
	pair := newCopyPair(t, table.WriterID{Pipeline: "shop", Table: "orders"}, deltacopy.Rows, 3)
	var first zset.Batch[row.Row]
	for key := range int64(12) {
		first = append(first, zset.Change[row.Row]{Row: line(key, "first"), Weight: 1})
	}
	first = append(first,
		zset.Change[row.Row]{Row: line(100, "twice"), Weight: 2},
		zset.Change[row.Row]{Row: row.Make(row.Int(101), row.Null(), row.Float(math.Inf(-1)), row.Null(), row.Null(),
			row.Null(), row.Null(), row.Null(), row.Null(), row.Null(), row.Null()), Weight: 1},
		zset.Change[row.Row]{Row: row.Make(row.Int(102), row.Bool(false), row.Float(math.MaxFloat64), row.String("unicode ☃ \" \\"),
			row.Bytes(nil), row.Timestamp(time.Date(1969, 7, 20, 20, 17, 40, 0, time.UTC)), row.Date(-1),
			decimalOf("-9999999.99", 9, 2), decimalOf("99999999999999.9999", 18, 4),
			decimalOf("-9999999999999999999999999999.9999999999", 38, 10), row.Null()), Weight: 1})
	pair.commit(1, schema, first)
	pair.check("after the inserts")

	// An update of rows 3 and 4, a delete of row 5, one copy less of the
	// row of weight two.
	pair.commit(2, schema, zset.Batch[row.Row]{
		{Row: line(3, "first"), Weight: -1}, {Row: line(3, "updated"), Weight: 1},
		{Row: line(4, "first"), Weight: -1}, {Row: line(4, "updated"), Weight: 1},
		{Row: line(5, "first"), Weight: -1},
		{Row: line(100, "twice"), Weight: -1},
	})
	pair.check("after an update and a delete")

	// A new column: the rows stored before it are shorter, and read as
	// NULL in it.
	wider := row.MustSchema(append(columns, row.Column{Name: "city", Kind: row.KindString, Nullable: true})...)
	pair.commit(3, wider, zset.Batch[row.Row]{{Row: row.Make(append(line(6, "with a city").Values(nil, len(columns)), row.String("oslo"))...), Weight: 1}})
	pair.check("after a new column")

	// Every row goes.
	snapshot, err := table.Read(t.Context(), pair.location)
	if err != nil {
		t.Fatal(err)
	}
	var everything zset.Batch[row.Row]
	for _, change := range snapshot.Rows {
		everything = append(everything, zset.Change[row.Row]{Row: change.Row, Weight: -change.Weight})
	}
	pair.commit(4, wider, everything)
	pair.check("after every row was deleted")
	if got := copyContents(t, pair.copied); len(got) != 0 {
		t.Fatalf("an empty table has a copy of %d rows", len(got))
	}
}

// In column mode each distinct row is one Parquet row, and the weight is
// in _weight: the reader gets the rows once each with the weight as a
// column.
func TestTheDeltaCopyInColumnMode(t *testing.T) {
	schema := row.MustSchema(row.Column{Name: "id", Kind: row.KindInt}, row.Column{Name: "name", Kind: row.KindString})
	pair := newCopyPair(t, table.WriterID{Pipeline: "shop", Table: "orders"}, deltacopy.Column, 0)
	pair.commit(1, schema, zset.Batch[row.Row]{
		{Row: row.Make(row.Int(1), row.String("a")), Weight: 3},
		{Row: row.Make(row.Int(2), row.String("b")), Weight: 1},
	})
	want := map[row.Row]int64{
		row.Make(row.Int(1), row.String("a"), row.Int(3)): 1,
		row.Make(row.Int(2), row.String("b"), row.Int(1)): 1,
	}
	if got := copyContents(t, pair.copied); !maps.Equal(got, want) {
		t.Fatalf("the copy holds %v, want %v", got, want)
	}
}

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
	pair := newCopyPair(t, table.WriterID{Pipeline: "money", Table: "ledger"}, deltacopy.Rows, 0)
	pair.commit(1, schema, changes)
	pair.check("the decimals")
}
