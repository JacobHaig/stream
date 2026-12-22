package delta_test

import (
	"bytes"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"testing"
	"time"

	parquetgo "github.com/parquet-go/parquet-go"

	"github.com/uhstray-io/stream/internal/deltacopy"
	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/table"
	"github.com/uhstray-io/stream/zset"
)

// Both crash matrices use these rows. A NULL struct differs from a
// present struct with NULL fields. A list can be missing, empty or
// contain a NULL, and a map can contain a key whose value is NULL.
var nestedCopySchema = row.MustSchema(
	row.Column{Name: "id", Kind: row.KindInt},
	row.Column{Name: "name", Kind: row.KindString},
	row.Column{Name: "tags", Kind: row.KindArray, Nested: "array<string>", Nullable: true},
	row.Column{Name: "item", Kind: row.KindStruct, Nested: "struct<label:string,count:int>", Nullable: true},
	row.Column{Name: "attrs", Kind: row.KindMap, Nested: "map<string,string>", Nullable: true},
)

var nestedFixture = maintenanceFixture{
	schema: nestedCopySchema,
	line:   nestedLine,
	read:   readNestedLines,
	images: "STREAM_DELTA_NESTED_IMAGES",
}

func nestedLine(key int64, name string) row.Row {
	label := row.String(name)
	switch key {
	case 1:
		return row.Make(row.Int(key), label)
	case 4:
		return row.Make(row.Int(key), label, row.Array(), itemValue(row.Null(), row.Null()), row.Null())
	}
	tags := row.Array(label, row.Null(), row.String("☃"), row.Null())
	attrs := row.Map([]row.Value{row.String("size"), row.String("color")}, []row.Value{row.Null(), label})
	return row.Make(row.Int(key), label, tags, itemValue(label, row.Int(key)), attrs)
}

func itemValue(label, count row.Value) row.Value {
	return row.Struct(row.Field{Name: "label", Value: label}, row.Field{Name: "count", Value: count})
}

// Read the live Parquet files independently of stream's Delta source.
func readNestedLines(t *testing.T, data []byte) []row.Row {
	t.Helper()
	type dataRow struct {
		Key  *int64    `parquet:"id,optional"`
		Name *string   `parquet:"name,optional"`
		Tags []*string `parquet:"tags,optional,list"`
		Item *struct {
			Label *string `parquet:"label,optional"`
			Count *int64  `parquet:"count,optional"`
		} `parquet:"item,optional"`
		Attrs map[string]*string `parquet:"attrs,optional"`
	}
	lines, err := parquetgo.Read[dataRow](bytes.NewReader(data), int64(len(data)))
	if err != nil {
		t.Fatal(err)
	}
	text := func(value *string) row.Value {
		if value == nil {
			return row.Null()
		}
		return row.String(*value)
	}
	var rows []row.Row
	for _, line := range lines {
		var tags, item, attrs row.Value
		if line.Tags != nil {
			values := make([]row.Value, len(line.Tags))
			for index, tag := range line.Tags {
				values[index] = text(tag)
			}
			tags = row.Array(values...)
		}
		if line.Item != nil {
			var count row.Value
			if line.Item.Count != nil {
				count = row.Int(*line.Item.Count)
			}
			item = itemValue(text(line.Item.Label), count)
		}
		if len(line.Attrs) > 0 {
			var keys, values []row.Value
			for key, value := range line.Attrs {
				keys = append(keys, row.String(key))
				values = append(values, text(value))
			}
			attrs = row.Map(keys, values)
		}
		rows = append(rows, row.Make(row.Int(*line.Key), text(line.Name), tags, item, attrs))
	}
	return rows
}

func TestNestedCopySurvivesACrashAtEveryWrite(t *testing.T) {
	crashCopy(t, nestedCopySchema, nestedLine, nestedFixture.images, func(t *testing.T, location string) map[row.Row]int64 {
		return nestedFixture.openDelta(t, location).rows
	})
}

// Repeated groups inside repeated groups and the scalar encodings that
// checkpoints never use. The outside readers distinguish empty and NULL
// maps, which parquet-go maps to the same Go value.
func TestNestedCopyAfterEachCommit(t *testing.T) {
	schema := row.MustSchema(
		row.Column{Name: "id", Kind: row.KindInt},
		row.Column{Name: "items", Kind: row.KindArray, Nullable: true,
			Nested: "array<struct<active:bool,ratio:float,data:bytes,day:date,stamp:timestamp,prices:map<string,array<decimal(38,4)>>>>"},
	)
	amount, err := row.ParseDecimal("-123456789012345678901234567890.1234", 38, 4)
	if err != nil {
		t.Fatal(err)
	}
	item := func(prices row.Value) row.Value {
		return row.Struct(
			row.Field{Name: "active", Value: row.Bool(false)},
			row.Field{Name: "ratio", Value: row.Float(1.5)},
			row.Field{Name: "data", Value: row.Bytes([]byte{0, 255})},
			row.Field{Name: "day", Value: row.Date(-1)},
			row.Field{Name: "stamp", Value: row.Timestamp(time.Date(2026, 12, 21, 1, 2, 3, 123456000, time.UTC))},
			row.Field{Name: "prices", Value: prices},
		)
	}
	prices := row.Map([]row.Value{row.String("a"), row.String("b"), row.String("c")}, []row.Value{row.Array(amount, row.Null(), amount), row.Null(), row.Array()})
	first := row.Make(row.Int(1), row.Array(item(prices), row.Null(), item(row.Map(nil, nil)), item(row.Null())))
	second := row.Make(row.Int(2), row.Array())
	third := row.Make(row.Int(3))
	update := row.Make(row.Int(2), row.Array(row.Null(), item(prices)))
	for _, weights := range []deltacopy.Weights{deltacopy.Rows, deltacopy.Column} {
		writer := table.WriterID{Pipeline: "shop", Table: "orders"}
		pair := newCopyPair(t, writer, weights, 4)
		for index, changes := range []zset.Batch[row.Row]{
			{{Row: first, Weight: 2}, {Row: second, Weight: 1}, {Row: third, Weight: 1}},
			{{Row: second, Weight: -1}, {Row: update, Weight: 1}},
			{{Row: first, Weight: -1}, {Row: third, Weight: -1}},
		} {
			epoch := uint64(index + 1)
			pair.commit(epoch, schema, changes)
			if weights == deltacopy.Rows {
				pair.check(fmt.Sprintf("epoch %d", epoch))
			} else {
				want := map[row.Row]int64{}
				for _, change := range tableAt(t, pair.location, writer, epoch) {
					values := change.Row.Values(nil, schema.Len())
					want[row.Make(append(values, row.Int(change.Weight))...)]++
				}
				if got := copyContents(t, pair.copied); !maps.Equal(got, want) {
					t.Fatalf("epoch %d: got %v, want %v", epoch, got, want)
				}
			}
			if images := os.Getenv("STREAM_DELTA_NESTED_IMAGES"); images != "" {
				saveImage(t, filepath.Join(images, fmt.Sprintf("deep_%s_%d", weights, epoch)), pair.copied, schema, tableAt(t, pair.location, writer, epoch))
			}
		}
	}
}
