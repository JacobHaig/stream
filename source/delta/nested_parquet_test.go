package delta_test

import (
	"bytes"
	"fmt"
	"reflect"
	"testing"

	parquetgo "github.com/parquet-go/parquet-go"

	"github.com/uhstray-io/stream/internal/parquet"
)

// The nested Parquet writer of internal/parquet writes the checkpoints of
// the Delta copy. It cannot import a Parquet reader, so it is read back
// here with parquet-go: structs, lists and maps, NULL at each level, and
// empty lists and maps, in one file whose levels must line up across
// rows for any value to come back right.

type nestedItem struct {
	Label      *string            `parquet:"label,optional"`
	Count      *int64             `parquet:"count,optional"`
	Small      *int32             `parquet:"small,optional"`
	Flag       *bool              `parquet:"flag,optional"`
	Tags       []*string          `parquet:"tags,optional,list"`
	Attributes map[string]*string `parquet:"attributes,optional"`
}

type nestedRecord struct {
	Item  *nestedItem `parquet:"item,optional"`
	Total *int64      `parquet:"total,optional"`
}

func pointer[T any](value T) *T { return &value }

func TestNestedParquetReadsBackWithParquetGo(t *testing.T) {
	fields, records, want := nestedCases()
	for _, codec := range []parquet.Codec{parquet.None, parquet.GZIP} {
		var file bytes.Buffer
		size, err := parquet.WriteNested(&file, fields, records, codec)
		if err != nil {
			t.Fatal(err)
		}
		if size != int64(file.Len()) {
			t.Fatalf("WriteNested said %d bytes and wrote %d", size, file.Len())
		}
		checkNested(t, file.Bytes(), 1, want)
	}
}

// NestedWriter writes the same records in several row groups, and takes
// a pointer to a value as the value: the writer reads it when the record
// is added, so the caller may change it for the next record. A nil
// pointer is NULL.
func TestNestedParquetRowGroupsReadBackWithParquetGo(t *testing.T) {
	fields, records, want := nestedCases()
	var label string
	var count int64
	var small int32
	var flag bool
	var tag []byte
	for _, codec := range []parquet.Codec{parquet.None, parquet.GZIP} {
		var file bytes.Buffer
		writer, err := parquet.NewNestedWriter(&file, fields, codec)
		if err != nil {
			t.Fatal(err)
		}
		for index, record := range records {
			// The first record again, through pointers to variables that
			// the next record changes.
			if index == 0 {
				label, count, small, flag, tag = "first", 1, 2, true, []byte("x")
				record = []any{[]any{&label, &count, &small, &flag, []any{&tag, "y"},
					[]parquet.KeyValue{{Key: "k1", Value: "v1"}, {Key: "k2", Value: (*string)(nil)}}}, int64(10)}
			}
			if err := writer.Add(record); err != nil {
				t.Fatal(err)
			}
			label, count, small, flag, tag = "changed", -1, -1, false, []byte("changed")
			if writer.GroupRows() == 2 {
				if err := writer.Flush(); err != nil {
					t.Fatal(err)
				}
			}
		}
		size, err := writer.Close()
		if err != nil {
			t.Fatal(err)
		}
		if size != int64(file.Len()) {
			t.Fatalf("Close said %d bytes and wrote %d", size, file.Len())
		}
		checkNested(t, file.Bytes(), 3, want)
	}
}

func nestedCases() ([]parquet.Node, [][]any, []nestedRecord) {
	fields := []parquet.Node{
		parquet.Struct("item",
			parquet.Leaf("label", parquet.String),
			parquet.Leaf("count", parquet.Int64),
			parquet.Leaf("small", parquet.Int32),
			parquet.Leaf("flag", parquet.Boolean),
			parquet.List("tags", parquet.Leaf("element", parquet.String)),
			parquet.Map("attributes", parquet.Leaf("key", parquet.String), parquet.Leaf("value", parquet.String))),
		parquet.Leaf("total", parquet.Int64),
	}
	records := [][]any{
		{[]any{"first", int64(1), int32(2), true, []any{"x", "y"},
			[]parquet.KeyValue{{Key: "k1", Value: "v1"}, {Key: "k2", Value: nil}}}, int64(10)},
		{nil, int64(20)},
		{[]any{nil, int64(3), nil, false, []any{}, nil}, nil},
		{[]any{"fourth", nil, int32(-4), nil, []any{"p", nil, "q"}, []parquet.KeyValue{}}, int64(40)},
		{[]any{"fifth", int64(5), int32(5), true, nil, []parquet.KeyValue{{Key: "only", Value: "one"}}}, int64(50)},
	}
	want := []nestedRecord{
		{Item: &nestedItem{Label: pointer("first"), Count: pointer[int64](1), Small: pointer[int32](2), Flag: pointer(true),
			Tags: []*string{pointer("x"), pointer("y")}, Attributes: map[string]*string{"k1": pointer("v1"), "k2": nil}}, Total: pointer[int64](10)},
		{Total: pointer[int64](20)},
		{Item: &nestedItem{Count: pointer[int64](3), Flag: pointer(false), Tags: []*string{}}},
		{Item: &nestedItem{Label: pointer("fourth"), Small: pointer[int32](-4), Tags: []*string{pointer("p"), nil, pointer("q")}},
			Total: pointer[int64](40)},
		{Item: &nestedItem{Label: pointer("fifth"), Count: pointer[int64](5), Small: pointer[int32](5), Flag: pointer(true),
			Attributes: map[string]*string{"only": pointer("one")}}, Total: pointer[int64](50)},
	}
	return fields, records, want
}

// checkNested reads file with parquet-go: it has groups row groups and
// holds want.
func checkNested(t *testing.T, file []byte, groups int, want []nestedRecord) {
	t.Helper()
	opened, err := parquetgo.OpenFile(bytes.NewReader(file), int64(len(file)))
	if err != nil {
		t.Fatal(err)
	}
	if got := len(opened.RowGroups()); got != groups {
		t.Fatalf("%d row groups, want %d", got, groups)
	}
	got, err := parquetgo.Read[nestedRecord](bytes.NewReader(file), int64(len(file)))
	if err != nil {
		t.Fatal(err)
	}
	// parquet-go reads an empty map as a missing one; an empty list
	// stays empty, and a missing one is nil.
	for _, read := range got {
		if read.Item != nil && len(read.Item.Attributes) == 0 {
			read.Item.Attributes = nil
		}
	}
	if len(got) != len(want) {
		t.Fatalf("%d records, want %d", len(got), len(want))
	}
	for index := range want {
		if !reflect.DeepEqual(got[index], want[index]) {
			t.Errorf("record %d:\n got %s\nwant %s", index, describe(got[index]), describe(want[index]))
		}
	}
}

// A value of the wrong type, a required map key that is NULL, and a
// struct of the wrong width are refused, never written.
func TestNestedParquetRefusesValuesThatDoNotFit(t *testing.T) {
	fields := []parquet.Node{parquet.Struct("item", parquet.Leaf("count", parquet.Int64),
		parquet.Map("attributes", parquet.Leaf("key", parquet.String), parquet.Leaf("value", parquet.String)))}
	for _, record := range [][]any{
		{[]any{"seven", nil}},
		{[]any{int64(1), []parquet.KeyValue{{Key: nil, Value: "v"}}}},
		{[]any{int64(1)}},
		{[]any{int64(1), map[string]string{"k": "v"}}},
	} {
		if _, err := parquet.WriteNested(&bytes.Buffer{}, fields, [][]any{record}, parquet.None); err == nil {
			t.Errorf("%v was written", record)
		}
	}
}

func describe(record nestedRecord) string {
	if record.Item == nil {
		return fmt.Sprintf("item=nil total=%v", deref(record.Total))
	}
	item := record.Item
	var tags []any
	for _, tag := range item.Tags {
		tags = append(tags, deref(tag))
	}
	attributes := map[string]any{}
	for key, value := range item.Attributes {
		attributes[key] = deref(value)
	}
	return fmt.Sprintf("label=%v count=%v small=%v flag=%v tags=%v attributes=%v total=%v", deref(item.Label), deref(item.Count),
		deref(item.Small), deref(item.Flag), tags, attributes, deref(record.Total))
}

func deref[T any](value *T) any {
	if value == nil {
		return nil
	}
	return *value
}
