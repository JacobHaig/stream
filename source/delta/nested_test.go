package delta

import (
	"strings"
	"testing"

	"github.com/parquet-go/parquet-go"
	"github.com/uhstray-io/stream/row"
)

// The file predates the new field, stores the others in a different
// order, and spells one name differently. An element spans many buffers.
func TestNestedFieldsFollowTheLog(t *testing.T) {
	type item struct {
		Numbers []int64 `parquet:"NUMBERS,list"`
		Label   string  `parquet:"label"`
	}
	type record struct {
		Items []*item `parquet:"items,optional,list"`
	}
	const fields = `{"name":"items","type":{"type":"array","containsNull":true,"elementType":{
		"type":"struct","fields":[
			{"name":"label","type":"string","nullable":false},
			{"name":"new","type":"string","nullable":true},
			{"name":"numbers","nullable":false,"type":{"type":"array","containsNull":false,"elementType":"long"}}
		]}}}`
	numbers := make([]int64, 3*batchRows)
	values := make([]row.Value, len(numbers))
	for index := range numbers {
		numbers[index] = int64(index)
		values[index] = row.Int(int64(index))
	}
	lines := make([]record, batchRows+3)
	lines[batchRows-1].Items = []*item{{numbers, "wide"}, nil, {nil, "empty"}}
	lines[batchRows].Items = []*item{}
	lines[batchRows+2].Items = []*item{nil}
	table := newFixture(t)
	table.commit(protocol(1), metadata("table-1", fields), write(table, "data.parquet", lines, parquet.MaxRowsPerRowGroup(batchRows+1)))
	batch := mustRead(t, table.source(), nil, position(0))
	if got := batch.Schema.Column(0).Nested; got != "array<struct<label:string,new:string,numbers:array<int>>>" {
		t.Fatal(got)
	}
	wantItem := func(label string, numbers ...row.Value) row.Value {
		return row.Struct(row.Field{Name: "label", Value: row.String(label)}, row.Field{Name: "new"}, row.Field{Name: "numbers", Value: row.Array(numbers...)})
	}
	got := contents(batch)
	if len(got) != 4 || got[row.Make(row.Null())] != batchRows ||
		got[row.Make(row.Array())] != 1 || got[row.Make(row.Array(row.Null()))] != 1 ||
		got[row.Make(row.Array(wantItem("wide", values...), row.Null(), wantItem("empty")))] != 1 {
		t.Fatal("nested rows differ across batches or row groups")
	}
}

func TestNestedConstraints(t *testing.T) {
	type record struct {
		Tags  []*string          `parquet:"tags,optional,list"`
		Attrs map[string]*string `parquet:"attrs,optional"`
	}
	for _, test := range []struct {
		field string
		line  record
		want  string
	}{
		{`{"name":"tags","nullable":false,"type":{"type":"array","elementType":"string"}}`, record{}, `required field "tags" is NULL`},
		{`{"name":"tags","type":{"type":"array","containsNull":false,"elementType":"string"}}`, record{Tags: []*string{nil}}, `required field "element" is NULL`},
		{`{"name":"attrs","type":{"type":"map","keyType":"string","valueType":"string","valueContainsNull":false}}`, record{Attrs: map[string]*string{"key": nil}}, `required field "value" is NULL`},
		{`{"name":"attrs","type":{"type":"map","keyType":"integer","valueType":"string"}}`, record{}, "map key must be STRING"},
		{`{"name":"attrs","type":{"type":"array","elementType":"string"}}`, record{}, "expected a standard Parquet array"},
	} {
		table := newFixture(t)
		table.commit(protocol(1), metadata("table-1", test.field), write(table, "data.parquet", []record{test.line}))
		if _, err := table.source().Read(t.Context(), nil, position(0)); err == nil || !strings.Contains(err.Error(), test.want) {
			t.Errorf("%s: got %v, want %s", test.field, err, test.want)
		}
	}
}
