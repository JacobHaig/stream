package row

import (
	"encoding/hex"
	"strings"
	"testing"
)

// These are the bytes produced by main at 1ba54be9. Exercise the flat
// path and all three constructors, including sorting and trailing NULLs.
func TestNestedBuilderEncoding(t *testing.T) {
	var builder NestedBuilder
	text := String("x")
	flat := Make(Null(), Int(-32769), text, Bool(true), Null())
	list := builder.Array(Int(7), text, Null())
	dict := builder.Map([]Value{String("z"), String("a")}, []Value{Null(), list})
	record := builder.Struct(Field{Name: "b", Value: dict}, Field{Name: "a", Value: Null()})
	nested := Make(list, dict, record, Null())

	// Force new scratch buffers and a multi-byte count before inspecting
	// the old results. An all-NULL array has only the count.
	builder.Array(String(strings.Repeat("y", 65536)))
	empty := builder.Array(make([]Value, 128)...)
	for _, test := range []struct {
		name, got, want string
	}{
		{"flat", flat.Encoding(), "01040002040100030405ff7fff7801"},
		{"nested", nested.Encoding(), "0103090b0a091d3c030102020401020778020103040904010a0b610301020204010207787a020103040b0401151662020103040904010a0b610301020204010207787a61"},
		{"nulls", empty.NestedPayload(), "8001"},
	} {
		if got := hex.EncodeToString([]byte(test.got)); got != test.want {
			t.Errorf("%s got %s, want %s", test.name, got, test.want)
		}
	}
}

func TestNestedBuilderAllocations(t *testing.T) {
	var builder NestedBuilder
	keys := []Value{String("z"), String("a")}
	values := []Value{Int(1), Int(2)}
	var result Value
	allocs := testing.AllocsPerRun(100, func() {
		list := builder.Array(values...)
		dict := builder.Map(keys, values)
		result = builder.Struct(Field{Name: "items", Value: list}, Field{Name: "dict", Value: dict})
	})
	if allocs > 3 || result.Len() != 2 {
		t.Fatalf("got %v allocations for %v, want at most one per constructor", allocs, result)
	}
}
