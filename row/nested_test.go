package row

import (
	"encoding/json"
	"errors"
	"hash/maphash"
	"math/rand/v2"
	"strings"
	"testing"
)

// randNested returns a random value that may be nested, depth levels at most.
func randNested(random *rand.Rand, depth int) Value {
	if depth == 0 || random.IntN(3) == 0 {
		return randValue(random)
	}
	count := random.IntN(4)
	switch random.IntN(3) {
	case 0:
		elements := make([]Value, count)
		for index := range elements {
			elements[index] = randNested(random, depth-1)
		}
		return Array(elements...)
	case 1:
		fields := make([]Field, count)
		for index := range fields {
			fields[index] = Field{Name: string(rune('a' + index)), Value: randNested(random, depth-1)}
		}
		return Struct(fields...)
	}
	seen := map[string]bool{}
	var keys, values []Value
	for range count {
		key := string(rune('k' + random.IntN(4)))
		if seen[key] {
			continue
		}
		seen[key] = true
		keys = append(keys, String(key))
		values = append(values, randNested(random, depth-1))
	}
	return Map(keys, values)
}

func TestNestedRoundTrip(t *testing.T) {
	random := rand.New(rand.NewPCG(7, 8))
	for range 5000 {
		value := randNested(random, 3)
		encoded := Make(Int(1), value, Null(), value)
		decoded, err := FromEncoding(encoded.Encoding())
		if err != nil {
			t.Fatalf("%v: %v", value, err)
		}
		if decoded.Get(1) != value || decoded.Get(3) != value {
			t.Fatalf("round trip: %v, got %v", value, decoded.Get(1))
		}
		if value.Kind().Nested() {
			again, err := NestedFromPayload(value.Kind(), value.NestedPayload())
			if err != nil || again != value {
				t.Fatalf("payload round trip of %v: %v, %v", value, again, err)
			}
			if !json.Valid(value.AppendJSON(nil)) {
				t.Fatalf("not JSON: %s", value.AppendJSON(nil))
			}
		}
	}
}

func TestNestedAccessors(t *testing.T) {
	array := Array(Int(1), Null(), String("x"), Null())
	if array.Len() != 4 || array.Element(0) != Int(1) || !array.Element(3).IsNull() || array.Element(2) != String("x") {
		t.Fatalf("array: %v", array)
	}
	if got := array.String(); got != `[1,null,"x",null]` {
		t.Fatalf("array text %s", got)
	}
	empty := Array()
	if empty.Len() != 0 || empty == Array(Null()) {
		t.Fatalf("empty array: %v", empty)
	}
	if Array(Null()).Len() != 1 || Array(Null()) == Array(Null(), Null()) {
		t.Fatalf("an array of NULLs keeps its length")
	}

	record := Struct(Field{"id", Int(7)}, Field{"tags", Array(String("a"))}, Field{"note", Null()})
	if record.Len() != 3 {
		t.Fatalf("struct len %d", record.Len())
	}
	if value, found := record.Field("tags"); !found || value != Array(String("a")) {
		t.Fatalf("field tags: %v %v", value, found)
	}
	if value, found := record.Field("note"); !found || !value.IsNull() {
		t.Fatalf("a NULL last field: %v %v", value, found)
	}
	if _, found := record.Field("nope"); found {
		t.Fatal("a missing field was found")
	}
	if name, value := record.FieldAt(0); name != "id" || value != Int(7) {
		t.Fatalf("field 0: %s %v", name, value)
	}
	if got := record.String(); got != `{"id":7,"tags":["a"],"note":null}` {
		t.Fatalf("struct text %s", got)
	}

	// A map is sorted by key, so the order the entries come in does not
	// change the value.
	first := Map([]Value{String("b"), String("a")}, []Value{Int(2), Int(1)})
	second := Map([]Value{String("a"), String("b")}, []Value{Int(1), Int(2)})
	if first != second || first.Hash(hashSeed) != second.Hash(hashSeed) {
		t.Fatalf("maps with the same entries differ: %v %v", first, second)
	}
	if key, value := first.EntryAt(0); key != String("a") || value != Int(1) {
		t.Fatalf("entry 0: %v %v", key, value)
	}
	if value, found := first.Lookup(String("b")); !found || value != Int(2) {
		t.Fatalf("lookup b: %v %v", value, found)
	}
	if _, found := first.Lookup(String("c")); found {
		t.Fatal("a missing key was found")
	}
	if got := first.String(); got != `{"a":1,"b":2}` {
		t.Fatalf("map text %s", got)
	}
}

func TestNestedPanics(t *testing.T) {
	for name, call := range map[string]func(){
		"repeated field": func() { Struct(Field{"a", Int(1)}, Field{"a", Int(2)}) },
		"empty name":     func() { Struct(Field{"", Int(1)}) },
		"repeated key":   func() { Map([]Value{String("a"), String("a")}, []Value{Int(1), Int(2)}) },
		"null key":       func() { Map([]Value{Null()}, []Value{Int(1)}) },
		"element range":  func() { Array(Int(1)).Element(1) },
		"wrong kind":     func() { Array(Int(1)).Field("a") },
		"len of int":     func() { Int(1).Len() },
	} {
		func() {
			defer func() {
				if recover() == nil {
					t.Errorf("%s: no panic", name)
				}
			}()
			call()
		}()
	}
}

func TestNestedCompare(t *testing.T) {
	ordered := []Value{
		Date(1),
		Array(),
		Array(Int(1)),
		Array(Int(1), Int(2)),
		Array(Int(2)),
		Struct(Field{"a", Int(1)}),
		Struct(Field{"b", Int(1)}),
		Struct(Field{"a", Int(2)}),
		Map(nil, nil),
		Map([]Value{String("a")}, []Value{Int(1)}),
		Map([]Value{String("a")}, []Value{Int(2)}),
		Map([]Value{String("b")}, []Value{Int(0)}),
	}
	for index := 1; index < len(ordered); index++ {
		if Compare(ordered[index-1], ordered[index]) >= 0 || Compare(ordered[index], ordered[index-1]) <= 0 {
			t.Errorf("%v should sort before %v", ordered[index-1], ordered[index])
		}
	}
	random := rand.New(rand.NewPCG(3, 4))
	for range 20000 {
		left, middle, right := randNested(random, 2), randNested(random, 2), randNested(random, 2)
		if Compare(left, middle) != -Compare(middle, left) {
			t.Fatalf("antisymmetry: %v %v", left, middle)
		}
		if Compare(left, middle) <= 0 && Compare(middle, right) <= 0 && Compare(left, right) > 0 {
			t.Fatalf("transitivity: %v %v %v", left, middle, right)
		}
		if left == middle && Compare(left, middle) != 0 {
			t.Fatalf("equal values compare non-zero: %v", left)
		}
	}
}

func TestNestedRejects(t *testing.T) {
	good := Array(Int(1), String("x")).NestedPayload()
	cases := map[string]string{
		"no count":           "",
		"long count":         "\x82\x00" + good[1:],
		"more than count":    "\x01" + good[1:],
		"bad items":          good + "x",
		"too deep":           deep(MaxNestedDepth + 1).NestedPayload(),
		"struct no name":     "\x01" + Make(Int(1), Int(2)).Encoding(),
		"struct repeated":    "\x02" + Make(String("a"), Int(1), String("a"), Int(2)).Encoding(),
		"map unsorted":       "\x02" + Make(String("b"), Int(1), String("a"), Int(2)).Encoding(),
		"map null key":       "\x01" + Make(Null(), Int(1)).Encoding(),
		"map missing values": "\x02" + Make(String("a"), Int(1)).Encoding(),
	}
	kinds := map[string]Kind{"struct no name": KindStruct, "struct repeated": KindStruct,
		"map unsorted": KindMap, "map null key": KindMap, "map missing values": KindMap}
	for name, payload := range cases {
		kind, ok := kinds[name]
		if !ok {
			kind = KindArray
		}
		if _, err := NestedFromPayload(kind, payload); !errors.Is(err, ErrEncoding) {
			t.Errorf("%s: want ErrEncoding, got %v", name, err)
		}
	}
	if _, err := NestedFromPayload(KindArray, deep(MaxNestedDepth).NestedPayload()); err != nil {
		t.Errorf("the deepest value allowed: %v", err)
	}
}

var hashSeed = maphash.MakeSeed()

// deep returns an array nested depth arrays deep.
func deep(depth int) Value {
	value := Int(1)
	for range depth {
		value = Array(value)
	}
	return value
}

func TestParseType(t *testing.T) {
	for _, text := range []string{
		"int", "decimal(10,2)", "array<string>", "map<string,array<int>>",
		"struct<id:int,tags:array<string>,`a b`:struct<`x``y`:date>>", "struct<>",
	} {
		typ, err := ParseType(text)
		if err != nil || typ.String() != text {
			t.Errorf("ParseType(%q) = %v, %v", text, typ, err)
		}
	}
	for _, text := range []string{"", "array<", "map<int,int>", "struct<a int>", "decimal", "frob", "int x", "struct<a:int,a:int>", "null"} {
		if _, err := ParseType(text); err == nil {
			t.Errorf("ParseType(%q) passed", text)
		}
	}
}

func TestParseDDL(t *testing.T) {
	cases := map[string]string{
		"a INT, b ARRAY<STRING>": "struct<a:int,b:array<string>>",
		"a: BIGINT":              "struct<a:int>",
		"`my field` DECIMAL(10, 2), m MAP<STRING, DOUBLE>": "struct<`my field`:decimal(10,2),m:map<string,float>>",
		"ARRAY<STRUCT<sku: STRING, qty: INT>>":             "array<struct<sku:string,qty:int>>",
		"MAP<STRING, BOOLEAN>":                             "map<string,bool>",
		"struct<x date, y timestamp>":                      "struct<x:date,y:timestamp>",
		"d DECIMAL, v VARCHAR(10)":                         "struct<d:decimal(10,0),v:string>",
	}
	for text, want := range cases {
		typ, err := ParseDDL(text)
		if err != nil || typ.String() != want {
			t.Errorf("ParseDDL(%q) = %v, %v; want %s", text, typ, err, want)
		}
	}
	for text, want := range map[string]string{
		"a FLOAT":            "FLOAT is not supported",
		"m MAP<INT, STRING>": "a map key must be a string",
		"a INT NOT NULL":     "only a name and a type",
		"a INT, a STRING":    "repeated",
		"a FROB":             "type FROB is not supported",
		"ARRAY<INT":          "expected '>'",
	} {
		if _, err := ParseDDL(text); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("ParseDDL(%q) = %v; want %q", text, err, want)
		}
	}
	typ, _ := ParseDDL("a INT, b ARRAY<STRUCT<c: DECIMAL(5,1)>>")
	if got := typ.SQL(); got != "STRUCT<a: BIGINT, b: ARRAY<STRUCT<c: DECIMAL(5,1)>>>" {
		t.Errorf("SQL() = %s", got)
	}
}

func TestNestedColumn(t *testing.T) {
	typ, _ := ParseDDL("id INT, tags ARRAY<STRING>")
	column := Column{Name: "body"}.WithType(typ)
	schema, err := NewSchema(column)
	if err != nil {
		t.Fatal(err)
	}
	if got := schema.String(); got != "body struct<id:int,tags:array<string>> NOT NULL" {
		t.Fatalf("schema text %s", got)
	}
	data, err := json.Marshal(schema)
	if err != nil {
		t.Fatal(err)
	}
	var back Schema
	if err := json.Unmarshal(data, &back); err != nil || !back.Equal(schema) {
		t.Fatalf("schema JSON %s: %v", data, err)
	}
	if back.Column(0).Type().String() != typ.String() {
		t.Fatalf("type after JSON: %v", back.Column(0).Type())
	}
	for name, bad := range map[string]Column{
		"no nested type":     {Name: "a", Kind: KindArray},
		"not canonical":      {Name: "a", Kind: KindArray, Nested: "ARRAY<INT>"},
		"another kind":       {Name: "a", Kind: KindArray, Nested: "map<string,int>"},
		"nested on a scalar": {Name: "a", Kind: KindInt, Nested: "array<int>"},
	} {
		if _, err := NewSchema(bad); err == nil {
			t.Errorf("%s: schema accepted", name)
		}
	}
	other := Column{Name: "body"}.WithType(Type{Kind: KindStruct, Fields: []FieldType{{Name: "id", Type: Type{Kind: KindInt}}}})
	if column.SameType(other) {
		t.Fatal("two struct types are the same")
	}
}
