package row

import (
	"encoding/json"
	"math"
	"strings"
	"testing"
)

func mustDecimal(t *testing.T, text string, precision, scale int) Value {
	t.Helper()
	value, err := ParseDecimal(text, precision, scale)
	if err != nil {
		t.Fatal(err)
	}
	return value
}

// TestDecimalRoundTrip: a decimal of any size keeps its number and scale
// through a row's encoding, a builder, gob, and FromEncoding's checks, and
// shows its exact digits as text and JSON.
func TestDecimalRoundTrip(t *testing.T) {
	for _, testCase := range []struct {
		text             string
		precision, scale int
		want             string
	}{
		{"12.5", 10, 2, "12.50"},
		{"-0.05", 3, 2, "-0.05"},
		{"0", 1, 0, "0"},
		{"9223372036854775807", 19, 0, "9223372036854775807"},
		{"9223372036854775808", 19, 0, "9223372036854775808"},
		{"-9223372036854775809", 19, 0, "-9223372036854775809"},
		{"18446744073709551616", 20, 0, "18446744073709551616"},
		{"-18446744073709551616", 20, 0, "-18446744073709551616"},
		{"99999999999999999999999999999999999999", 38, 0, "99999999999999999999999999999999999999"},
		{"-9999999999999999999999999999.9999999999", 38, 10, "-9999999999999999999999999999.9999999999"},
		{"0.00000000000000000000000000000000000001", 38, 38, "0.00000000000000000000000000000000000001"},
	} {
		value := mustDecimal(t, testCase.text, testCase.precision, testCase.scale)
		if got := value.String(); got != testCase.want {
			t.Errorf("%s = %s, want %s", testCase.text, got, testCase.want)
		}
		if got := string(value.AppendJSON(nil)); got != `"`+testCase.want+`"` {
			t.Errorf("%s as JSON = %s", testCase.text, got)
		}
		encoded := Make(Int(1), value, String("x"))
		if got := encoded.Get(1); got != value {
			t.Errorf("%s through a row = %v", testCase.text, got)
		}
		if _, err := FromEncoding(encoded.Encoding()); err != nil {
			t.Errorf("%s: FromEncoding: %v", testCase.text, err)
		}
		var builder Builder
		builder.Set(0, value)
		if got := builder.Get(0); got != value {
			t.Errorf("%s through a builder = %v", testCase.text, got)
		}
		if built := builder.Row(); built != Make(value) {
			t.Errorf("%s: the builder's row differs from Make's", testCase.text)
		}
		gob, _ := value.GobEncode()
		var back Value
		if err := back.GobDecode(gob); err != nil || back != value {
			t.Errorf("%s through gob = %v, %v", testCase.text, back, err)
		}
		high, low, scale := value.Decimal()
		if Decimal(high, low, scale) != value || scale != testCase.scale {
			t.Errorf("%s: Decimal(Value.Decimal()) differs", testCase.text)
		}
	}
}

// TestDecimalEncodingIsCanonical: FromEncoding refuses a decimal payload
// with a scale out of range, a number in more bytes than it needs, or more
// than 38 digits.
func TestDecimalEncodingIsCanonical(t *testing.T) {
	good := Make(mustDecimal(t, "-18446744073709551616", 20, 0)).Encoding()
	if _, err := FromEncoding(good); err != nil {
		t.Fatal(err)
	}
	header := good[:3] // width 1, one column, kind
	for _, payload := range []string{
		"",                                 // no scale
		"\x27",                             // scale 39
		"\x02\x05\x00",                     // 5 in two bytes
		"\x00\xff\xff",                     // -1 in two bytes
		"\x00" + strings.Repeat("\xff", 9), // -1 in nine bytes
		"\x00" + strings.Repeat("\x00", 8) + "\x00\x00", // a high word in two bytes that needs none
		"\x00" + strings.Repeat("\xff", 15) + "\x7f",    // 2^127 - 1, more than 38 digits
		"\x00" + strings.Repeat("\x00", 17),             // 18 bytes
	} {
		encoded := header + string([]byte{byte(len(payload))}) + payload
		if _, err := FromEncoding(encoded); err == nil {
			t.Errorf("payload %x was accepted", payload)
		}
	}
	// 2^63 needs a ninth byte that says it is positive.
	wide := Make(mustDecimal(t, "9223372036854775808", 19, 0))
	if _, err := FromEncoding(wide.Encoding()); err != nil || wide.Get(0).String() != "9223372036854775808" {
		t.Errorf("2^63 = %v, %v", wide.Get(0), err)
	}
}

// TestDecimalCompare: decimals compare as numbers with each other at any
// scale, with ints, and with floats, exactly.
func TestDecimalCompare(t *testing.T) {
	half := mustDecimal(t, "0.5", 3, 1)
	for _, testCase := range []struct {
		left, right Value
		want        int
	}{
		{half, mustDecimal(t, "0.50", 3, 2), 0},
		{half, mustDecimal(t, "0.51", 3, 2), -1},
		{mustDecimal(t, "-1", 3, 0), half, -1},
		{mustDecimal(t, "3.00", 4, 2), Int(3), 0},
		{Int(4), mustDecimal(t, "3.99", 4, 2), 1},
		{half, Float(0.5), 0},
		{mustDecimal(t, "0.1", 2, 1), Float(0.1), -1}, // the double 0.1 is a little above
		{Float(math.NaN()), half, 1},
		{Float(math.Inf(-1)), half, -1},
		{mustDecimal(t, "99999999999999999999999999999999999999", 38, 0), mustDecimal(t, "0.00000000000000000000000000000000000001", 38, 38), 1},
		{String("a"), half, 1},
		{Null(), half, -1},
	} {
		if got := Compare(testCase.left, testCase.right); got != testCase.want {
			t.Errorf("Compare(%v, %v) = %d, want %d", testCase.left, testCase.right, got, testCase.want)
		}
		if got := Compare(testCase.right, testCase.left); got != -testCase.want {
			t.Errorf("Compare(%v, %v) = %d, want %d", testCase.right, testCase.left, got, -testCase.want)
		}
	}
}

// TestDecimalColumns: a schema keeps a decimal column's precision and scale
// in its JSON, its text and its fingerprint, refuses a decimal with no
// precision, and Diff reports a change of precision as a retype.
func TestDecimalColumns(t *testing.T) {
	schema := MustSchema(Column{Name: "amount", Kind: KindDecimal, Precision: 10, Scale: 2, Nullable: true})
	encoded, err := json.Marshal(schema)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(encoded), `"type":"decimal","precision":10,"scale":2`) {
		t.Errorf("JSON = %s", encoded)
	}
	var back Schema
	if err := json.Unmarshal(encoded, &back); err != nil || !back.Equal(schema) {
		t.Errorf("round trip = %v, %v", back.String(), err)
	}
	if got := schema.String(); got != "amount decimal(10,2)" {
		t.Errorf("String = %q", got)
	}
	wider := MustSchema(Column{Name: "amount", Kind: KindDecimal, Precision: 12, Scale: 2, Nullable: true})
	if wider.Fingerprint() == schema.Fingerprint() {
		t.Error("the precision is not in the fingerprint")
	}
	changes := Diff(schema, wider)
	if len(changes) != 1 || changes[0].Op != RetypeColumn || !strings.Contains(changes[0].String(), "decimal(10,2) -> decimal(12,2)") {
		t.Errorf("Diff = %v", changes)
	}
	for _, column := range []Column{
		{Name: "a", Kind: KindDecimal},
		{Name: "a", Kind: KindDecimal, Precision: 39},
		{Name: "a", Kind: KindDecimal, Precision: 2, Scale: 3},
		{Name: "a", Kind: KindInt, Precision: 2},
	} {
		if _, err := NewSchema(column); err == nil {
			t.Errorf("%+v was accepted", column)
		}
	}
	if _, err := ParseDecimal("1234.5", 5, 2); err == nil {
		t.Error("1234.50 fits DECIMAL(5, 2)")
	}
	if _, err := ParseDecimal("1", 39, 0); err == nil {
		t.Error("DECIMAL(39, 0) is a type")
	}
}
