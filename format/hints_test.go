package format

import (
	"errors"
	"strings"
	"testing"

	"github.com/uhstray-io/stream/row"
)

// mustHints reads hints that the test knows are good.
func mustHints(t *testing.T, text string) []row.Column {
	t.Helper()
	columns, err := ParseHints(text)
	if err != nil {
		t.Fatal(err)
	}
	return columns
}

// A column hinted DECIMAL is read from the digits as written: 38 digits,
// and amounts past the 15 or so significant digits a float64 keeps, come
// through exactly. A float64 would give 12345678901234568 for the second.
func TestJSONDecimalHintsAreExact(t *testing.T) {
	input := `{"id":1,"amount":1234567890123456789012345678.0123456789,"price":12345678901234567.89}
{"id":2,"amount":-0.0000000001,"price":"0.10"}
{"id":3,"amount":1e3,"price":0.105}
{"id":4,"amount":null,"price":7}
`
	reader := JSONRows(strings.NewReader(input), WithHints(mustHints(t, "amount DECIMAL(38, 10), price DECIMAL(19,2)")...))
	rows := readAll(t, reader)
	if got, want := reader.Schema().String(), "id int, amount decimal(38,10), price decimal(19,2)"; got != want {
		t.Fatalf("schema %s, want %s", got, want)
	}
	want := []string{
		"(1, 1234567890123456789012345678.0123456789, 12345678901234567.89)",
		"(2, -0.0000000001, 0.10)",
		"(3, 1000.0000000000, 0.11)", // rounded half away from zero, as CAST does
		"(4, NULL, 7.00)",
	}
	for index, line := range rows {
		if got := line.String(); got != want[index] {
			t.Errorf("row %d: %s, want %s", index, got, want[index])
		}
	}
}

func TestCSVDecimalHintsAreExact(t *testing.T) {
	input := "id,amount,label\n1,1234567890123456789012345678.0123456789,a\n2,-12345678901234567.5,b\n3,,c\n"
	for _, options := range [][]RowsOption{nil, {CSVAllStrings()}} {
		options = append(options, WithHints(mustHints(t, "amount DECIMAL(38,10)")...))
		reader := CSVRows(strings.NewReader(input), options...)
		rows := readAll(t, reader)
		if got := reader.Schema().Column(1).TypeName(); got != "decimal(38,10)" {
			t.Fatalf("amount is %s", got)
		}
		for index, want := range []string{"1234567890123456789012345678.0123456789", "-12345678901234567.5000000000", "NULL"} {
			if got := rows[index].Get(1).String(); got != want {
				t.Errorf("row %d: %s, want %s", index, got, want)
			}
		}
	}
}

// A hint applies to a field that first appears in a later line, too.
func TestHintsApplyToLaterFields(t *testing.T) {
	input := `{"id":1}
{"id":2,"Amount":0.1}
`
	reader := JSONRows(strings.NewReader(input), WithCaseInsensitiveNames(), WithHints(mustHints(t, "amount DECIMAL(5,2)")...))
	rows := readAll(t, reader)
	if got := rows[1].String(); got != "(2, 0.10)" {
		t.Fatalf("got %s", got)
	}
}

// A value that does not fit the hinted type is a bad record, never a
// rounded or a wrapped number.
func TestDecimalsThatDoNotFitAreErrors(t *testing.T) {
	hints := WithHints(mustHints(t, "amount DECIMAL(5,2)")...)
	for name, reader := range map[string]*RowReader{
		"json too large": JSONRows(strings.NewReader(`{"amount":1.5}`+"\n"+`{"amount":1000}`+"\n"), hints),
		"json text":      JSONRows(strings.NewReader(`{"amount":1.5}`+"\n"+`{"amount":"lots"}`+"\n"), hints),
		"json bool":      JSONRows(strings.NewReader(`{"amount":1.5}`+"\n"+`{"amount":true}`+"\n"), hints),
		"csv too large":  CSVRows(strings.NewReader("amount\n1.5\n1000\n"), hints, CSVSampleRows(1)),
	} {
		err := readErr(reader)
		if !errors.Is(err, row.ErrTypeConflict) || !strings.Contains(err.Error(), "decimal(5,2)") {
			t.Errorf("%s: %v", name, err)
		}
	}
}

func TestParseHints(t *testing.T) {
	for text, want := range map[string]string{
		"amount DECIMAL(12, 2)":                       "amount decimal(12,2)",
		"amount decimal(12,2), id BIGINT, ok boolean": "amount decimal(12,2), id int, ok bool",
		"amount DECIMAL":                              "amount decimal(10,0)",
		"amount numeric(5)":                           "amount decimal(5,0)",
		"`my amount` DECIMAL(3,1), `a``b` STRING":     "my amount decimal(3,1), a`b string",
		"  day DATE ,at TIMESTAMP  ":                  "day date, at timestamp",
		"amount DOUBLE":                               "amount float",
	} {
		columns, err := ParseHints(text)
		if err != nil {
			t.Errorf("%q: %v", text, err)
			continue
		}
		schema, err := row.NewSchema(columns...)
		if err != nil {
			t.Fatal(err)
		}
		if got := schema.String(); got != want {
			t.Errorf("%q: %s, want %s", text, got, want)
		}
	}
	for _, text := range []string{"amount", "amount FLOAT", "amount REAL", "amount DECIMAL(39,2)", "amount DECIMAL(2,3)",
		"amount DECIMAL(10,2", "amount DECIMAL(x)", "amount VARCHAR(3)", "`amount DECIMAL", "a BIGINT, a STRING", "amount NULL"} {
		if columns, err := ParseHints(text); err == nil {
			t.Errorf("%q gives %v", text, columns)
		}
	}
}
