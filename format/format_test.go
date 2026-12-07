package format_test

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"iter"
	"math"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/uhstray-io/stream/format"
)

type order struct {
	ID         int64  `json:"id"`
	CustomerID int64  `json:"customer_id"`
	Note       string `json:"note,omitempty"`
}

func decodeAll[T any](t *testing.T, c format.Codec[T], input string) ([]T, error) {
	t.Helper()
	var rows []T
	for row, err := range c.Decode(strings.NewReader(input)) {
		if err != nil {
			return rows, err
		}
		rows = append(rows, row)
	}
	return rows, nil
}

func encode[T any](t *testing.T, c format.Codec[T], rows []T) string {
	t.Helper()
	var buf bytes.Buffer
	if err := c.Encode(&buf, slices.Values(rows)); err != nil {
		t.Fatalf("Encode: %v", err)
	}
	return buf.String()
}

func TestJSONLinesRoundTrip(t *testing.T) {
	c := format.JSONLines[order]()
	if c.Name() != "jsonl" {
		t.Errorf("Name = %q", c.Name())
	}
	rows := []order{{1, 10, ""}, {2, 20, "<b>&\"quoted\"\nnewline"}, {3, 30, "日本"}}
	out := encode(t, c, rows)
	if strings.Count(out, "\n") != 3 || strings.Contains(out, `\u003c`) {
		t.Errorf("encoded:\n%s", out)
	}
	got, err := decodeAll(t, c, out)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(got, rows) {
		t.Errorf("round trip = %+v, want %+v", got, rows)
	}
	empty := encode(t, c, nil)
	if empty != "" {
		t.Errorf("encoding no rows = %q", empty)
	}
}

func TestJSONLinesDecodeLenient(t *testing.T) {
	input := "\n{\"id\":1,\"customer_id\":2,\"extra\":true}\r\n   \n\t{\"id\":2}  \r\n{\"id\":3}"
	got, err := decodeAll(t, format.JSONLines[order](), input)
	if err != nil {
		t.Fatal(err)
	}
	want := []order{{1, 2, ""}, {2, 0, ""}, {3, 0, ""}}
	if !slices.Equal(got, want) {
		t.Errorf("got %+v, want %+v", got, want)
	}
}

func TestJSONLinesErrors(t *testing.T) {
	cases := map[string]int{
		"{\"id\":1}\n{\"id\":\"x\"}\n{\"id\":3}\n": 2,
		"{\"id\":1}\n\n{bad json\n":                3,
		"{\"id\":1} {\"id\":2}\n":                  1,
		"{\"id\":1}\n[1,2]\n":                      2,
	}
	for input, line := range cases {
		rows, err := decodeAll(t, format.JSONLines[order](), input)
		var de *format.DecodeError
		if !errors.As(err, &de) || de.Line != line || de.Format != "jsonl" {
			t.Errorf("input %q: err = %v, want DecodeError at line %d", input, err, line)
			continue
		}
		if len(rows) >= line {
			t.Errorf("input %q: %d rows before the error on line %d", input, len(rows), line)
		}
		if !strings.Contains(err.Error(), "line "+strconv.Itoa(line)) {
			t.Errorf("error %q does not mention the line", err)
		}
	}
}

func TestJSONLinesLongLine(t *testing.T) {
	long := strings.Repeat("x", 1<<20)
	input := fmt.Sprintf("{\"id\":1,\"note\":%q}\n", long)
	got, err := decodeAll(t, format.JSONLines[order](), input)
	if err != nil || len(got) != 1 || got[0].Note != long {
		t.Fatalf("long line: %d rows, %v", len(got), err)
	}
}

func TestDecodeStopsEarly(t *testing.T) {
	reads := 0
	r := readerFunc(func(p []byte) (int, error) {
		reads++
		if reads > 1000 {
			return 0, io.EOF
		}
		return copy(p, "{\"id\":1}\n"), nil
	})
	for range format.JSONLines[order]().Decode(r) {
		break
	}
	if reads > 2 {
		t.Errorf("decoder kept reading after the consumer stopped: %d reads", reads)
	}
}

type readerFunc func([]byte) (int, error)

func (f readerFunc) Read(p []byte) (int, error) { return f(p) }

type errWriter struct{}

func (errWriter) Write([]byte) (int, error) { return 0, errors.New("disk full") }

func TestEncodeWriteError(t *testing.T) {
	rows := slices.Repeat([]order{{ID: 1}}, 20000)
	if err := format.JSONLines[order]().Encode(errWriter{}, slices.Values(rows)); err == nil {
		t.Error("jsonl: write error not reported")
	}
	if err := format.CSV[order]().Encode(errWriter{}, slices.Values(rows)); err == nil {
		t.Error("csv: write error not reported")
	}
}

// Level is a TextMarshaler with a non-string representation.
type Level int

func (l Level) MarshalText() ([]byte, error) {
	switch l {
	case 0:
		return []byte("low"), nil
	case 1:
		return []byte("high"), nil
	}
	return nil, fmt.Errorf("bad level %d", int(l))
}

func (l *Level) UnmarshalText(b []byte) error {
	switch string(b) {
	case "low":
		*l = 0
	case "high":
		*l = 1
	default:
		return fmt.Errorf("unknown level %q", b)
	}
	return nil
}

type Status string

type Base struct {
	Created time.Time `csv:"created"`
	Source  string    `csv:"source"`
}

type record struct {
	Base
	Name    string  `csv:"name"`
	Status  Status  `csv:"status"`
	I8      int8    `csv:"i8"`
	I16     int16   `csv:"i16"`
	I32     int32   `csv:"i32"`
	I64     int64   `csv:"i64"`
	I       int     `csv:"i"`
	U8      uint8   `csv:"u8"`
	U16     uint16  `csv:"u16"`
	U32     uint32  `csv:"u32"`
	U64     uint64  `csv:"u64"`
	U       uint    `csv:"u"`
	F32     float32 `csv:"f32"`
	F64     float64 `csv:"f64"`
	OK      bool    `csv:"ok"`
	Level   Level   `csv:"level"`
	PInt    *int64  `csv:"p_int"`
	PStr    *string `csv:"p_str"`
	PTime   *time.Time
	PLevel  *Level  `csv:"p_level"`
	Skipped string  `csv:"-"`
	private int     //nolint:unused // must be ignored
	Untaged float64 // column named after the field
}

func ptr[T any](v T) *T { return &v }

func sampleRecords() []record {
	ts := time.Date(2026, 12, 7, 10, 30, 0, 123456789, time.FixedZone("x", 3600))
	return []record{
		{
			Base: Base{Created: ts, Source: "a,b \"quoted\"\nline"},
			Name: "full", Status: "active",
			I8: math.MinInt8, I16: math.MinInt16, I32: math.MinInt32, I64: math.MinInt64, I: -1,
			U8: math.MaxUint8, U16: math.MaxUint16, U32: math.MaxUint32, U64: math.MaxUint64, U: 7,
			F32: 1.5, F64: math.Pi, OK: true, Level: 1,
			PInt: ptr(int64(42)), PStr: ptr(""), PTime: ptr(ts.UTC()), PLevel: ptr(Level(0)),
			Untaged: 1e300,
		},
		{
			Base: Base{Created: time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC)},
			Name: "nulls", I8: 1, F64: -0.25, Level: 0,
		},
	}
}

func TestCSVRoundTrip(t *testing.T) {
	for _, opts := range [][]format.CSVOption{
		nil,
		{format.CSVDelimiter(';')},
		{format.CSVDelimiter('\t'), format.CSVCRLF()},
		{format.CSVNoHeader()},
	} {
		c := format.CSV[record](opts...)
		rows := sampleRecords()
		out := encode(t, c, rows)
		got, err := decodeAll(t, c, out)
		if err != nil {
			t.Fatalf("decode %q: %v", out, err)
		}
		if len(got) != len(rows) {
			t.Fatalf("got %d rows, want %d", len(got), len(rows))
		}
		for i := range rows {
			want := rows[i]
			want.Skipped, want.private = "", 0
			// A *string holding "" encodes as an empty cell, which decodes
			// to nil: empty and null are the same in CSV.
			if want.PStr != nil && *want.PStr == "" {
				want.PStr = nil
			}
			if !got[i].Created.Equal(want.Created) {
				t.Errorf("row %d: Created = %v, want %v", i, got[i].Created, want.Created)
			}
			got[i].Created, want.Created = time.Time{}, time.Time{}
			if (got[i].PTime == nil) != (want.PTime == nil) || got[i].PTime != nil && !got[i].PTime.Equal(*want.PTime) {
				t.Errorf("row %d: PTime = %v, want %v", i, got[i].PTime, want.PTime)
			}
			got[i].PTime, want.PTime = nil, nil
			if !reflect.DeepEqual(got[i], want) {
				t.Errorf("row %d (opts %d):\n got %+v\nwant %+v", i, len(opts), got[i], want)
			}
		}
	}
}

func TestCSVHeader(t *testing.T) {
	out := encode(t, format.CSV[order](), []order{{1, 2, "n"}})
	if want := "ID,CustomerID,Note\n1,2,n\n"; out != want {
		t.Errorf("encoded %q, want %q", out, want)
	}
	type tagged struct {
		B string `csv:"b"`
		A int    `csv:"a"`
	}
	c := format.CSV[tagged]()
	// Columns in any order, BOM ignored, missing columns stay zero.
	got, err := decodeAll(t, c, "\uFEFFa,b\n1,x\n2,y\n")
	if err != nil || !slices.Equal(got, []tagged{{"x", 1}, {"y", 2}}) {
		t.Errorf("got %+v, %v", got, err)
	}
	got, err = decodeAll(t, c, "b\nonly\n")
	if err != nil || !slices.Equal(got, []tagged{{"only", 0}}) {
		t.Errorf("missing column: got %+v, %v", got, err)
	}
	// Empty input is no rows; a header alone is no rows.
	for _, in := range []string{"", "a,b\n"} {
		if got, err := decodeAll(t, c, in); err != nil || len(got) != 0 {
			t.Errorf("input %q: %+v, %v", in, got, err)
		}
	}
	// Unknown columns.
	_, err = decodeAll(t, c, "a,b,zzz\n1,x,?\n")
	if err == nil || !strings.Contains(err.Error(), `unknown column "zzz"`) {
		t.Errorf("unknown column: %v", err)
	}
	got, err = decodeAll(t, format.CSV[tagged](format.CSVUnknownColumns(format.IgnoreUnknownColumns)), "zzz,a,b\n?,1,x\n")
	if err != nil || !slices.Equal(got, []tagged{{"x", 1}}) {
		t.Errorf("ignored unknown column: %+v, %v", got, err)
	}
	if _, err := decodeAll(t, c, "a,a\n1,2\n"); err == nil || !strings.Contains(err.Error(), "duplicate") {
		t.Errorf("duplicate header: %v", err)
	}
}

func TestCSVSingleEmptyColumn(t *testing.T) {
	type one struct {
		V string `csv:"v"`
	}
	rows := []one{{""}, {"x"}, {""}}
	for _, opts := range [][]format.CSVOption{nil, {format.CSVNoHeader()}, {format.CSVCRLF()}} {
		c := format.CSV[one](opts...)
		got, err := decodeAll(t, c, encode(t, c, rows))
		if err != nil || !slices.Equal(got, rows) {
			t.Errorf("opts %d: got %+v, %v", len(opts), got, err)
		}
	}
}

func TestCSVDecodeErrors(t *testing.T) {
	type row struct {
		N int       `csv:"n"`
		B bool      `csv:"b"`
		U uint8     `csv:"u"`
		P *int      `csv:"p"`
		L Level     `csv:"l"`
		T time.Time `csv:"t"`
	}
	const header = "n,b,u,p,l,t\n"
	const good = "1,true,2,,low,2026-01-01T00:00:00Z\n"
	cases := []struct {
		input, column string
		line          int
	}{
		{header + good + "x,true,2,,low,2026-01-01T00:00:00Z\n", "n", 3},
		{header + good + good + "1,maybe,2,,low,2026-01-01T00:00:00Z\n", "b", 4},
		{header + "1,true,256,,low,2026-01-01T00:00:00Z\n", "u", 2},
		{header + "1,true,-1,,low,2026-01-01T00:00:00Z\n", "u", 2},
		{header + "1,true,2,1.5,low,2026-01-01T00:00:00Z\n", "p", 2},
		{header + "1,true,2,,medium,2026-01-01T00:00:00Z\n", "l", 2},
		{header + "1,true,2,,low,yesterday\n", "t", 2},
		{header + ",true,2,,low,2026-01-01T00:00:00Z\n", "n", 2},
		{header + "\"multi\nline\",true,2,,low,x\n", "n", 2},
		{header + "1,true\n", "", 2},           // wrong field count
		{header + "1,\"unterminated\n", "", 2}, // bad quoting
	}
	for _, c := range cases {
		_, err := decodeAll(t, format.CSV[row](), c.input)
		var de *format.DecodeError
		if !errors.As(err, &de) {
			t.Errorf("input %q: err = %v, want *DecodeError", c.input, err)
			continue
		}
		if de.Line != c.line || de.Column != c.column || de.Format != "csv" {
			t.Errorf("input %q: got line %d column %q (%v), want line %d column %q",
				c.input, de.Line, de.Column, err, c.line, c.column)
		}
	}
	_, err := decodeAll(t, format.CSV[row](), header+",true,2,,low,2026-01-01T00:00:00Z\n")
	if err == nil || !strings.Contains(err.Error(), "pointer") {
		t.Errorf("empty non-nullable error should suggest a pointer: %v", err)
	}
}

func TestCSVPlanErrors(t *testing.T) {
	type badField struct {
		M map[string]int
	}
	type dupe struct {
		A int `csv:"x"`
		B int `csv:"x"`
	}
	type embeddedPtr struct {
		*Base
		N int
	}
	type noFields struct {
		a int //nolint:unused
	}
	check := func(name string, encErr, decErr error) {
		t.Helper()
		if encErr == nil || decErr == nil {
			t.Errorf("%s: Encode err = %v, Decode err = %v; want both to fail", name, encErr, decErr)
		}
	}
	check("map field", format.CSV[badField]().Encode(io.Discard, slices.Values([]badField{{}})),
		firstErr(format.CSV[badField]().Decode(strings.NewReader("M\nx\n"))))
	check("duplicate", format.CSV[dupe]().Encode(io.Discard, slices.Values([]dupe{{}})),
		firstErr(format.CSV[dupe]().Decode(strings.NewReader("x\n1\n"))))
	check("embedded pointer", format.CSV[embeddedPtr]().Encode(io.Discard, slices.Values([]embeddedPtr{{}})),
		firstErr(format.CSV[embeddedPtr]().Decode(strings.NewReader("N\n1\n"))))
	check("no fields", format.CSV[noFields]().Encode(io.Discard, slices.Values([]noFields{{}})),
		firstErr(format.CSV[noFields]().Decode(strings.NewReader("a\n1\n"))))
	check("not a struct", format.CSV[int]().Encode(io.Discard, slices.Values([]int{1})),
		firstErr(format.CSV[int]().Decode(strings.NewReader("a\n1\n"))))
	check("bad delimiter", format.CSV[order](format.CSVDelimiter('"')).Encode(io.Discard, slices.Values([]order{{}})),
		firstErr(format.CSV[order](format.CSVDelimiter('\n')).Decode(strings.NewReader("ID\n1\n"))))
}

func firstErr[T any](seq iter.Seq2[T, error]) error {
	for _, err := range seq {
		if err != nil {
			return err
		}
	}
	return nil
}

func TestCSVTextMarshalError(t *testing.T) {
	type row struct {
		L Level `csv:"l"`
	}
	err := format.CSV[row]().Encode(io.Discard, slices.Values([]row{{L: 0}, {L: 9}}))
	if err == nil || !strings.Contains(err.Error(), "row 2") || !strings.Contains(err.Error(), "bad level") {
		t.Errorf("err = %v", err)
	}
}

// fuzzRow covers every supported kind of field.
type fuzzRow struct {
	S  string     `csv:"s"`
	I  int16      `csv:"i"`
	U  uint32     `csv:"u"`
	F  float64    `csv:"f"`
	B  bool       `csv:"b"`
	T  *time.Time `csv:"t"`
	P  *int8      `csv:"p"`
	L  Level      `csv:"l"`
	PS *string    `csv:"ps"`
}

// FuzzCSVDecode checks that decoding arbitrary input never panics, that
// errors are *DecodeError, and that rows survive encode-then-decode. The one
// allowed change is the encoding/csv reader's rewriting of "\r\n" to "\n"
// inside quoted fields, so strings are compared after that normalization.
func FuzzCSVDecode(f *testing.F) {
	f.Add("s,i,u,f,b,t,p,l,ps\nx,1,2,3.5,true,2026-01-02T03:04:05Z,-7,high,\n")
	f.Add("s,i,u,f,b,t,p,l,ps\n\"a,\"\"b\"\"\nc\",-32768,4294967295,NaN,false,,,low,q\n")
	f.Add("l,s\nlow,\n")
	f.Add("\uFEFFs\n\"\"\n\n")
	f.Add("s,s\n1,2\n")
	f.Add("i\n99999\n")
	f.Add("f\n1e400\n")
	f.Add("s\n\"unterminated\n")
	f.Add("t\n2026-13-45T99:99:99Z\n")
	f.Add("s\r\na\rb\r\n")
	f.Add("s\n\"\r\r\n\"\n")
	codec := format.CSV[fuzzRow](format.CSVUnknownColumns(format.IgnoreUnknownColumns))
	f.Fuzz(func(t *testing.T, input string) {
		var rows []fuzzRow
		for row, err := range codec.Decode(strings.NewReader(input)) {
			if err != nil {
				var de *format.DecodeError
				if !errors.As(err, &de) {
					t.Fatalf("error is not a *DecodeError: %v", err)
				}
				return
			}
			rows = append(rows, row)
		}
		var buf bytes.Buffer
		if err := codec.Encode(&buf, slices.Values(rows)); err != nil {
			t.Fatalf("encode decoded rows: %v", err)
		}
		again, err := decodeAll(t, codec, buf.String())
		if err != nil {
			t.Fatalf("decode own output %q: %v", buf.String(), err)
		}
		if len(again) != len(rows) {
			t.Fatalf("row count changed: %d -> %d\ninput %q\nencoded %q", len(rows), len(again), input, buf.String())
		}
		// Compare through the encoding, which also makes NaN compare equal.
		want := encode(t, codec, normalizeNewlines(rows))
		got := encode(t, codec, normalizeNewlines(again))
		if got != want {
			t.Fatalf("round trip changed rows:\nwant %q\ngot  %q", want, got)
		}
	})
}

func normalizeNewlines(rows []fuzzRow) []fuzzRow {
	norm := func(s string) string {
		for strings.Contains(s, "\r\n") {
			s = strings.ReplaceAll(s, "\r\n", "\n")
		}
		return s
	}
	out := slices.Clone(rows)
	for i := range out {
		out[i].S = norm(out[i].S)
		if out[i].PS != nil {
			out[i].PS = ptr(norm(*out[i].PS))
		}
	}
	return out
}

// FuzzJSONLinesDecode checks that decoding arbitrary input never panics and
// that errors are *DecodeError.
func FuzzJSONLinesDecode(f *testing.F) {
	f.Add("{\"id\":1}\n{\"id\":2,\"note\":\"x\"}\n")
	f.Add("\n\n{\"id\":")
	f.Add("[]\nnull\n")
	codec := format.JSONLines[order]()
	f.Fuzz(func(t *testing.T, input string) {
		var rows []order
		for row, err := range codec.Decode(strings.NewReader(input)) {
			if err != nil {
				var de *format.DecodeError
				if !errors.As(err, &de) || de.Line < 1 {
					t.Fatalf("bad error: %v", err)
				}
				return
			}
			rows = append(rows, row)
		}
		var buf bytes.Buffer
		if err := codec.Encode(&buf, slices.Values(rows)); err != nil {
			t.Fatal(err)
		}
		again, err := decodeAll(t, codec, buf.String())
		if err != nil || !slices.Equal(again, rows) {
			t.Fatalf("round trip: %v\n%+v\n%+v", err, rows, again)
		}
	})
}
