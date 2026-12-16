package format

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"math"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/uhstray-io/stream/row"
)

func readAll(t *testing.T, rr *RowReader) []row.Row {
	t.Helper()
	var rows []row.Row
	for r, err := range rr.All() {
		if err != nil {
			t.Fatalf("read: %v", err)
		}
		rows = append(rows, r)
	}
	return rows
}

func readErr(rr *RowReader) error {
	for _, err := range rr.All() {
		if err != nil {
			return err
		}
	}
	return nil
}

func wantLine(t *testing.T, err error, line int, target error) {
	t.Helper()
	var de *DecodeError
	if !errors.As(err, &de) || de.Line != line {
		t.Fatalf("err = %v, want a DecodeError at line %d", err, line)
	}
	if target != nil && !errors.Is(err, target) {
		t.Fatalf("err = %v, want %v", err, target)
	}
}

func TestJSONRowsInference(t *testing.T) {
	in := `{"i":1,"f":1.5,"b":true,"s":"x","n":null,"o":{"a": [1, 2]},"arr":[ ],"e":"tab\tq\"é 日本","big":123456789012345678901234,"one":1.0,"neg":-0,"exp":1e400}
` + "\r\n\n" + `{"i":2}`
	rr := JSONRows(strings.NewReader(in))
	rows := readAll(t, rr)
	s := rr.Schema()
	if got := s.String(); got != "i int, f float, b bool, s string, n null, o string, arr string, e string, big float, one float, neg int, exp float" {
		t.Fatalf("schema = %s", got)
	}
	want := row.Make(row.Int(1), row.Float(1.5), row.Bool(true), row.String("x"), row.Null(),
		row.String(`{"a":[1,2]}`), row.String(`[]`), row.String("tab\tq\"é 日本"),
		row.Float(123456789012345678901234), row.Float(1), row.Int(0), row.Float(math.Inf(1)))
	if len(rows) != 2 || rows[0] != want || rows[1] != row.Make(row.Int(2)) {
		t.Fatalf("rows = %v\nwant %v", rows, want)
	}
	if c := rr.Changes(); len(c) != 12 || row.MaxImpact(c) != row.ImpactAppend || rr.Changes() != nil {
		t.Fatalf("changes = %v", c)
	}
}

func TestJSONRowsEvolution(t *testing.T) {
	// null-then-typed, int-then-float, a new field on "day 2".
	in := `{"id":1,"v":null,"p":1}
{"id":2,"v":"x","p":2.5}
{"id":3,"v":"y","p":3,"seq":7}
`
	rr := JSONRows(strings.NewReader(in))
	rows := readAll(t, rr)
	if s := rr.Schema().String(); s != "id int, v string, p float, seq int" {
		t.Fatalf("schema = %s", s)
	}
	want := []row.Row{
		row.Make(row.Int(1), row.Null(), row.Int(1)), // built before the widening: still Int
		row.Make(row.Int(2), row.String("x"), row.Float(2.5)),
		row.Make(row.Int(3), row.String("y"), row.Float(3), row.Int(7)),
	}
	if !slices.Equal(rows, want) {
		t.Fatalf("rows = %v", rows)
	}
	changes := rr.Changes()
	var impacts []string
	for _, c := range changes {
		impacts = append(impacts, c.Op.String()+"/"+c.Impact.String())
	}
	got := strings.Join(impacts, ",")
	if got != "add column/append,add column/append,add column/append,widen column/append,widen column/widen,add column/append" {
		t.Fatalf("changes = %s", got)
	}
	// Day 2 read with day 1's schema: old rows keep their identity.
	day1 := JSONRows(strings.NewReader(`{"id":1,"v":"a"}`))
	r1 := readAll(t, day1)[0]
	day2 := JSONRows(strings.NewReader(`{"id":1,"v":"a","seq":null}`+"\n"+`{"seq":5,"id":2}`), WithSchema(day1.Schema()))
	r2 := readAll(t, day2)
	if r2[0] != r1 || day2.Schema().String() != "id int, v string, seq null" && day2.Schema().String() != "id int, v string, seq int" {
		t.Fatalf("day2: %v %s", r2, day2.Schema())
	}
	if r2[1] != row.Make(row.Int(2), row.Null(), row.Int(5)) {
		t.Fatalf("day2 row = %v", r2[1])
	}
}

func TestJSONRowsModes(t *testing.T) {
	base := row.MustSchema(
		row.Column{Name: "id", Kind: row.KindInt, Nullable: true},
		row.Column{Name: "name", Kind: row.KindString, Nullable: true},
		row.Column{Name: "at", Kind: row.KindTimestamp, Nullable: true},
	)
	t.Run("fail on new columns", func(t *testing.T) {
		rr := JSONRows(strings.NewReader("{\"id\":1}\n\n{\"id\":2,\"x\":1}\n"), WithSchema(base), WithEvolution(row.FailOnNewColumns))
		wantLine(t, readErr(rr), 3, row.ErrNewColumn)
	})
	t.Run("type conflict", func(t *testing.T) {
		rr := JSONRows(strings.NewReader(`{"name":5}`), WithSchema(base))
		wantLine(t, readErr(rr), 1, row.ErrTypeConflict)
		rr = JSONRows(strings.NewReader(`{"at":"not a time"}`), WithSchema(base))
		wantLine(t, readErr(rr), 1, row.ErrTypeConflict)
	})
	t.Run("none", func(t *testing.T) {
		rr := JSONRows(strings.NewReader(`{"id":1,"x":1,"y":{"a":1}}`+"\n"+`{"x":2,"id":2}`), WithSchema(base), WithEvolution(row.NoEvolution))
		rows := readAll(t, rr)
		if !rr.Schema().Equal(base) || rows[0] != row.Make(row.Int(1)) || rows[1] != row.Make(row.Int(2)) {
			t.Fatalf("none: %v %s", rows, rr.Schema())
		}
		rr = JSONRows(strings.NewReader(`{"id":1.5}`), WithSchema(base), WithEvolution(row.NoEvolution))
		wantLine(t, readErr(rr), 1, row.ErrTypeConflict)
	})
	t.Run("rescue", func(t *testing.T) {
		in := `{"id":1,"x":{"k": 1},"name":5,"at":"2026-12-07T10:00:00Z"}
{"id":2.5,"name":"ok","x":true}
{"id":3}
`
		rr := JSONRows(strings.NewReader(in), WithSchema(base), WithEvolution(row.Rescue))
		rows := readAll(t, rr)
		if s := rr.Schema().String(); s != "id float, name string, at timestamp, _rescued_data string" {
			t.Fatalf("schema = %s", s)
		}
		ts := row.Timestamp(time.Date(2026, 12, 7, 10, 0, 0, 0, time.UTC))
		want := []row.Row{
			// A conflict is rescued at once; a new field after the evolve.
			row.Make(row.Int(1), row.Null(), ts, row.String(`{"name":5,"x":{"k":1}}`)),
			row.Make(row.Float(2.5), row.String("ok"), row.Null(), row.String(`{"x":true}`)),
			row.Make(row.Float(3)), // id is Float now
		}
		if !slices.Equal(rows, want) {
			t.Fatalf("rows = %v\nwant %v", rows, want)
		}
	})
	t.Run("case insensitive", func(t *testing.T) {
		rr := JSONRows(strings.NewReader(`{"ID":1,"Name":"a"}`), WithSchema(base), WithCaseInsensitiveNames())
		rows := readAll(t, rr)
		if rows[0] != row.Make(row.Int(1), row.String("a")) || rr.Schema().Len() != 3 {
			t.Fatalf("fold: %v %s", rows, rr.Schema())
		}
	})
}

func TestJSONRowsEdgeCases(t *testing.T) {
	// Escaped names, duplicate keys (last wins), a line longer than the buffer.
	long := strings.Repeat("é", 50000)
	in := `{"name":"a","name":"b","n":1,"n":2}` + "\n" + `{"name":"` + long + `"}`
	rr := JSONRows(strings.NewReader(in))
	rows := readAll(t, rr)
	if rr.Schema().String() != "name string, n int" || rows[0] != row.Make(row.String("b"), row.Int(2)) || rows[1].Get(0).Str() != long {
		t.Fatalf("edge: %s %v", rr.Schema(), rows[0])
	}
	for _, c := range []struct {
		in   string
		line int
	}{
		{"{\"a\":1}\n[1]\n", 2},
		{"{\"a\":1}\n{\"a\":2} {\"a\":3}\n", 2},
		{"\n\n{\"a\":", 3},
		{"{\"a\":\"\xff\"}", 1},
		{"{\"a\":1}\n{\"a\":true}", 2},
		{"7", 1},
	} {
		err := readErr(JSONRows(strings.NewReader(c.in)))
		wantLine(t, err, c.line, nil)
	}
	rr = JSONRows(strings.NewReader(""))
	if _, err := rr.Next(); !errors.Is(err, io.EOF) {
		t.Fatalf("empty: %v", err)
	}
	// Declared Bytes and Date columns parse strings.
	s := row.MustSchema(row.Column{Name: "b", Kind: row.KindBytes}, row.Column{Name: "d", Kind: row.KindDate})
	rows = readAll(t, JSONRows(strings.NewReader(`{"b":"qwE=","d":"2026-12-07"}`), WithSchema(s)))
	if rows[0].Get(0).Str() != "\xab\x01" || rows[0].Get(1).Time() != time.Date(2026, 12, 7, 0, 0, 0, 0, time.UTC) {
		t.Fatalf("bytes/date: %v", rows[0])
	}
}

func TestJSONRowsWriteRoundTrip(t *testing.T) {
	in := `{"id":1,"s":"a\"b","f":2.5,"o":{"x":1},"t":true}
{"id":2,"s":null,"f":-1,"o":[1],"t":false}
`
	rr := JSONRows(strings.NewReader(in))
	rows := readAll(t, rr)
	var buf bytes.Buffer
	if err := WriteJSONRows(&buf, rr.Schema(), slices.Values(rows)); err != nil {
		t.Fatal(err)
	}
	want := `{"id":1,"s":"a\"b","f":2.5,"o":"{\"x\":1}","t":true}
{"id":2,"s":null,"f":-1,"o":"[1]","t":false}
`
	if buf.String() != want {
		t.Fatalf("written:\n%s", buf.String())
	}
	back := readAll(t, JSONRows(&buf, WithSchema(rr.Schema())))
	if !slices.Equal(back, rows) {
		t.Fatalf("round trip: %v vs %v", back, rows)
	}
	if err := WriteJSONRows(io.Discard, row.MustSchema(), slices.Values(rows)); err == nil {
		t.Fatal("too-wide row accepted")
	}
}

func TestCSVRows(t *testing.T) {
	in := "\uFEFFid,price,ok,name,empty\n1,2,true,a,\n2,2.5,FALSE,,\n3,,true,\"x,y\",\n"
	rr := CSVRows(strings.NewReader(in))
	rows := readAll(t, rr)
	if s := rr.Schema().String(); s != "id int, price float, ok bool, name string, empty null" {
		t.Fatalf("schema = %s", s)
	}
	want := []row.Row{
		row.Make(row.Int(1), row.Float(2), row.Bool(true), row.String("a")),
		row.Make(row.Int(2), row.Float(2.5), row.Bool(false)),
		row.Make(row.Int(3), row.Null(), row.Bool(true), row.String("x,y")),
	}
	if !slices.Equal(rows, want) {
		t.Fatalf("rows = %v", rows)
	}

	rr = CSVRows(strings.NewReader(in), CSVAllStrings())
	rows = readAll(t, rr)
	if rr.Schema().String() != "id string, price string, ok string, name string, empty string" || rows[1].Get(2).Str() != "FALSE" {
		t.Fatalf("all strings: %s %v", rr.Schema(), rows)
	}

	// Widening after the sample, then a conflict with its line number.
	rr = CSVRows(strings.NewReader("a;b\n1;x\n2.5;y\nnope;z\n"), CSVSampleRows(1), CSVDelimiter(';'))
	r1, _ := rr.Next()
	r2, _ := rr.Next()
	if r1 != row.Make(row.Int(1), row.String("x")) || r2 != row.Make(row.Float(2.5), row.String("y")) || rr.Schema().String() != "a float, b string" {
		t.Fatalf("widen: %v %v %s", r1, r2, rr.Schema())
	}
	if c := rr.Changes(); row.MaxImpact(c) != row.ImpactWiden {
		t.Fatalf("changes = %v", c)
	}
	_, err := rr.Next()
	wantLine(t, err, 4, row.ErrTypeConflict)

	// Rescue: conflicts and unknown header columns go to _rescued_data.
	s := row.MustSchema(row.Column{Name: "a", Kind: row.KindInt, Nullable: true})
	rr = CSVRows(strings.NewReader("extra,a\nq,1\n,oops\n"), WithSchema(s), WithEvolution(row.Rescue))
	rows = readAll(t, rr)
	if rr.Schema().String() != "a int, _rescued_data string" ||
		rows[0] != row.Make(row.Int(1), row.String(`{"extra":"q"}`)) ||
		rows[1] != row.Make(row.Null(), row.String(`{"a":"oops"}`)) {
		t.Fatalf("rescue: %s %v", rr.Schema(), rows)
	}

	// Errors.
	for _, c := range []struct {
		in    string
		line  int
		opts  []RowsOption
		match error
	}{
		{"a,a\n1,2\n", 1, nil, nil},
		{"a,b\n1,2\n3\n", 3, nil, nil},
		{"a\n1\n", 1, []RowsOption{WithSchema(row.MustSchema(row.Column{Name: "b"})), WithEvolution(row.FailOnNewColumns)}, row.ErrNewColumn},
		{"a,b\n1,\"x\n", 2, nil, nil},
	} {
		wantLine(t, readErr(CSVRows(strings.NewReader(c.in), c.opts...)), c.line, c.match)
	}

	// Header only, and empty input.
	rr = CSVRows(strings.NewReader("a,b\n"))
	if len(readAll(t, rr)) != 0 || rr.Schema().String() != "a null, b null" {
		t.Fatalf("header only: %s", rr.Schema())
	}
	rr = CSVRows(strings.NewReader(""))
	if _, err := rr.Next(); !errors.Is(err, io.EOF) || rr.Schema().Len() != 0 {
		t.Fatalf("empty: %v", err)
	}
	// Header order differs from the schema; "inf" and "nan" are text.
	s = row.MustSchema(row.Column{Name: "b", Kind: row.KindString, Nullable: true}, row.Column{Name: "a", Kind: row.KindInt, Nullable: true})
	rr = CSVRows(strings.NewReader("a,b,c\n1,2,inf\n"), WithSchema(s))
	rows = readAll(t, rr)
	if rows[0] != row.Make(row.String("2"), row.Int(1), row.String("inf")) {
		t.Fatalf("order: %v %s", rows, rr.Schema())
	}
}

func TestParseIntBytes(t *testing.T) {
	for _, c := range []struct {
		in string
		v  int64
		ok bool
	}{
		{"0", 0, true}, {"-0", 0, true}, {"+5", 5, true}, {"9223372036854775807", math.MaxInt64, true},
		{"-9223372036854775808", math.MinInt64, true}, {"9223372036854775808", 0, false},
		{"-9223372036854775809", 0, false}, {"99999999999999999999", 0, false}, {"", 0, false},
		{"-", 0, false}, {"1.0", 0, false}, {"1e3", 0, false}, {"12a", 0, false},
	} {
		v, ok := parseIntBytes([]byte(c.in))
		if v != c.v || ok != c.ok {
			t.Errorf("parseIntBytes(%q) = %d, %v", c.in, v, ok)
		}
	}
}

func FuzzJSONRows(f *testing.F) {
	f.Add(`{"a":1,"b":"x"}` + "\n" + `{"a":2.5,"c":{"d":[1,2]}}`)
	f.Add(`{"a":null}` + "\n" + `{"a":"é\n"}`)
	f.Add(`{"a":1}{"b":2}`)
	f.Add("{\"a\":123456789012345678901234567890,\"a\":true}\n\n")
	f.Fuzz(func(t *testing.T, in string) {
		for _, mode := range []row.Evolution{row.AddNewColumns, row.Rescue, row.NoEvolution} {
			rr := JSONRows(strings.NewReader(in), WithEvolution(mode))
			for r, err := range rr.All() {
				if err != nil {
					var de *DecodeError
					if !errors.As(err, &de) || de.Line < 1 {
						t.Fatalf("error without line: %v", err)
					}
					break
				}
				if r.Len() > rr.Schema().Len() {
					t.Fatalf("row %v wider than schema %s", r, rr.Schema())
				}
				if _, err := row.FromEncoding(r.Encoding()); err != nil {
					t.Fatalf("invalid row: %v", err)
				}
				for i, v := range r.All() {
					if col := rr.Schema().Column(i).Kind; !row.Fits(col, v.Kind()) && !(mode == row.AddNewColumns && col == row.KindFloat) {
						t.Fatalf("value %v (%s) in %s column", v, v.Kind(), col)
					}
				}
			}
		}
	})
}

// benchJSON returns n JSON Lines rows of 10 fields each.
func benchJSON(n int) []byte {
	var b bytes.Buffer
	for i := range n {
		fmt.Fprintf(&b, `{"id":%d,"user":"user_%06d","price":%d.99,"active":%t,"day":"2026-12-%02d","count":%d,"event":"click","ref":null,"url":"https://example.com/a/b?q=%d","ts":%d}`+"\n",
			i, i%5000, i%100, i%2 == 0, i%28+1, i%1000, i, 1733500000+i)
	}
	return b.Bytes()
}

func BenchmarkJSONRows(b *testing.B) {
	data := benchJSON(10000)
	b.SetBytes(int64(len(data)))
	b.ReportAllocs()
	rows := 0
	for b.Loop() {
		rr := JSONRows(bytes.NewReader(data))
		for {
			_, err := rr.Next()
			if err != nil {
				break
			}
			rows++
		}
	}
	b.ReportMetric(float64(rows)/b.Elapsed().Seconds(), "rows/s")
}

func BenchmarkCSVRows(b *testing.B) {
	var buf bytes.Buffer
	buf.WriteString("id,user,price,active,day,count,event,ref,url,ts\n")
	for i := range 10000 {
		fmt.Fprintf(&buf, "%d,user_%06d,%d.99,%t,2026-12-%02d,%d,click,,https://example.com/a/b?q=%d,%d\n",
			i, i%5000, i%100, i%2 == 0, i%28+1, i%1000, i, 1733500000+i)
	}
	data := buf.Bytes()
	b.SetBytes(int64(len(data)))
	b.ReportAllocs()
	rows := 0
	for b.Loop() {
		rr := CSVRows(bytes.NewReader(data))
		for {
			_, err := rr.Next()
			if err != nil {
				break
			}
			rows++
		}
	}
	b.ReportMetric(float64(rows)/b.Elapsed().Seconds(), "rows/s")
}

// parseNumberBeforeTheSyntaxCheck is parseNumber as it was before the
// syntax check was added: it asked strconv.ParseFloat whether the text is a
// number, and paid an allocated error for every cell that is not. It is
// kept here as the reference the fast path must agree with exactly.
func parseNumberBeforeTheSyntaxCheck(text string) (float64, bool) {
	if text == "" {
		return 0, false
	}
	lead := text[0]
	if lead == '-' || lead == '+' {
		if len(text) == 1 {
			return 0, false
		}
		lead = text[1]
	}
	if (lead < '0' || lead > '9') && lead != '.' {
		return 0, false
	}
	if strings.ContainsAny(text, "xXpP_") {
		return 0, false
	}
	value, err := strconv.ParseFloat(text, 64)
	if err != nil && !errors.Is(err, strconv.ErrRange) {
		return 0, false
	}
	return value, true
}

func TestParseNumberMatchesTheReference(t *testing.T) {
	cases := []string{
		"", " ", "0", "-0", "+0", "1", "12345", "-12", "+12", ".", ".5", "-.5", "5.", "5.0",
		"1.5e3", "1.5E-3", "1e", "1e+", "1e5", "0e0", "1_000", "0x1p4", "inf", "+Inf", "NaN",
		"nan", "1.2.3", "2026-12-01", "1-2", "12abc", "abc", "１２３", "1e400", "-1e400",
		"1e-400", "00123", "0.0000000000000000000001", "9223372036854775808",
		"18446744073709551616", ".e3", "+.e3", "1.e3", "-", "+", "--1", "1,000", " 1", "1 ",
		"\t1", "1\n", "1.5f", "E3", ".5E3", "0.", "000.000", "+1.5e+3", "1e+5", "1E5",
	}
	for digits := range 64 {
		cases = append(cases, strconv.Itoa(digits)+"."+strconv.Itoa(digits*7))
	}
	for _, text := range cases {
		gotValue, gotOK := parseNumber(text)
		wantValue, wantOK := parseNumberBeforeTheSyntaxCheck(text)
		if gotOK != wantOK || (gotOK && gotValue != wantValue && !(gotValue != gotValue && wantValue != wantValue)) {
			t.Errorf("parseNumber(%q) = %v, %v; reference = %v, %v", text, gotValue, gotOK, wantValue, wantOK)
		}
	}
}

func FuzzParseNumber(f *testing.F) {
	for _, seed := range []string{"1.5", "2026-12-01", "1e400", ".5", "0x1p4", "1_0", "+", "1e"} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, text string) {
		gotValue, gotOK := parseNumber(text)
		wantValue, wantOK := parseNumberBeforeTheSyntaxCheck(text)
		if gotOK != wantOK {
			t.Fatalf("parseNumber(%q) ok = %v, reference ok = %v", text, gotOK, wantOK)
		}
		if gotOK && gotValue != wantValue && !(gotValue != gotValue && wantValue != wantValue) {
			t.Fatalf("parseNumber(%q) = %v, reference = %v", text, gotValue, wantValue)
		}
	})
}
