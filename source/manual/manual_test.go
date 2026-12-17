package manual_test

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/uhstray-io/stream/plan"
	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/source/manual"
)

// source makes the source of a text that must be good.
func source(t *testing.T, text string) *manual.Source {
	t.Helper()
	made, err := manual.New("countries_manual", text)
	if err != nil {
		t.Fatal(err)
	}
	return made
}

// all reads every row, as text.
func all(t *testing.T, from *manual.Source) []string {
	t.Helper()
	upto, err := from.Latest(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}
	batch, err := from.Read(t.Context(), nil, upto)
	if err != nil {
		t.Fatal(err)
	}
	return rowsOf(batch)
}

func rowsOf(batch plan.Batch) []string {
	var lines []string
	for _, change := range batch.Rows {
		var cells []string
		for index := range batch.Schema.Len() {
			cells = append(cells, change.Row.Get(index).String())
		}
		lines = append(lines, fmt.Sprintf("%s x%d", strings.Join(cells, "|"), change.Weight))
	}
	return lines
}

func types(t *testing.T, from *manual.Source) string {
	t.Helper()
	schema, err := from.Schema(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	var parts []string
	for _, column := range schema.Columns() {
		parts = append(parts, column.Name+" "+column.Kind.String())
	}
	return strings.Join(parts, ", ")
}

func TestRows(t *testing.T) {
	cases := []struct {
		name, text, types string
		rows              []string
	}{
		{"plain", "code,name\nUS,United States\nFR,France", "code string, name string",
			[]string{"US|United States x1", "FR|France x1"}},
		{"a newline at each end", "\ncode,name\nUS,x\n\n", "code string, name string", []string{"US|x x1"}},
		{"windows line ends and a byte order mark", "\uFEFFcode,name\r\nUS,x\r\n", "code string, name string", []string{"US|x x1"}},
		{"quoted cells", "code,note\n1,\"a, \"\"b\"\"\nand c\"\n2,d", "code int, note string",
			[]string{"1|a, \"b\"\nand c x1", "2|d x1"}},
		{"types", "whole,part,flag\n1,1.5,true\n-2,3,FALSE", "whole int, part float, flag bool",
			[]string{"1|1.5|true x1", "-2|3.0|false x1"}},
		{"empty cells", "code,size\nUS,\n,3", "code string, size int", []string{"US|NULL x1", "NULL|3 x1"}},
		{"only a header", "code,name", "code null, name null", nil},
		{"digits a number would lose",
			"zip,phone,long,zero,part\n02134,+15551234,12345678901234567890,0,0.5\n10001,1,1,-1,-0.25",
			"zip string, phone string, long string, zero int, part float",
			[]string{"02134|+15551234|12345678901234567890|0|0.5 x1", "10001|1|1|-1|-0.25 x1"}},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			made := source(t, test.text)
			if got := types(t, made); got != test.types {
				t.Errorf("columns %s, want %s", got, test.types)
			}
			if got := all(t, made); !slices.Equal(got, test.rows) {
				t.Errorf("rows %q, want %q", got, test.rows)
			}
		})
	}
}

// A type is taken from every row: one that does not fit is never found
// later, at a row past a sample.
func TestTypeOfALateRow(t *testing.T) {
	var text strings.Builder
	text.WriteString("id\n")
	for number := range 5000 {
		fmt.Fprintln(&text, number)
	}
	text.WriteString("last")
	made := source(t, text.String())
	if got := types(t, made); got != "id string" {
		t.Errorf("columns %s, want id string", got)
	}
	if got := len(all(t, made)); got != 5001 {
		t.Errorf("%d rows, want 5001", got)
	}
}

func TestMalformed(t *testing.T) {
	cases := []struct{ name, text, want string }{
		{"nothing", "", "the CSV text is empty"},
		{"blank lines", "\n\r\n", "the CSV text is empty"},
		{"a name twice", "code,name,code\n1,2,3", `two columns are named "code"`},
		{"no name", "code,\n1,2", "column 2 of the header has no name"},
		{"spaces around a name", "code, name\n1,2", `the column name " name" has spaces around it`},
		{"a short row", "code,name\nUS,x\nFR", "line 3: the row has 1 cells, and the header has 2"},
		{"a long row", "code,name\nUS,x,y", "line 2: the row has 3 cells, and the header has 2"},
		{"an open quote", "code,name\nUS,\"x", "line 2: "},
		{"a quote inside a cell", "code,name\nUS,x\"y", "line 2: "},
		{"the same row twice", "code,note\nUS,\"a\nb\"\nFR,c\nUS,\"a\nb\"", "line 5: this row is the same as the one on line 2"},
		{"the same number twice", "rate\n1\n1.5\n1.0", "line 4: this row is the same as the one on line 2"},
		{"too long", "code\n" + strings.Repeat("x", manual.MaxBytes), "more than the 65536 bytes"},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			_, err := manual.New("bad_manual", test.text)
			if err == nil || !strings.Contains(err.Error(), test.want) {
				t.Fatalf("error %v, want %q in it", err, test.want)
			}
		})
	}
}

func TestLongestText(t *testing.T) {
	made := source(t, "code\n"+strings.Repeat("x", manual.MaxBytes-len("code\n")))
	if got := len(all(t, made)); got != 1 {
		t.Errorf("%d rows, want 1", got)
	}
}

// The source describes itself by its rows, so the same rows written another
// way are the same source, and any change to them is another one.
func TestDescribesItsRows(t *testing.T) {
	base := source(t, "code,size\nUS,1\nFR,2")
	if other := source(t, "code,size\nUS,01\nFR,2"); other.String() == base.String() {
		t.Error("01 is text, so its column has another type, but the sources describe themselves the same way")
	}
	if same := source(t, "\n\"code\",size\r\n\"US\",1\r\nFR,\"2\"\r\n"); same.String() != base.String() {
		t.Errorf("the same rows: %s and %s", base, same)
	}
	for _, edited := range []string{
		"code,size\nUS,1\nFR,3", "code,size\nUS,1", "code,wide\nUS,1\nFR,2", "code,size\nUS,1\nFR,2.5",
		"size,code\n1,US\n2,FR", "code,size\nUS,1\nFR,2\nDE,", "code,size\nUS1,\nFR,2",
	} {
		if source(t, edited).String() == base.String() {
			t.Errorf("%q describes itself as %q does", edited, "code,size\nUS,1\nFR,2")
		}
	}
	if text := base.String(); strings.Contains(text, "US") {
		t.Errorf("%s holds the rows", text)
	}
}

func TestOffsets(t *testing.T) {
	made := source(t, "code\nUS\nFR")
	upto, _ := made.Latest(t.Context(), nil)
	if again, _ := made.Latest(t.Context(), upto); string(again) != string(upto) {
		t.Errorf("the latest offset moved from %q to %q", upto, again)
	}
	// What a reader does to a batch must not reach the next read.
	first, err := made.Read(t.Context(), nil, upto)
	if err != nil {
		t.Fatal(err)
	}
	first.Rows[0].Weight = 7
	if got := all(t, made); !slices.Equal(got, []string{"US x1", "FR x1"}) {
		t.Errorf("a second read gives %q", got)
	}
	none, err := made.Read(t.Context(), upto, upto)
	if err != nil || len(none.Rows) != 0 || none.Schema == nil {
		t.Errorf("after its own offset it gives %d rows, schema %v, error %v", len(none.Rows), none.Schema, err)
	}

	edited := source(t, "code\nUS")
	for _, span := range [][2][]byte{{nil, upto}, {upto, upto}} {
		if _, err := edited.Read(t.Context(), span[0], span[1]); !errors.Is(err, manual.ErrRowsChanged) {
			t.Errorf("a read from %q to %q after an edit: error %v", span[0], span[1], err)
		}
	}
	now, _ := edited.Latest(t.Context(), upto)
	if _, err := edited.Read(t.Context(), upto, now); !errors.Is(err, manual.ErrRowsChanged) {
		t.Errorf("a read over an edit: error %v", err)
	}
}

func TestSampleRead(t *testing.T) {
	made := source(t, "code\nUS\nFR\nDE")
	cases := []struct {
		rows      int
		bytes     int64
		want      int
		truncated bool
	}{{10, 1 << 20, 3, false}, {3, 1 << 20, 3, false}, {2, 1 << 20, 2, true}, {10, 1, 1, true}}
	for _, test := range cases {
		sample, err := made.SampleRead(t.Context(), test.rows, test.bytes)
		if err != nil || len(sample.Batch.Rows) != test.want || sample.Truncated != test.truncated || sample.Batch.Schema == nil {
			t.Errorf("a sample of %d rows and %d bytes: %d rows, truncated %t, error %v",
				test.rows, test.bytes, len(sample.Batch.Rows), sample.Truncated, err)
		}
	}
}

func FuzzNew(fuzz *testing.F) {
	for _, seed := range []string{"a,b\n1,2", "a\n\"\"", "\uFEFFa\n+1\n01", "a\n\"x\ny\"\r\n", ",\n", "a,b\n,", "a\n1e999"} {
		fuzz.Add(seed)
	}
	fuzz.Fuzz(func(t *testing.T, text string) {
		made, err := manual.New("fuzz_manual", text)
		if err != nil {
			return
		}
		again, err := manual.New("fuzz_manual", text)
		if err != nil || again.String() != made.String() {
			t.Fatalf("a second reading differs: %v, %s and %s", err, made, again)
		}
		upto, _ := made.Latest(t.Context(), nil)
		batch, err := made.Read(t.Context(), nil, upto)
		if err != nil {
			t.Fatal(err)
		}
		seen := map[row.Row]bool{}
		for _, change := range batch.Rows {
			if seen[change.Row] || change.Weight != 1 || change.Row.Len() > batch.Schema.Len() {
				t.Fatalf("row %s x%d of %s", change.Row, change.Weight, batch.Schema)
			}
			seen[change.Row] = true
		}
	})
}
