package format

import (
	"bytes"
	"fmt"
	"strings"
	"testing"
)

// Allocation ceilings for the dynamic row readers.
//
// A decoder's floor is one allocation per row: a row.Row is an immutable
// byte string, so building one allocates it. Everything above that floor is
// the decoder's own overhead, and these tests hold it down.
//
// Each ceiling is a slope, not a total: the readers pay a fixed cost per
// file (the header, the type sample, the name cache) that a total would
// hide behind the row count. Decoding four times the rows must not cost
// four times the fixed cost, so the slope between two row counts is the
// per-row figure, and it is what a regression moves. Allocation counts are
// exact, so these tests pass or fail the same on a busy machine.

// allocationsPerRow decodes rows of input at two sizes and returns the
// extra allocations each extra row costs. decode must read every row of the
// slice it is given.
func allocationsPerRow(t *testing.T, small, large int, input func(rows int) []byte, decode func([]byte)) float64 {
	t.Helper()
	if large <= small {
		t.Fatalf("large (%d) must exceed small (%d)", large, small)
	}
	count := func(rows int) float64 {
		data := input(rows)
		decode(data) // warm the package's caches before counting
		return testing.AllocsPerRun(2, func() { decode(data) })
	}
	smallAllocations, largeAllocations := count(small), count(large)
	slope := (largeAllocations - smallAllocations) / float64(large-small)
	t.Logf("%d rows: %.0f allocations; %d rows: %.0f allocations; %.3f per row",
		small, smallAllocations, large, largeAllocations, slope)
	return slope
}

func readEveryJSONRow(data []byte) {
	reader := JSONRows(bytes.NewReader(data))
	for {
		if _, err := reader.Next(); err != nil {
			return
		}
	}
}

func readEveryCSVRow(data []byte) {
	reader := CSVRows(bytes.NewReader(data))
	for {
		if _, err := reader.Next(); err != nil {
			return
		}
	}
}

// longText returns a string of n bytes that no reader can store for free.
func longText(size int) string {
	return strings.Repeat("the quick brown fox jumps over the lazy dog ", size/44+1)[:size]
}

// jsonShape returns rows JSON Lines objects of the named shape.
func jsonShape(shape string) func(rows int) []byte {
	return func(rows int) []byte {
		var out bytes.Buffer
		for index := range rows {
			switch shape {
			case "narrow":
				fmt.Fprintf(&out, `{"id":%d,"user":"user_%06d","price":%d.99,"active":%t,"day":"2026-12-%02d","count":%d,"event":"click","ref":null,"url":"https://example.com/a/b?q=%d","ts":%d}`+"\n",
					index, index%5000, index%100, index%2 == 0, index%28+1, index%1000, index, 1733500000+index)
			case "wide":
				out.WriteByte('{')
				for column := range 100 {
					if column > 0 {
						out.WriteByte(',')
					}
					fmt.Fprintf(&out, `"col_%03d":%d`, column, index+column)
				}
				out.WriteString("}\n")
			case "long strings":
				fmt.Fprintf(&out, `{"id":%d,"blob":%q}`+"\n", index, longText(2048))
			case "shuffled fields":
				// Every row names the same ten fields in a different
				// order, which is what defeats the reader's memory of
				// where the field at each position went last time.
				out.WriteByte('{')
				for column := range 10 {
					if column > 0 {
						out.WriteByte(',')
					}
					fmt.Fprintf(&out, `"col_%d":%d`, (column*7+index)%10, index+column)
				}
				out.WriteString("}\n")
			}
		}
		return out.Bytes()
	}
}

// csvShape returns rows CSV records of the named shape, with a header.
func csvShape(shape string) func(rows int) []byte {
	return func(rows int) []byte {
		var out bytes.Buffer
		switch shape {
		case "narrow":
			out.WriteString("id,user,price,active,day,count,event,ref,url,ts\n")
		case "wide":
			for column := range 100 {
				if column > 0 {
					out.WriteByte(',')
				}
				fmt.Fprintf(&out, "col_%03d", column)
			}
			out.WriteByte('\n')
		case "long strings":
			out.WriteString("id,blob\n")
		}
		for index := range rows {
			switch shape {
			case "narrow":
				fmt.Fprintf(&out, "%d,user_%06d,%d.99,%t,2026-12-%02d,%d,click,,https://example.com/a/b?q=%d,%d\n",
					index, index%5000, index%100, index%2 == 0, index%28+1, index%1000, index, 1733500000+index)
			case "wide":
				for column := range 100 {
					if column > 0 {
						out.WriteByte(',')
					}
					fmt.Fprintf(&out, "%d", index+column)
				}
				out.WriteByte('\n')
			case "long strings":
				fmt.Fprintf(&out, "%d,%s\n", index, longText(2048))
			}
		}
		return out.Bytes()
	}
}

// TestJSONRowsAllocationsPerRow holds JSON Lines decoding at its floor of
// one allocation per row, whatever the shape of the row.
func TestJSONRowsAllocationsPerRow(t *testing.T) {
	for _, shape := range []struct {
		name    string
		ceiling float64
	}{
		{"narrow", 1.10},
		{"wide", 1.10},
		{"long strings", 2.10}, // the value does not fit the builder's first slab
		{"shuffled fields", 1.10},
	} {
		t.Run(shape.name, func(t *testing.T) {
			perRow := allocationsPerRow(t, 2000, 8000, jsonShape(shape.name), readEveryJSONRow)
			if perRow > shape.ceiling {
				t.Errorf("JSON Lines %s rows cost %.3f allocations each, ceiling %.2f", shape.name, perRow, shape.ceiling)
			}
		})
	}
}

// TestCSVRowsAllocationsPerRow holds CSV decoding at its floor. A CSV
// record costs one allocation more than a JSON object does, because
// encoding/csv turns each record's fields into one string of their own.
func TestCSVRowsAllocationsPerRow(t *testing.T) {
	for _, shape := range []struct {
		name    string
		ceiling float64
	}{
		{"narrow", 2.40},
		{"wide", 2.40},
		{"long strings", 3.40},
	} {
		t.Run(shape.name, func(t *testing.T) {
			perRow := allocationsPerRow(t, 2000, 8000, csvShape(shape.name), readEveryCSVRow)
			if perRow > shape.ceiling {
				t.Errorf("CSV %s rows cost %.3f allocations each, ceiling %.2f", shape.name, perRow, shape.ceiling)
			}
		})
	}
}

// TestReaderStartAllocationsDoNotGrowWithTheSample is about the fixed cost
// of opening a file, which a pipeline over many small files pays once per
// file. Reading the type sample must not allocate per sampled cell: the
// number-shaped text that is not a number is the trap, because
// strconv.ParseFloat reports its failure with a heap-allocated error.
func TestReaderStartAllocationsDoNotGrowWithTheSample(t *testing.T) {
	// Every cell below starts with a digit and is not a number, so a
	// careless type sample calls strconv.ParseFloat on all of them.
	input := func(rows int) []byte {
		var out bytes.Buffer
		out.WriteString("day,version,range\n")
		for index := range rows {
			fmt.Fprintf(&out, "2026-12-%02d,1.2.3,%d-%d\n", index%28+1, index, index+1)
		}
		return out.Bytes()
	}
	readHeaderAndFirstRow := func(data []byte) {
		reader := CSVRows(bytes.NewReader(data))
		if _, err := reader.Next(); err != nil {
			t.Fatal(err)
		}
	}
	// CSVRows samples 1000 records by default, so 200 and 800 records are
	// both read whole before the first row comes back.
	//
	// Two allocations a record are encoding/csv's: the record's fields as
	// one string, and the slice of fields, which it reuses only once
	// ReuseRecord is on, which is after the sample. Anything above two is
	// type inference allocating per cell.
	perRow := allocationsPerRow(t, 200, 800, input, readHeaderAndFirstRow)
	if perRow > 2.20 {
		t.Errorf("each sampled record costs %.3f allocations, ceiling 2.20", perRow)
	}
}

// BenchmarkCSVManySmallFiles decodes a folder's worth of small CSV files,
// which is the shape that pays the cost of opening a file over and over:
// the header, the type sample and the name cache, once per file. Its
// columns are a date, a version and a range, all of which start with a
// digit and are not numbers.
func BenchmarkCSVManySmallFiles(b *testing.B) {
	const (
		files       = 200
		rowsPerFile = 60
	)
	var out bytes.Buffer
	out.WriteString("day,version,range\n")
	for index := range rowsPerFile {
		fmt.Fprintf(&out, "2026-12-%02d,1.2.3,%d-%d\n", index%28+1, index, index+1)
	}
	file := out.Bytes()
	b.SetBytes(int64(len(file)) * files)
	b.ReportAllocs()
	rows := 0
	for b.Loop() {
		for range files {
			reader := CSVRows(bytes.NewReader(file))
			for {
				if _, err := reader.Next(); err != nil {
					break
				}
				rows++
			}
		}
	}
	b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*files*rowsPerFile), "ns/row")
}
