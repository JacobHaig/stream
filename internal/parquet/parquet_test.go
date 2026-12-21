package parquet

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/uhstray-io/stream/row"
)

// Outside engines are what really decide whether this writer works, and
// this writer was checked against pyarrow, DuckDB and delta-rs (see
// plans/development/2026-12-10-table-format.md). These tests hold the
// structure those readers depend on, so a change that breaks them is
// caught without Python.

func sampleColumns() []Column {
	return []Column{
		{Name: "id", Kind: row.KindInt},
		{Name: "name", Kind: row.KindString},
		{Name: "amount", Kind: row.KindFloat},
		{Name: "shipped", Kind: row.KindBool},
		{Name: "placed_at", Kind: row.KindTimestamp},
		{Name: "due_on", Kind: row.KindDate},
		{Name: "payload", Kind: row.KindBytes},
		{Name: "never_set", Kind: row.KindNull},
	}
}

func sampleRows(count int) []row.Row {
	base := time.Date(2026, 12, 10, 9, 30, 0, 0, time.UTC)
	rows := make([]row.Row, 0, count+3)
	for i := range count {
		rows = append(rows, row.Make(
			row.Int(int64(i)),
			row.String(fmt.Sprintf("name-%d", i)),
			row.Float(float64(i)/4),
			row.Bool(i%2 == 0),
			row.Timestamp(base.Add(time.Duration(i)*time.Second)),
			row.Date(int64(20000+i%365)),
			row.Bytes([]byte{byte(i), 0xff}),
			row.Null(),
		))
	}
	// The awkward rows: a short row (NULL from there on), the non-finite
	// floats, and text that needs escaping.
	rows = append(rows,
		row.Make(row.Int(-1), row.String("short")),
		row.Make(row.Int(-2), row.String("unicode ☃ \" \\"), row.Float(math.Inf(1))),
		row.Make(row.Int(-3), row.Null(), row.Float(math.NaN())),
	)
	return rows
}

func writeSample(test testing.TB, codec Codec, count int) []byte {
	test.Helper()
	var buf bytes.Buffer
	written, err := Write(&buf, sampleColumns(), sampleRows(count), codec)
	if err != nil {
		test.Fatalf("Write: %v", err)
	}
	if written != int64(buf.Len()) {
		test.Fatalf("Write reported %d bytes, wrote %d", written, buf.Len())
	}
	return buf.Bytes()
}

func TestFileFrame(t *testing.T) {
	for _, codec := range []Codec{None, GZIP} {
		data := writeSample(t, codec, 20)
		if !bytes.HasPrefix(data, []byte("PAR1")) {
			t.Error("the file does not start with PAR1")
		}
		if !bytes.HasSuffix(data, []byte("PAR1")) {
			t.Error("the file does not end with PAR1")
		}
		footerLen := binary.LittleEndian.Uint32(data[len(data)-8 : len(data)-4])
		// The footer length must land exactly on the end of the pages, or
		// a reader looks for the metadata in the wrong place.
		if start := len(data) - 8 - int(footerLen); start < 4 || start > len(data)-8 {
			t.Fatalf("footer length %d does not fit a file of %d bytes", footerLen, len(data))
		}
	}
}

func TestMetadataDescribesTheFile(t *testing.T) {
	cols := sampleColumns()
	rows := sampleRows(50)
	var buf bytes.Buffer
	if _, err := Write(&buf, cols, rows, None); err != nil {
		t.Fatal(err)
	}
	data := buf.Bytes()
	footerLen := binary.LittleEndian.Uint32(data[len(data)-8 : len(data)-4])
	meta := parseThrift(t, data[len(data)-8-int(footerLen):len(data)-8])

	if got := meta.i64[3]; got != int64(len(rows)) {
		t.Errorf("num_rows is %d, want %d", got, len(rows))
	}
	// The schema list is the root plus one element per column. A reader
	// that sees a different count reads the wrong columns.
	if got := meta.listLen[2]; got != len(cols)+1 {
		t.Errorf("schema has %d elements, want %d", got, len(cols)+1)
	}
	if got := meta.listLen[4]; got != 1 {
		t.Errorf("row_groups has %d elements, want 1", got)
	}
}

// TestSameBytesAtAnyGOMAXPROCS holds AGENTS.md rule 10: output must not
// depend on the number of cores.
func TestSameBytesAtAnyGOMAXPROCS(t *testing.T) {
	old := runtime.GOMAXPROCS(1)
	one := writeSample(t, None, 200)
	runtime.GOMAXPROCS(4)
	four := writeSample(t, None, 200)
	runtime.GOMAXPROCS(old)
	if !bytes.Equal(one, four) {
		t.Error("the file differs between GOMAXPROCS 1 and 4")
	}
}

func TestWriteIsDeterministic(t *testing.T) {
	first := writeSample(t, None, 100)
	second := writeSample(t, None, 100)
	if !bytes.Equal(first, second) {
		t.Error("two writes of the same rows gave different bytes")
	}
}

func TestGzipIsSmallerAndStillFramed(t *testing.T) {
	plainFile := writeSample(t, None, 2000)
	zipped := writeSample(t, GZIP, 2000)
	if len(zipped) >= len(plainFile) {
		t.Errorf("gzip gave %d bytes against %d uncompressed", len(zipped), len(plainFile))
	}
	if !bytes.HasSuffix(zipped, []byte("PAR1")) {
		t.Error("the gzip file is not framed")
	}
}

func TestEmptyTable(t *testing.T) {
	var buf bytes.Buffer
	if _, err := Write(&buf, sampleColumns(), nil, None); err != nil {
		t.Fatalf("a table with no rows should still write a file: %v", err)
	}
	if !bytes.HasPrefix(buf.Bytes(), []byte("PAR1")) {
		t.Error("the empty file is not framed")
	}
}

func TestNoColumns(t *testing.T) {
	var buf bytes.Buffer
	if _, err := Write(&buf, nil, sampleRows(2), None); err == nil {
		t.Error("writing with no columns should fail")
	}
}

// A kind the writer has no Parquet type for is refused before a byte is
// written, never written as text.
func TestAnUnknownKindIsRefused(t *testing.T) {
	var buf bytes.Buffer
	cols := append(sampleColumns(), Column{Name: "unknown", Kind: row.Kind(99)})
	if _, err := Write(&buf, cols, sampleRows(2), None); err == nil || !strings.Contains(err.Error(), `column "unknown": cannot write kind kind(99)`) {
		t.Fatalf("got %v", err)
	}
	if buf.Len() != 0 {
		t.Errorf("%d bytes written", buf.Len())
	}
}

// parsed is what parseThrift found at the top level of a compact-protocol
// struct: enough to check that the footer describes the file.
type parsed struct {
	i64     map[int]int64
	listLen map[int]int
}

// parseThrift walks one compact-protocol struct, recording the integer
// fields and the lengths of the lists, and skipping everything else. It is
// a test-only reader: the package writes and never reads.
func parseThrift(t *testing.T, data []byte) parsed {
	t.Helper()
	fields := parsed{i64: map[int]int64{}, listLen: map[int]int{}}
	reader := &decoder{buf: data, test: t}
	last := 0
	for {
		header, hasByte := reader.byteAt()
		if !hasByte || header == 0 {
			return fields
		}
		typ := header & 0x0f
		fieldID := last + int(header>>4)
		if header>>4 == 0 {
			fieldID = int(unzigzag(reader.uvarint()))
		}
		last = fieldID
		switch typ {
		case tI32, tI64:
			fields.i64[fieldID] = unzigzag(reader.uvarint())
		case tBinary:
			reader.skip(int(reader.uvarint()))
		case tList:
			listHeader, _ := reader.byteAt()
			size := int(listHeader >> 4)
			if size == 15 {
				size = int(reader.uvarint())
			}
			fields.listLen[fieldID] = size
			for range size {
				reader.skipValue(listHeader & 0x0f)
			}
		case tBoolTrue, tBoolFalse:
		default:
			reader.skipValue(typ)
		}
	}
}

type decoder struct {
	buf  []byte
	test *testing.T
}

func (reader *decoder) byteAt() (byte, bool) {
	if len(reader.buf) == 0 {
		return 0, false
	}
	next := reader.buf[0]
	reader.buf = reader.buf[1:]
	return next, true
}

func (reader *decoder) skip(count int) {
	if count > len(reader.buf) {
		reader.test.Fatalf("thrift: want %d bytes, have %d", count, len(reader.buf))
	}
	reader.buf = reader.buf[count:]
}

func (reader *decoder) uvarint() uint64 {
	var value uint64
	var shift uint
	for {
		next, hasByte := reader.byteAt()
		if !hasByte {
			reader.test.Fatal("thrift: truncated varint")
		}
		value |= uint64(next&0x7f) << shift
		if next < 0x80 {
			return value
		}
		shift += 7
	}
}

// skipValue skips one value of the given compact type.
func (reader *decoder) skipValue(typ byte) {
	switch typ {
	case tI32, tI64:
		reader.uvarint()
	case tBinary:
		reader.skip(int(reader.uvarint()))
	case tBoolTrue, tBoolFalse:
	case tList:
		listHeader, _ := reader.byteAt()
		size := int(listHeader >> 4)
		if size == 15 {
			size = int(reader.uvarint())
		}
		for range size {
			reader.skipValue(listHeader & 0x0f)
		}
	case tStruct:
		last := 0
		for {
			header, hasByte := reader.byteAt()
			if !hasByte || header == 0 {
				return
			}
			if header>>4 == 0 {
				last = int(unzigzag(reader.uvarint()))
			} else {
				last += int(header >> 4)
			}
			_ = last
			reader.skipValue(header & 0x0f)
		}
	default:
		reader.test.Fatalf("thrift: unknown type %d", typ)
	}
}

func unzigzag(encoded uint64) int64 { return int64(encoded>>1) ^ -int64(encoded&1) }

func BenchmarkWrite(b *testing.B) {
	for _, rowCount := range []int{10_000, 100_000} {
		rows := sampleRows(rowCount)
		cols := sampleColumns()
		for _, variant := range []struct {
			name  string
			codec Codec
		}{{"none", None}, {"gzip", GZIP}} {
			b.Run(fmt.Sprintf("rows=%d/%s", rowCount, variant.name), func(b *testing.B) {
				var size int64
				b.ReportAllocs()
				for b.Loop() {
					var buf bytes.Buffer
					var err error
					if size, err = Write(&buf, cols, rows, variant.codec); err != nil {
						b.Fatal(err)
					}
				}
				b.ReportMetric(float64(size)/float64(len(rows)), "bytes/row")
			})
		}
	}
}

// Spark sizes a FIXED_LEN_BYTE_ARRAY decimal by its precision; a reader
// such as Spark's checks the length against it.
func TestDecimalBytesMatchSpark(t *testing.T) {
	for precision, want := range map[int]int{1: 1, 2: 1, 3: 2, 9: 4, 10: 5, 18: 8, 19: 9, 28: 12, 38: 16} {
		if got := decimalBytes(precision); got != want {
			t.Errorf("precision %d: %d bytes, want %d", precision, got, want)
		}
	}
}

func TestNestedRowsCheckTheDeclaredType(t *testing.T) {
	cols := []Column{{Name: "entries", Kind: row.KindArray, Nested: "array<struct<id:int>>"}}
	for _, value := range []row.Value{
		row.String("wrong container"),
		row.Array(row.Int(2)),
		row.Array(row.Struct(row.Field{Name: "other", Value: row.Int(2)})),
		row.Array(row.Struct(row.Field{Name: "id", Value: row.String("2")})),
	} {
		var buf bytes.Buffer
		if _, err := Write(&buf, cols, []row.Row{row.Make(value)}, None); err == nil || buf.Len() != 0 {
			t.Errorf("wrote %d bytes for %s, error %v", buf.Len(), value, err)
		}
	}
}
