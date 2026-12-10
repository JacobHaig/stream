package parquet

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math"
	"runtime"
	"testing"
	"time"

	"github.com/uhstray-io/stream/row"
)

// Outside engines are what really decide whether this writer works, and
// the prototype was checked against pyarrow, DuckDB and delta-rs (see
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

func sampleRows(n int) []row.Row {
	base := time.Date(2026, 12, 10, 9, 30, 0, 0, time.UTC)
	rows := make([]row.Row, 0, n+3)
	for i := range n {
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

func writeSample(t testing.TB, codec Codec, n int) []byte {
	t.Helper()
	var buf bytes.Buffer
	written, err := Write(&buf, sampleColumns(), sampleRows(n), codec)
	if err != nil {
		t.Fatalf("Write: %v", err)
	}
	if written != int64(buf.Len()) {
		t.Fatalf("Write reported %d bytes, wrote %d", written, buf.Len())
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
		n := binary.LittleEndian.Uint32(data[len(data)-8 : len(data)-4])
		// The footer length must land exactly on the end of the pages, or
		// a reader looks for the metadata in the wrong place.
		if start := len(data) - 8 - int(n); start < 4 || start > len(data)-8 {
			t.Fatalf("footer length %d does not fit a file of %d bytes", n, len(data))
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
	n := binary.LittleEndian.Uint32(data[len(data)-8 : len(data)-4])
	meta := parseThrift(t, data[len(data)-8-int(n):len(data)-8])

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
	a := writeSample(t, None, 100)
	b := writeSample(t, None, 100)
	if !bytes.Equal(a, b) {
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

// parsed is what parseThrift found at the top level of a compact-protocol
// struct: enough to check that the footer describes the file.
type parsed struct {
	i64     map[int]int64
	listLen map[int]int
}

// parseThrift walks one compact-protocol struct, recording the integer
// fields and the lengths of the lists, and skipping everything else. It is
// a test-only reader: the package writes and never reads.
func parseThrift(t *testing.T, b []byte) parsed {
	t.Helper()
	p := parsed{i64: map[int]int64{}, listLen: map[int]int{}}
	d := &decoder{b: b, t: t}
	last := 0
	for {
		h, ok := d.byteAt()
		if !ok || h == 0 {
			return p
		}
		typ := h & 0x0f
		id := last + int(h>>4)
		if h>>4 == 0 {
			id = int(unzigzag(d.uvarint()))
		}
		last = id
		switch typ {
		case tI32, tI64:
			p.i64[id] = unzigzag(d.uvarint())
		case tBinary:
			d.skip(int(d.uvarint()))
		case tList:
			lh, _ := d.byteAt()
			n := int(lh >> 4)
			if n == 15 {
				n = int(d.uvarint())
			}
			p.listLen[id] = n
			for range n {
				d.skipValue(lh & 0x0f)
			}
		case tBoolTrue, tBoolFalse:
		default:
			d.skipValue(typ)
		}
	}
}

type decoder struct {
	b []byte
	t *testing.T
}

func (d *decoder) byteAt() (byte, bool) {
	if len(d.b) == 0 {
		return 0, false
	}
	c := d.b[0]
	d.b = d.b[1:]
	return c, true
}

func (d *decoder) skip(n int) {
	if n > len(d.b) {
		d.t.Fatalf("thrift: want %d bytes, have %d", n, len(d.b))
	}
	d.b = d.b[n:]
}

func (d *decoder) uvarint() uint64 {
	var x uint64
	var shift uint
	for {
		c, ok := d.byteAt()
		if !ok {
			d.t.Fatal("thrift: truncated varint")
		}
		x |= uint64(c&0x7f) << shift
		if c < 0x80 {
			return x
		}
		shift += 7
	}
}

// skipValue skips one value of the given compact type.
func (d *decoder) skipValue(typ byte) {
	switch typ {
	case tI32, tI64:
		d.uvarint()
	case tBinary:
		d.skip(int(d.uvarint()))
	case tBoolTrue, tBoolFalse:
	case tList:
		lh, _ := d.byteAt()
		n := int(lh >> 4)
		if n == 15 {
			n = int(d.uvarint())
		}
		for range n {
			d.skipValue(lh & 0x0f)
		}
	case tStruct:
		last := 0
		for {
			h, ok := d.byteAt()
			if !ok || h == 0 {
				return
			}
			if h>>4 == 0 {
				last = int(unzigzag(d.uvarint()))
			} else {
				last += int(h >> 4)
			}
			_ = last
			d.skipValue(h & 0x0f)
		}
	default:
		d.t.Fatalf("thrift: unknown type %d", typ)
	}
}

func unzigzag(u uint64) int64 { return int64(u>>1) ^ -int64(u&1) }

func BenchmarkWrite(b *testing.B) {
	for _, n := range []int{10_000, 100_000} {
		rows := sampleRows(n)
		cols := sampleColumns()
		for _, c := range []struct {
			name  string
			codec Codec
		}{{"none", None}, {"gzip", GZIP}} {
			b.Run(fmt.Sprintf("rows=%d/%s", n, c.name), func(b *testing.B) {
				var size int64
				b.ReportAllocs()
				for b.Loop() {
					var buf bytes.Buffer
					var err error
					if size, err = Write(&buf, cols, rows, c.codec); err != nil {
						b.Fatal(err)
					}
				}
				b.ReportMetric(float64(size)/float64(len(rows)), "bytes/row")
			})
		}
	}
}
