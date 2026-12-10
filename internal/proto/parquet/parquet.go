// Package parquet is a prototype: the smallest Parquet writer that covers
// the engine's row kinds, built on the standard library alone. It exists to
// answer one question for the table-format decision (see
// plans/development/2026-12-10-table-format.md): can we hand our rows to
// Spark, Databricks, DuckDB, Polars and Trino without taking on a
// third-party Parquet module?
//
// It is not wired into the engine and it is not a general Parquet writer.
// It writes one row group, one data page per column, PLAIN encoding, and
// RLE definition levels. Every column is optional, so a NULL needs no
// sentinel. Compression is none or gzip, because those are the two codecs
// the standard library has; Parquet's usual snappy and zstd are not in it.
//
// What it leaves out, and would need before production: more than one row
// group, more than one page per column, dictionary encoding, column
// statistics, bloom filters, and nested types.
package parquet

import (
	"bytes"
	"compress/gzip"
	"encoding/binary"
	"fmt"
	"io"
	"math"

	"github.com/uhstray-io/stream/row"
)

// Codec is the page compression. Only the two the standard library has.
type Codec int32

const (
	// None stores pages uncompressed. Every Parquet reader supports it.
	None Codec = 0
	// GZIP uses compress/gzip. It is in the Parquet spec and every reader
	// supports it, but it is slower than the snappy and zstd that other
	// writers default to.
	GZIP Codec = 2
)

// Parquet physical types.
const (
	pBoolean   int32 = 0
	pInt32     int32 = 1
	pInt64     int32 = 2
	pDouble    int32 = 5
	pByteArray int32 = 6
)

// Parquet repetition, encoding and page enums.
const (
	optional     int32 = 1
	encPlain     int32 = 0
	encRLE       int32 = 3
	pageDataV1   int32 = 0
	convUTF8     int32 = 0
	convDate     int32 = 6
	convTSMicros int32 = 10
)

// Column is one column of the file: a name and one of the row kinds.
type Column struct {
	Name string
	Kind row.Kind
}

// ColumnsOf returns the columns of a schema, in position order.
func ColumnsOf(s *row.Schema) []Column {
	cols := make([]Column, s.Len())
	for i := range cols {
		c := s.Column(i)
		cols[i] = Column{Name: c.Name, Kind: c.Kind}
	}
	return cols
}

// Write writes rows as a Parquet file. Values are read by position:
// rows[i].Get(j) is column j, and a row shorter than the columns is NULL
// from there on, which is how the engine stores a row written under an
// older schema. It returns the number of bytes written.
//
// The whole file is built in memory, because one row group is the point of
// the prototype.
func Write(w io.Writer, cols []Column, rows []row.Row, codec Codec) (int64, error) {
	if len(cols) == 0 {
		return 0, fmt.Errorf("parquet: no columns")
	}
	out := &countWriter{w: w}
	if _, err := out.Write([]byte("PAR1")); err != nil {
		return out.n, err
	}

	chunks := make([]chunk, len(cols))
	for i, c := range cols {
		page, err := encodeColumn(c, rows, i)
		if err != nil {
			return out.n, err
		}
		body, err := compress(page.body, codec)
		if err != nil {
			return out.n, err
		}
		chunks[i] = chunk{
			col:        c,
			offset:     out.n,
			values:     int64(len(rows)),
			rawBytes:   int64(len(page.body)),
			storedSize: int64(len(body)),
		}
		header := pageHeader(len(rows), len(page.body), len(body))
		chunks[i].storedSize += int64(len(header))
		chunks[i].rawBytes += int64(len(header))
		if _, err := out.Write(header); err != nil {
			return out.n, err
		}
		if _, err := out.Write(body); err != nil {
			return out.n, err
		}
	}

	meta := fileMetadata(cols, chunks, int64(len(rows)), codec)
	if _, err := out.Write(meta); err != nil {
		return out.n, err
	}
	var tail [8]byte
	binary.LittleEndian.PutUint32(tail[:4], uint32(len(meta)))
	copy(tail[4:], "PAR1")
	_, err := out.Write(tail[:])
	return out.n, err
}

// chunk is what the footer has to say about one written column chunk.
type chunk struct {
	col        Column
	offset     int64 // where its page header starts
	values     int64
	rawBytes   int64 // header plus uncompressed page
	storedSize int64 // header plus stored page
}

type countWriter struct {
	w io.Writer
	n int64
}

func (c *countWriter) Write(p []byte) (int, error) {
	n, err := c.w.Write(p)
	c.n += int64(n)
	return n, err
}

// page is one encoded data page before compression.
type page struct{ body []byte }

// encodeColumn builds the page body of column at position pos: the
// definition levels, then the PLAIN values of the rows that are not NULL.
func encodeColumn(c Column, rows []row.Row, pos int) (page, error) {
	defs := make([]byte, len(rows))
	present := make([]row.Value, 0, len(rows))
	for i, r := range rows {
		var v row.Value
		if pos < r.Len() {
			v = r.Get(pos)
		}
		if v.IsNull() {
			continue
		}
		defs[i] = 1
		present = append(present, v)
	}

	var body []byte
	levels := rleLevels(defs)
	body = binary.LittleEndian.AppendUint32(body, uint32(len(levels)))
	body = append(body, levels...)

	values, err := plain(c.Kind, present)
	if err != nil {
		return page{}, fmt.Errorf("parquet: column %q: %w", c.Name, err)
	}
	return page{body: append(body, values...)}, nil
}

// rleLevels encodes one-bit definition levels as RLE runs. Each run is a
// varint of the length shifted left by one (the low bit says RLE, not
// bit-packed) and then the one-byte value.
func rleLevels(defs []byte) []byte {
	var out []byte
	for i := 0; i < len(defs); {
		j := i
		for j < len(defs) && defs[j] == defs[i] {
			j++
		}
		out = binary.AppendUvarint(out, uint64(j-i)<<1)
		out = append(out, defs[i])
		i = j
	}
	return out
}

// plain writes the values in Parquet's PLAIN encoding. NULLs are already
// gone: the definition levels carry them.
func plain(k row.Kind, vals []row.Value) ([]byte, error) {
	out := make([]byte, 0, 8*len(vals))
	switch k {
	case row.KindNull:
		return out, nil
	case row.KindBool:
		// Bit-packed, least significant bit first.
		out = make([]byte, (len(vals)+7)/8)
		for i, v := range vals {
			if v.Bool() {
				out[i/8] |= 1 << (i % 8)
			}
		}
		return out, nil
	case row.KindInt:
		for _, v := range vals {
			out = binary.LittleEndian.AppendUint64(out, uint64(v.Int()))
		}
		return out, nil
	case row.KindTimestamp:
		for _, v := range vals {
			out = binary.LittleEndian.AppendUint64(out, uint64(v.Micros()))
		}
		return out, nil
	case row.KindDate:
		for _, v := range vals {
			out = binary.LittleEndian.AppendUint32(out, uint32(int32(v.Days())))
		}
		return out, nil
	case row.KindFloat:
		for _, v := range vals {
			out = binary.LittleEndian.AppendUint64(out, math.Float64bits(v.Float()))
		}
		return out, nil
	case row.KindString, row.KindBytes:
		for _, v := range vals {
			s := v.Str()
			out = binary.LittleEndian.AppendUint32(out, uint32(len(s)))
			out = append(out, s...)
		}
		return out, nil
	}
	return nil, fmt.Errorf("cannot write kind %v", k)
}

func compress(body []byte, codec Codec) ([]byte, error) {
	if codec == None {
		return body, nil
	}
	var buf bytes.Buffer
	zw := gzip.NewWriter(&buf)
	if _, err := zw.Write(body); err != nil {
		return nil, err
	}
	if err := zw.Close(); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

// pageHeader is the PageHeader struct that precedes a data page.
func pageHeader(values, raw, stored int) []byte {
	var t thrift
	t.i32(1, pageDataV1)
	t.i32(2, int32(raw))
	t.i32(3, int32(stored))
	t.structField(5) // data_page_header
	t.i32(1, int32(values))
	t.i32(2, encPlain) // values
	t.i32(3, encRLE)   // definition levels
	t.i32(4, encRLE)   // repetition levels (none, but the field is required)
	t.end()
	t.buf = append(t.buf, 0) // end of PageHeader
	return t.buf
}

// physical maps a row kind to its Parquet physical type, and to the
// converted type that tells a reader what the bits mean. A column of
// KindNull has only ever held NULLs, so its physical type is arbitrary.
func physical(k row.Kind) (typ, conv int32, hasConv bool) {
	switch k {
	case row.KindBool:
		return pBoolean, 0, false
	case row.KindInt:
		return pInt64, 0, false
	case row.KindFloat:
		return pDouble, 0, false
	case row.KindString:
		return pByteArray, convUTF8, true
	case row.KindBytes:
		return pByteArray, 0, false
	case row.KindTimestamp:
		return pInt64, convTSMicros, true
	case row.KindDate:
		return pInt32, convDate, true
	}
	return pInt32, 0, false // KindNull
}

// fileMetadata is the FileMetaData footer: the schema as a flat
// depth-first list, then one row group.
func fileMetadata(cols []Column, chunks []chunk, rows int64, codec Codec) []byte {
	var t thrift
	t.i32(1, 1) // format version

	t.list(2, tStruct, len(cols)+1)
	t.begin() // root schema element
	t.str(4, "stream")
	t.i32(5, int32(len(cols)))
	t.end()
	for _, c := range cols {
		typ, conv, hasConv := physical(c.Kind)
		t.begin()
		t.i32(1, typ)
		t.i32(3, optional)
		t.str(4, c.Name)
		if hasConv {
			t.i32(6, conv)
		}
		logicalType(&t, c.Kind)
		t.end()
	}

	t.i64(3, rows)

	t.list(4, tStruct, 1) // row_groups
	t.begin()
	t.list(1, tStruct, len(chunks)) // columns
	var total, stored int64
	for _, ch := range chunks {
		total += ch.rawBytes
		stored += ch.storedSize
		t.begin() // ColumnChunk
		t.i64(2, ch.offset)
		t.structField(3) // meta_data
		typ, _, _ := physical(ch.col.Kind)
		t.i32(1, typ)
		t.list(2, tI32, 2) // encodings
		t.elemI32(encRLE)
		t.elemI32(encPlain)
		t.list(3, tBinary, 1) // path_in_schema
		t.elemStr(ch.col.Name)
		t.i32(4, int32(codec))
		t.i64(5, ch.values)
		t.i64(6, ch.rawBytes)
		t.i64(7, ch.storedSize)
		t.i64(9, ch.offset) // data_page_offset
		t.end()             // ColumnMetaData
		t.end()             // ColumnChunk
	}
	t.i64(2, total)
	t.i64(3, rows)
	t.i64(5, chunks[0].offset) // file_offset
	t.i64(6, stored)
	t.end() // RowGroup

	t.str(6, "stream table-format prototype")
	t.buf = append(t.buf, 0) // end of FileMetaData
	return t.buf
}

// logicalType writes the LogicalType union for the kinds that need one.
// It is the modern form of the converted type, and newer readers prefer it.
func logicalType(t *thrift, k row.Kind) {
	switch k {
	case row.KindString:
		t.structField(10)
		t.structField(1) // StringType
		t.end()
		t.end()
	case row.KindDate:
		t.structField(10)
		t.structField(6) // DateType
		t.end()
		t.end()
	case row.KindTimestamp:
		t.structField(10)
		t.structField(8)   // TimestampType
		t.boolean(1, true) // isAdjustedToUTC
		t.structField(2)   // TimeUnit
		t.structField(2)   // MICROS
		t.end()
		t.end()
		t.end()
		t.end()
	}
}
