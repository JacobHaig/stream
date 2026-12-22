// Package parquet writes Parquet files for the Delta copy of a table
// (internal/deltacopy, ADR-0042). It covers every row kind, including
// arrays, structs and maps (ADR-0044). It uses only the
// standard library, and writes one dialect: one row group, one data page
// per column, PLAIN encoding and RLE definition levels. Every column is
// optional, so a NULL needs no sentinel value. Compression is none or
// gzip, because those are the two codecs the standard library has;
// Parquet's usual snappy and zstd are not in it.
//
// It does not write more than one row group or page per column,
// dictionary encoding, column statistics or bloom filters.
// The Delta copy keeps each file to a bounded number of rows, so one row
// group per file is enough. The owner chose this writer over a
// third-party module in ADR-0042: the engine calls the Delta copy, and
// the core may not depend on a module (ADR-0015).
package parquet

import (
	"bytes"
	"compress/gzip"
	"encoding/binary"
	"fmt"
	"io"
	"math"
	"math/big"

	"github.com/uhstray-io/stream/internal/decimal"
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
	pFixed     int32 = 7 // FIXED_LEN_BYTE_ARRAY
)

// Parquet repetition, encoding and page enums.
const (
	optional     int32 = 1
	encPlain     int32 = 0
	encRLE       int32 = 3
	pageDataV1   int32 = 0
	convUTF8     int32 = 0
	convDecimal  int32 = 5
	convDate     int32 = 6
	convTSMicros int32 = 10
)

// Column is one column of the file: a name and one of the row kinds, with
// the precision and scale of a decimal or the full text of a nested type.
type Column struct {
	Name      string
	Kind      row.Kind
	Precision int
	Scale     int
	Nested    string
}

// Type returns the full type, including the children of a nested column.
func (column Column) Type() (row.Type, error) {
	if !column.Kind.Nested() {
		return row.Type{Kind: column.Kind, Precision: column.Precision, Scale: column.Scale}, nil
	}
	typ, err := row.ParseType(column.Nested)
	if err != nil {
		return row.Type{}, fmt.Errorf("parquet: column %q: %w", column.Name, err)
	}
	if typ.Kind != column.Kind {
		return row.Type{}, fmt.Errorf("parquet: column %q: cannot write kind %v with type %q", column.Name, column.Kind, column.Nested)
	}
	return typ, nil
}

// ColumnsOf returns the columns of a schema, in position order.
func ColumnsOf(schema *row.Schema) []Column {
	cols := make([]Column, schema.Len())
	for i := range cols {
		column := schema.Column(i)
		cols[i] = Column{Name: column.Name, Kind: column.Kind, Precision: column.Precision, Scale: column.Scale, Nested: column.Nested}
	}
	return cols
}

// Write writes rows as a Parquet file. Values are read by position:
// rows[i].Get(j) is column j, and a row shorter than the columns is NULL
// from there on, which is how the engine stores a row written under an
// older schema. It returns the number of bytes written.
//
// The whole file is built in memory: a file is one row group.
func Write(writer io.Writer, cols []Column, rows []row.Row, codec Codec) (int64, error) {
	if len(cols) == 0 {
		return 0, fmt.Errorf("parquet: no columns")
	}
	for _, column := range cols {
		if column.Kind.Nested() {
			return writeNestedRows(writer, cols, rows, codec)
		}
		if !writable(column.Kind) {
			return 0, fmt.Errorf("parquet: column %q: cannot write kind %v", column.Name, column.Kind)
		}
	}
	out := &countWriter{writer: writer}
	if _, err := out.Write([]byte("PAR1")); err != nil {
		return out.written, err
	}

	chunks := make([]chunk, len(cols))
	for i, column := range cols {
		page, err := encodeColumn(column, rows, i)
		if err != nil {
			return out.written, err
		}
		body, err := compress(page.body, codec)
		if err != nil {
			return out.written, err
		}
		chunks[i] = chunk{
			col:        column,
			offset:     out.written,
			values:     int64(len(rows)),
			rawBytes:   int64(len(page.body)),
			storedSize: int64(len(body)),
		}
		header := pageHeader(len(rows), len(page.body), len(body))
		chunks[i].storedSize += int64(len(header))
		chunks[i].rawBytes += int64(len(header))
		if _, err := out.Write(header); err != nil {
			return out.written, err
		}
		if _, err := out.Write(body); err != nil {
			return out.written, err
		}
	}

	meta := fileMetadata(cols, chunks, int64(len(rows)), codec)
	if _, err := out.Write(meta); err != nil {
		return out.written, err
	}
	var tail [8]byte
	binary.LittleEndian.PutUint32(tail[:4], uint32(len(meta)))
	copy(tail[4:], "PAR1")
	_, err := out.Write(tail[:])
	return out.written, err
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
	writer  io.Writer
	written int64
}

func (counter *countWriter) Write(data []byte) (int, error) {
	count, err := counter.writer.Write(data)
	counter.written += int64(count)
	return count, err
}

// page is one encoded data page before compression.
type page struct{ body []byte }

// encodeColumn builds the page body of column at position pos: the
// definition levels, then the PLAIN values of the rows that are not NULL.
func encodeColumn(column Column, rows []row.Row, pos int) (page, error) {
	defs := make([]byte, len(rows))
	present := make([]row.Value, 0, len(rows))
	for i, inputRow := range rows {
		var value row.Value
		if pos < inputRow.Len() {
			value = inputRow.Get(pos)
		}
		if value.IsNull() {
			continue
		}
		defs[i] = 1
		present = append(present, value)
	}

	var body []byte
	levels := rleLevels(defs)
	body = binary.LittleEndian.AppendUint32(body, uint32(len(levels)))
	body = append(body, levels...)

	values, err := plain(column, present)
	if err != nil {
		return page{}, fmt.Errorf("parquet: column %q: %w", column.Name, err)
	}
	return page{body: append(body, values...)}, nil
}

// rleLevels encodes one-bit definition levels as RLE runs. Each run is a
// varint of the length shifted left by one (the low bit says RLE, not
// bit-packed) and then the one-byte value.
func rleLevels(defs []byte) []byte { return appendRLELevels(nil, defs) }

// appendRLELevels appends the runs rleLevels encodes to out.
func appendRLELevels(out, defs []byte) []byte {
	for i := 0; i < len(defs); {
		runEnd := i
		for runEnd < len(defs) && defs[runEnd] == defs[i] {
			runEnd++
		}
		out = binary.AppendUvarint(out, uint64(runEnd-i)<<1)
		out = append(out, defs[i])
		i = runEnd
	}
	return out
}

// plain writes the values in Parquet's PLAIN encoding. NULLs are already
// gone: the definition levels carry them.
func plain(column Column, vals []row.Value) ([]byte, error) {
	out := make([]byte, 0, 8*len(vals))
	switch column.Kind {
	case row.KindDecimal:
		return plainDecimals(column, vals)
	case row.KindNull:
		return out, nil
	case row.KindBool:
		// Bit-packed, least significant bit first.
		out = make([]byte, (len(vals)+7)/8)
		for i, value := range vals {
			if value.Bool() {
				out[i/8] |= 1 << (i % 8)
			}
		}
		return out, nil
	case row.KindInt:
		for _, value := range vals {
			out = binary.LittleEndian.AppendUint64(out, uint64(value.Int()))
		}
		return out, nil
	case row.KindTimestamp:
		for _, value := range vals {
			out = binary.LittleEndian.AppendUint64(out, uint64(value.Micros()))
		}
		return out, nil
	case row.KindDate:
		for _, value := range vals {
			out = binary.LittleEndian.AppendUint32(out, uint32(int32(value.Days())))
		}
		return out, nil
	case row.KindFloat:
		for _, value := range vals {
			out = binary.LittleEndian.AppendUint64(out, math.Float64bits(value.Float()))
		}
		return out, nil
	case row.KindString, row.KindBytes:
		for _, value := range vals {
			data := value.Str()
			out = binary.LittleEndian.AppendUint32(out, uint32(len(data)))
			out = append(out, data...)
		}
		return out, nil
	}
	return nil, fmt.Errorf("cannot write kind %v", column.Kind)
}

// plainDecimals writes the unscaled numbers of a decimal column at the
// column's scale, in the physical type that physical chooses: a
// little-endian INT32 or INT64, or big-endian two's complement in
// decimalBytes bytes.
func plainDecimals(column Column, vals []row.Value) ([]byte, error) {
	typ, _, _ := physical(column)
	size := decimalBytes(column.Precision)
	out := make([]byte, 0, size*len(vals))
	for _, value := range vals {
		var number decimal.Int128
		scale := 0
		switch value.Kind() {
		case row.KindDecimal:
			high, low, valueScale := value.Decimal()
			number, scale = decimal.Int128{High: high, Low: low}, valueScale
		case row.KindInt:
			number = decimal.FromInt64(value.Int())
		default:
			return nil, fmt.Errorf("a %v value in a decimal column", value.Kind())
		}
		rescaled, fits := decimal.Rescale(number, scale, column.Scale)
		if !fits || !rescaled.Fits(column.Precision) || scale > column.Scale {
			return nil, fmt.Errorf("the decimal %s does not fit decimal(%d,%d)", decimal.String(number, scale), column.Precision, column.Scale)
		}
		switch typ {
		case pInt32:
			out = binary.LittleEndian.AppendUint32(out, uint32(int32(rescaled.Low)))
		case pInt64:
			out = binary.LittleEndian.AppendUint64(out, rescaled.Low)
		default:
			var whole [16]byte
			binary.BigEndian.PutUint64(whole[:8], uint64(rescaled.High))
			binary.BigEndian.PutUint64(whole[8:], rescaled.Low)
			out = append(out, whole[16-size:]...)
		}
	}
	return out, nil
}

// decimalBytes is the fewest bytes that hold every unscaled number of a
// precision in two's complement: the size of a FIXED_LEN_BYTE_ARRAY
// decimal, as Spark chooses it.
func decimalBytes(precision int) int {
	limit := decimal.Pow10(precision).Big()
	limit.Sub(limit, big.NewInt(1))
	// One bit more than the magnitude needs carries the sign.
	return (limit.BitLen() + 1 + 7) / 8
}

func compress(body []byte, codec Codec) ([]byte, error) {
	if codec == None {
		return body, nil
	}
	var buf bytes.Buffer
	// The fastest level: the copy is written inside the epoch, and the
	// bytes of a level are the same on every run, which a replay needs.
	gzipWriter, err := gzip.NewWriterLevel(&buf, gzip.BestSpeed)
	if err != nil {
		return nil, err
	}
	if _, err := gzipWriter.Write(body); err != nil {
		return nil, err
	}
	if err := gzipWriter.Close(); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

// pageHeader is the PageHeader struct that precedes a data page.
func pageHeader(values, raw, stored int) []byte {
	var encoder thrift
	encoder.i32(1, pageDataV1)
	encoder.i32(2, int32(raw))
	encoder.i32(3, int32(stored))
	encoder.structField(5) // data_page_header
	encoder.i32(1, int32(values))
	encoder.i32(2, encPlain) // values
	encoder.i32(3, encRLE)   // definition levels
	encoder.i32(4, encRLE)   // repetition levels (none, but the field is required)
	encoder.end()
	encoder.buf = append(encoder.buf, 0) // end of PageHeader
	return encoder.buf
}

// physical maps a column to its Parquet physical type, and to the
// converted type that tells a reader what the bits mean. A column of
// KindNull has only ever held NULLs. It is written as a string column,
// because the Delta schema names it a string, and a reader checks that
// the two agree.
//
// A decimal is stored as Spark and Delta store it: as an INT32 up to
// precision 9, an INT64 up to 18, and as a FIXED_LEN_BYTE_ARRAY of
// decimalBytes bytes above that.
func physical(column Column) (typ, conv int32, hasConv bool) {
	switch column.Kind {
	case row.KindDecimal:
		switch {
		case column.Precision <= 9:
			return pInt32, convDecimal, true
		case column.Precision <= 18:
			return pInt64, convDecimal, true
		}
		return pFixed, convDecimal, true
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
	return pByteArray, convUTF8, true // KindNull; Write refuses other kinds
}

// writable reports whether Write can write a column of kind: every kind
// physical has a Parquet type for. A nested kind is not one of them.
func writable(kind row.Kind) bool {
	switch kind {
	case row.KindNull, row.KindBool, row.KindInt, row.KindFloat, row.KindString, row.KindBytes,
		row.KindTimestamp, row.KindDate, row.KindDecimal:
		return true
	}
	return false
}

// fileMetadata is the FileMetaData footer: the schema as a flat
// depth-first list, then one row group.
func fileMetadata(cols []Column, chunks []chunk, rows int64, codec Codec) []byte {
	var encoder thrift
	encoder.i32(1, 1) // format version

	encoder.list(2, tStruct, len(cols)+1)
	encoder.begin() // root schema element
	encoder.str(4, "stream")
	encoder.i32(5, int32(len(cols)))
	encoder.end()
	for _, column := range cols {
		scalarSchema(&encoder, column, optional)
	}

	encoder.i64(3, rows)

	encoder.list(4, tStruct, 1) // row_groups
	encoder.begin()
	encoder.list(1, tStruct, len(chunks)) // columns
	var total, stored int64
	for _, columnChunk := range chunks {
		total += columnChunk.rawBytes
		stored += columnChunk.storedSize
		encoder.begin() // ColumnChunk
		encoder.i64(2, columnChunk.offset)
		encoder.structField(3) // meta_data
		typ, _, _ := physical(columnChunk.col)
		encoder.i32(1, typ)
		encoder.list(2, tI32, 2) // encodings
		encoder.elemI32(encRLE)
		encoder.elemI32(encPlain)
		encoder.list(3, tBinary, 1) // path_in_schema
		encoder.elemStr(columnChunk.col.Name)
		encoder.i32(4, int32(codec))
		encoder.i64(5, columnChunk.values)
		encoder.i64(6, columnChunk.rawBytes)
		encoder.i64(7, columnChunk.storedSize)
		encoder.i64(9, columnChunk.offset) // data_page_offset
		encoder.end()                      // ColumnMetaData
		encoder.end()                      // ColumnChunk
	}
	encoder.i64(2, total)
	encoder.i64(3, rows)
	encoder.i64(5, chunks[0].offset) // file_offset
	encoder.i64(6, stored)
	encoder.end() // RowGroup

	encoder.str(6, "stream")
	encoder.buf = append(encoder.buf, 0) // end of FileMetaData
	return encoder.buf
}

func scalarSchema(encoder *thrift, column Column, repetition int32) {
	typ, conv, hasConv := physical(column)
	encoder.begin()
	encoder.i32(1, typ)
	if typ == pFixed {
		encoder.i32(2, int32(decimalBytes(column.Precision))) // type_length
	}
	encoder.i32(3, repetition)
	encoder.str(4, column.Name)
	if hasConv {
		encoder.i32(6, conv)
	}
	if column.Kind == row.KindDecimal {
		encoder.i32(7, int32(column.Scale))
		encoder.i32(8, int32(column.Precision))
	}
	logicalType(encoder, column)
	encoder.end()
}

// logicalType writes the LogicalType union for the kinds that need one.
// It is the modern form of the converted type, and newer readers prefer it.
func logicalType(encoder *thrift, column Column) {
	switch column.Kind {
	case row.KindDecimal:
		encoder.structField(10)
		encoder.structField(5) // DecimalType
		encoder.i32(1, int32(column.Scale))
		encoder.i32(2, int32(column.Precision))
		encoder.end()
		encoder.end()
	case row.KindString, row.KindNull:
		encoder.structField(10)
		encoder.structField(1) // StringType
		encoder.end()
		encoder.end()
	case row.KindDate:
		encoder.structField(10)
		encoder.structField(6) // DateType
		encoder.end()
		encoder.end()
	case row.KindTimestamp:
		encoder.structField(10)
		encoder.structField(8)   // TimestampType
		encoder.boolean(1, true) // isAdjustedToUTC
		encoder.structField(2)   // TimeUnit
		encoder.structField(2)   // MICROS
		encoder.end()
		encoder.end()
		encoder.end()
		encoder.end()
	}
}
