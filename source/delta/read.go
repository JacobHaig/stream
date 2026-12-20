package delta

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"strings"

	"github.com/parquet-go/parquet-go"
	"github.com/parquet-go/parquet-go/deprecated"
	"github.com/parquet-go/parquet-go/format"
	"github.com/uhstray-io/stream/internal/decimal"
	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/storage"
)

const (
	// batchRows is how many rows a data file is decoded at a time.
	batchRows = 1024
	// readBuffer is the least a data file is read at a time, for each
	// column, so that object storage is not asked for every page header.
	// A preview uses the smaller one, to spend its budget on rows.
	readBuffer    = 256 << 10
	previewBuffer = 32 << 10
)

// errBudget is what a preview's read gets once its byte budget is spent.
var errBudget = errors.New("the preview's byte budget is spent")

// budget counts the bytes a preview may still read.
type budget struct {
	left  int64
	spent bool // a read was refused
}

// rangeReader reads byte ranges of a stored object.
type rangeReader struct {
	ctx    context.Context
	bucket storage.Bucket
	key    string
	size   int64
	limit  *budget // nil = none
}

func (ranges *rangeReader) ReadAt(data []byte, offset int64) (int, error) {
	if offset < 0 || offset >= ranges.size {
		return 0, io.EOF
	}
	wanted := min(int64(len(data)), ranges.size-offset)
	if wanted == 0 {
		return 0, nil
	}
	if ranges.limit != nil {
		if wanted > ranges.limit.left {
			ranges.limit.spent = true
			return 0, errBudget
		}
		ranges.limit.left -= wanted
	}
	object, err := storage.OpenRange(ranges.ctx, ranges.bucket, ranges.key, offset, wanted)
	if err != nil {
		return 0, err
	}
	defer object.Close()
	count, err := io.ReadFull(object, data[:wanted])
	if err == nil && count < len(data) {
		err = io.EOF
	}
	return count, err
}

// fileReader decodes one data file, against a snapshot's schema.
type fileReader struct {
	ctx     context.Context
	file    *parquet.File
	columns []fileColumn
	fixed   map[int]row.Value // the partition columns, by position

	group   int   // the row group being read
	left    int64 // its rows still to read
	readers []parquet.ColumnChunkValueReader
	values  []parquet.Value
	cells   [][]row.Value // by column, then by row
	builder row.Builder
}

// fileColumn is a column of the schema that the file holds.
type fileColumn struct {
	name     string
	position int // in the schema
	chunk    int // in the file's row groups
	convert  func(parquet.Value) (row.Value, error)
}

// damaged turns a panic of the Parquet library into an error: a file that
// is not what it claims to be must fail the read and not the process.
func damaged(err *error) {
	if cause := recover(); cause != nil {
		*err = fmt.Errorf("the Parquet file is damaged: %v", cause)
	}
}

// openFile reads the footer of a data file and matches its columns with the
// snapshot's schema.
func openFile(ctx context.Context, bucket storage.Bucket, snap *snapshot, data dataFile, buffer int, limit *budget) (reader *fileReader, err error) {
	defer damaged(&err)
	info, err := bucket.Stat(ctx, data.path)
	if errors.Is(err, storage.ErrNotExist) {
		return nil, errors.New("the file is gone, though the version being read needs it. " +
			"VACUUM may have removed it: run a full refresh of the pipeline")
	}
	if err != nil {
		return nil, err
	}
	if info.Size != data.size {
		return nil, fmt.Errorf("the file has %d bytes, but the log says %d", info.Size, data.size)
	}
	reader = &fileReader{ctx: ctx, group: -1, values: make([]parquet.Value, batchRows)}
	if reader.fixed, err = snap.partitionValues(data); err != nil {
		return nil, err
	}
	var content io.ReaderAt = &rangeReader{ctx: ctx, bucket: bucket, key: data.path, size: data.size, limit: limit}
	if data.size <= int64(buffer) {
		// One request, where the footer and each column would take their own.
		whole := make([]byte, data.size)
		if _, err := content.ReadAt(whole, 0); err != nil {
			return nil, err
		}
		content = bytes.NewReader(whole)
	}
	reader.file, err = parquet.OpenFile(content, data.size, parquet.SkipMagicBytes(true), parquet.OptimisticRead(true),
		parquet.SkipPageIndex(true), parquet.SkipBloomFilters(true), parquet.ReadBufferSize(buffer))
	if err != nil {
		return nil, err
	}
	for position, column := range snap.schema.Columns() {
		if snap.isPartition(column.Name) {
			continue
		}
		stored := findColumn(reader.file.Root().Columns(), column.Name)
		if stored == nil {
			continue // the column is newer than the file: NULL
		}
		if !stored.Leaf() || stored.Repeated() {
			return nil, fmt.Errorf("column %q is nested in the file", column.Name)
		}
		convert, err := converter(column, stored.Type())
		if err != nil {
			return nil, fmt.Errorf("column %q: %w", column.Name, err)
		}
		if convert != nil {
			reader.columns = append(reader.columns, fileColumn{column.Name, position, stored.Index(), convert})
			reader.cells = append(reader.cells, make([]row.Value, batchRows))
		}
	}
	return reader, nil
}

// findColumn returns the column with this name. Delta's names are not case
// sensitive, so a writer may spell one another way than the table does.
func findColumn(columns []*parquet.Column, name string) *parquet.Column {
	var found *parquet.Column
	for _, column := range columns {
		if column.Name() == name {
			return column
		}
		if strings.EqualFold(column.Name(), name) {
			found = column
		}
	}
	return found
}

// next returns the file's next rows, at most count and at most batchRows,
// or io.EOF after the last one.
func (reader *fileReader) next(count int) (rows []row.Row, err error) {
	defer damaged(&err)
	if err := reader.ctx.Err(); err != nil {
		return nil, err
	}
	for reader.left == 0 {
		reader.close()
		groups := reader.file.RowGroups()
		if reader.group++; reader.group >= len(groups) {
			return nil, io.EOF
		}
		group := groups[reader.group]
		reader.left = group.NumRows()
		for _, column := range reader.columns {
			reader.readers = append(reader.readers, parquet.NewColumnChunkValueReader(group.ColumnChunks()[column.chunk]))
		}
	}
	length := int(min(int64(count), batchRows, reader.left))
	for index, column := range reader.columns {
		if err := fill(reader.readers[index], reader.values[:length], reader.cells[index], column.convert); err != nil {
			return nil, fmt.Errorf("column %q: %w", column.name, err)
		}
	}
	reader.left -= int64(length)
	rows = make([]row.Row, length)
	for line := range rows {
		for position, value := range reader.fixed {
			reader.builder.Set(position, value)
		}
		for index, column := range reader.columns {
			reader.builder.Set(column.position, reader.cells[index][line])
		}
		rows[line] = reader.builder.Row()
	}
	return rows, nil
}

// fill reads one value for each element of values into cells. A value is
// converted as soon as it is read: its bytes belong to a page that the next
// read may give back.
func fill(source parquet.ValueReader, values []parquet.Value, cells []row.Value, convert func(parquet.Value) (row.Value, error)) error {
	for done := 0; done < len(values); {
		count, err := source.ReadValues(values[done:])
		for _, value := range values[done : done+count] {
			cells[done] = row.Null()
			if !value.IsNull() {
				var failed error
				if cells[done], failed = convert(value); failed != nil {
					return failed
				}
			}
			done++
		}
		if done == len(values) {
			return nil
		}
		if errors.Is(err, io.EOF) || (err == nil && count == 0) {
			return errors.New("it has fewer values than its row group has rows")
		}
		if err != nil {
			return err
		}
	}
	return nil
}

// close releases the pages of the row group being read.
func (reader *fileReader) close() {
	for _, column := range reader.readers {
		column.Close()
	}
	reader.readers = reader.readers[:0]
}

// converter returns how to read a stored value into a column. It is nil for
// a column the file marks as holding only NULLs. A stored type that does not
// agree with the table's schema is an error, never a guess.
func converter(column row.Column, stored parquet.Type) (func(parquet.Value) (row.Value, error), error) {
	kind := column.Kind
	var logical format.LogicalTypeValue
	if annotation := stored.LogicalType(); annotation != nil {
		logical = annotation.Value
	}
	if _, onlyNulls := logical.(*format.NullType); onlyNulls {
		return nil, nil
	}
	plain := logical == nil
	if integer, isInteger := logical.(*format.IntType); isInteger {
		plain = integer.IsSigned
	}
	physical := stored.Kind()
	switch {
	case kind == row.KindDecimal:
		if convert := decimalConverter(column, logical, physical); convert != nil {
			return convert, nil
		}
	case kind == row.KindBool && physical == parquet.Boolean:
		return func(value parquet.Value) (row.Value, error) { return row.Bool(value.Boolean()), nil }, nil
	case kind == row.KindInt && plain && physical == parquet.Int32:
		return func(value parquet.Value) (row.Value, error) { return row.Int(int64(value.Int32())), nil }, nil
	case kind == row.KindInt && plain && physical == parquet.Int64:
		return func(value parquet.Value) (row.Value, error) { return row.Int(value.Int64()), nil }, nil
	// An integer in a float column was written before the column widened.
	case kind == row.KindFloat && plain && physical == parquet.Int32:
		return func(value parquet.Value) (row.Value, error) { return row.Float(float64(value.Int32())), nil }, nil
	case kind == row.KindFloat && plain && physical == parquet.Int64:
		return func(value parquet.Value) (row.Value, error) { return row.Float(float64(value.Int64())), nil }, nil
	case kind == row.KindFloat && physical == parquet.Float:
		return func(value parquet.Value) (row.Value, error) { return row.Float(float64(value.Float())), nil }, nil
	case kind == row.KindFloat && physical == parquet.Double:
		return func(value parquet.Value) (row.Value, error) { return row.Float(value.Double()), nil }, nil
	case kind == row.KindBytes && plain && physical == parquet.ByteArray:
		return func(value parquet.Value) (row.Value, error) { return row.Bytes(value.ByteArray()), nil }, nil
	case kind == row.KindString && physical == parquet.ByteArray:
		switch logical.(type) {
		case nil, *format.StringType, *format.EnumType, *format.JsonType:
			return func(value parquet.Value) (row.Value, error) { return row.String(string(value.ByteArray())), nil }, nil
		}
	case kind == row.KindDate && physical == parquet.Int32:
		if _, isDate := logical.(*format.DateType); isDate {
			return func(value parquet.Value) (row.Value, error) { return row.Date(int64(value.Int32())), nil }, nil
		}
	case kind == row.KindTimestamp && physical == parquet.Int96:
		return func(value parquet.Value) (row.Value, error) { return int96Timestamp(value.Int96()), nil }, nil
	case kind == row.KindTimestamp && physical == parquet.Int64:
		if stamp, isStamp := logical.(*format.TimestampType); isStamp && stamp.IsAdjustedToUTC {
			switch stamp.Unit.Value.(type) {
			case *format.MilliSeconds:
				return milliTimestamp, nil
			case *format.MicroSeconds:
				return func(value parquet.Value) (row.Value, error) { return row.TimestampMicros(value.Int64()), nil }, nil
			case *format.NanoSeconds:
				return func(value parquet.Value) (row.Value, error) {
					return row.TimestampMicros(floorDivide(value.Int64(), 1000)), nil
				}, nil
			}
		}
	}
	return nil, fmt.Errorf("the file stores %s, which does not fit the table's type %s", stored, column.TypeName())
}

// integerDigits is how many digits a decimal needs to hold every integer of
// a bit width, as Delta's type widening counts them: an integer column may
// become decimal(10 + k1, k2) with k1 >= k2 >= 0, and a long one
// decimal(20 + k1, k2).
var integerDigits = map[int8]int{8: 3, 16: 5, 32: 10, 64: 20}

// decimalConverter returns how to read a stored decimal, or a stored integer
// that Delta's type widening later made a decimal, into a decimal column. It
// is nil when the stored type can hold a number the column cannot. A file
// written before the column widened may have a smaller precision and scale;
// its values are rescaled exactly.
//
// Parquet stores a decimal's unscaled number as an INT32 (precision 1 to 9),
// an INT64 (to 18), or big-endian two's complement in a FIXED_LEN_BYTE_ARRAY
// or a BYTE_ARRAY. Spark and Delta write the first three; Arrow writes
// FIXED_LEN_BYTE_ARRAY for every precision.
func decimalConverter(column row.Column, logical format.LogicalTypeValue, physical parquet.Kind) func(parquet.Value) (row.Value, error) {
	var storedScale, storedWhole int
	switch annotation := logical.(type) {
	case *format.DecimalType:
		storedScale, storedWhole = int(annotation.Scale), int(annotation.Precision-annotation.Scale)
	case *format.IntType:
		if !annotation.IsSigned || (physical != parquet.Int32 && physical != parquet.Int64) {
			return nil
		}
		storedWhole = integerDigits[annotation.BitWidth]
	case nil:
		switch physical {
		case parquet.Int32:
			storedWhole = integerDigits[32]
		case parquet.Int64:
			storedWhole = integerDigits[64]
		default:
			return nil
		}
	default:
		return nil
	}
	if storedWhole == 0 || storedScale > column.Scale || storedWhole > column.Precision-column.Scale {
		return nil
	}
	var unscaled func(parquet.Value) (decimal.Int128, error)
	switch physical {
	case parquet.Int32:
		unscaled = func(value parquet.Value) (decimal.Int128, error) { return decimal.FromInt64(int64(value.Int32())), nil }
	case parquet.Int64:
		unscaled = func(value parquet.Value) (decimal.Int128, error) { return decimal.FromInt64(value.Int64()), nil }
	case parquet.FixedLenByteArray, parquet.ByteArray:
		unscaled = func(value parquet.Value) (decimal.Int128, error) { return bigEndianInt128(value.ByteArray()) }
	default:
		return nil
	}
	return func(value parquet.Value) (row.Value, error) {
		number, err := unscaled(value)
		if err != nil {
			return row.Null(), err
		}
		rescaled, fits := decimal.Rescale(number, storedScale, column.Scale)
		if !fits || !rescaled.Fits(column.Precision) {
			return row.Null(), fmt.Errorf("the decimal %s does not fit %s",
				decimal.String(number, storedScale), column.TypeName())
		}
		return row.Decimal(rescaled.High, rescaled.Low, column.Scale), nil
	}
}

// bigEndianInt128 reads a two's-complement integer of big-endian bytes. It
// may have more than 16 bytes, when the ones in front only repeat the sign.
func bigEndianInt128(data []byte) (decimal.Int128, error) {
	if len(data) == 0 {
		return decimal.Int128{}, errors.New("a decimal is stored in no bytes")
	}
	fill := byte(0)
	if data[0]&0x80 != 0 {
		fill = 0xff
	}
	for len(data) > 16 {
		if data[0] != fill {
			return decimal.Int128{}, fmt.Errorf("a decimal of %d bytes is out of range", len(data))
		}
		data = data[1:]
	}
	if data[0]&0x80 != fill&0x80 {
		return decimal.Int128{}, errors.New("a decimal of more than 16 bytes is out of range")
	}
	var padded [16]byte
	for index := range 16 - len(data) {
		padded[index] = fill
	}
	copy(padded[16-len(data):], data)
	return decimal.Int128{High: int64(binary.BigEndian.Uint64(padded[:8])), Low: binary.BigEndian.Uint64(padded[8:])}, nil
}

func milliTimestamp(value parquet.Value) (row.Value, error) {
	millis := value.Int64()
	if millis > math.MaxInt64/1000 || millis < math.MinInt64/1000 {
		return row.Null(), fmt.Errorf("timestamp of %d milliseconds is out of range", millis)
	}
	return row.TimestampMicros(millis * 1000), nil
}

// int96Timestamp reads the timestamp Spark writes by default: the
// nanoseconds of the day in the first eight bytes, then the Julian day.
func int96Timestamp(stored deprecated.Int96) row.Value {
	const (
		unixEpochJulianDay = 2440588
		microsPerDay       = 86400 * 1_000_000
	)
	nanos := int64(uint64(stored[1])<<32 | uint64(stored[0]))
	days := int64(int32(stored[2])) - unixEpochJulianDay
	return row.TimestampMicros(days*microsPerDay + floorDivide(nanos, 1000))
}

// floorDivide rounds down, so that times before 1970 do not move forward.
func floorDivide(value, divisor int64) int64 {
	quotient := value / divisor
	if value%divisor < 0 {
		quotient--
	}
	return quotient
}
