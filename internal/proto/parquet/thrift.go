package parquet

// Parquet keeps its metadata as Thrift structures in the compact protocol.
// This is the encoder for the parts the writer needs: integers, strings,
// booleans, nested structs and lists. There is no decoder, because the
// prototype only writes.
//
// The compact protocol writes a field as a header byte, then its value.
// When a field id follows the previous one by 15 or less, the difference
// fits in the top half of the header byte; otherwise the id is a zigzag
// varint of its own. A struct ends with a zero byte.

// Thrift compact field types.
const (
	tBoolTrue  = 1
	tBoolFalse = 2
	tI32       = 5
	tI64       = 6
	tBinary    = 8
	tList      = 9
	tStruct    = 12
)

// thrift builds a compact-protocol message in buf.
type thrift struct {
	buf   []byte
	last  int   // id of the last field written in the open struct
	outer []int // the last of each enclosing struct
}

func (encoder *thrift) uvarint(value uint64) {
	for value >= 0x80 {
		encoder.buf = append(encoder.buf, byte(value)|0x80)
		value >>= 7
	}
	encoder.buf = append(encoder.buf, byte(value))
}

// zigzag maps signed to unsigned so that small negatives stay short.
func zigzag(value int64) uint64 { return uint64(value<<1) ^ uint64(value>>63) }

func (encoder *thrift) field(fieldID int, typ byte) {
	if delta := fieldID - encoder.last; delta > 0 && delta <= 15 {
		encoder.buf = append(encoder.buf, byte(delta)<<4|typ)
	} else {
		encoder.buf = append(encoder.buf, typ)
		encoder.uvarint(zigzag(int64(fieldID)))
	}
	encoder.last = fieldID
}

// begin opens a struct: field ids inside start counting from zero again.
func (encoder *thrift) begin() {
	encoder.outer = append(encoder.outer, encoder.last)
	encoder.last = 0
}

func (encoder *thrift) end() {
	encoder.buf = append(encoder.buf, 0)
	encoder.last = encoder.outer[len(encoder.outer)-1]
	encoder.outer = encoder.outer[:len(encoder.outer)-1]
}

// structField opens a struct-valued field.
func (encoder *thrift) structField(fieldID int) {
	encoder.field(fieldID, tStruct)
	encoder.begin()
}

func (encoder *thrift) i32(fieldID int, value int32) {
	encoder.field(fieldID, tI32)
	encoder.uvarint(zigzag(int64(value)))
}

func (encoder *thrift) i64(fieldID int, value int64) {
	encoder.field(fieldID, tI64)
	encoder.uvarint(zigzag(value))
}

func (encoder *thrift) boolean(fieldID int, value bool) {
	if value {
		encoder.field(fieldID, tBoolTrue)
	} else {
		encoder.field(fieldID, tBoolFalse)
	}
}

func (encoder *thrift) str(fieldID int, value string) {
	encoder.field(fieldID, tBinary)
	encoder.elemStr(value)
}

// list opens a list field of size elements of type elem. The caller writes
// the elements itself, with elemStr, elemI32, or begin and end for a struct.
func (encoder *thrift) list(fieldID int, elem byte, size int) {
	encoder.field(fieldID, tList)
	if size < 15 {
		encoder.buf = append(encoder.buf, byte(size)<<4|elem)
	} else {
		encoder.buf = append(encoder.buf, 0xf0|elem)
		encoder.uvarint(uint64(size))
	}
}

// List elements carry no field header: only their value.

func (encoder *thrift) elemStr(value string) {
	encoder.uvarint(uint64(len(value)))
	encoder.buf = append(encoder.buf, value...)
}

func (encoder *thrift) elemI32(value int32) { encoder.uvarint(zigzag(int64(value))) }
