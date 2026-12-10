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

func (t *thrift) uvarint(x uint64) {
	for x >= 0x80 {
		t.buf = append(t.buf, byte(x)|0x80)
		x >>= 7
	}
	t.buf = append(t.buf, byte(x))
}

// zigzag maps signed to unsigned so that small negatives stay short.
func zigzag(v int64) uint64 { return uint64(v<<1) ^ uint64(v>>63) }

func (t *thrift) field(id int, typ byte) {
	if d := id - t.last; d > 0 && d <= 15 {
		t.buf = append(t.buf, byte(d)<<4|typ)
	} else {
		t.buf = append(t.buf, typ)
		t.uvarint(zigzag(int64(id)))
	}
	t.last = id
}

// begin opens a struct: field ids inside start counting from zero again.
func (t *thrift) begin() {
	t.outer = append(t.outer, t.last)
	t.last = 0
}

func (t *thrift) end() {
	t.buf = append(t.buf, 0)
	t.last = t.outer[len(t.outer)-1]
	t.outer = t.outer[:len(t.outer)-1]
}

// structField opens a struct-valued field.
func (t *thrift) structField(id int) {
	t.field(id, tStruct)
	t.begin()
}

func (t *thrift) i32(id int, v int32) { t.field(id, tI32); t.uvarint(zigzag(int64(v))) }
func (t *thrift) i64(id int, v int64) { t.field(id, tI64); t.uvarint(zigzag(v)) }

func (t *thrift) boolean(id int, v bool) {
	if v {
		t.field(id, tBoolTrue)
	} else {
		t.field(id, tBoolFalse)
	}
}

func (t *thrift) str(id int, s string) {
	t.field(id, tBinary)
	t.elemStr(s)
}

// list opens a list field of n elements of type elem. The caller writes the
// elements itself, with elemStr, elemI32, or begin and end for a struct.
func (t *thrift) list(id int, elem byte, n int) {
	t.field(id, tList)
	if n < 15 {
		t.buf = append(t.buf, byte(n)<<4|elem)
	} else {
		t.buf = append(t.buf, 0xf0|elem)
		t.uvarint(uint64(n))
	}
}

// List elements carry no field header: only their value.

func (t *thrift) elemStr(s string) {
	t.uvarint(uint64(len(s)))
	t.buf = append(t.buf, s...)
}

func (t *thrift) elemI32(v int32) { t.uvarint(zigzag(int64(v))) }
