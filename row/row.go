package row

import (
	"errors"
	"fmt"
	"hash/maphash"
	"iter"
	"math"
	"unsafe"
)

// Row is an immutable sequence of values, addressed by position. Row is
// comparable: two rows are == exactly when they hold Equal values in the same
// positions. The zero Row has no columns (every position reads NULL).
//
// A row does not know its width. Positions at or after Len read as NULL,
// because trailing NULLs are never stored. So appending a column to a schema
// never changes the identity of an existing row.
//
// # Encoding
//
// A Row holds one string, enc. A row whose values are all NULL (including a
// row with no values) has enc == "". Otherwise, let n be the position of the
// last non-NULL value plus one, and P the concatenated payload bytes of
// columns 0..n-1. Then enc is:
//
//	offset              size  content
//	0                   1     w, the offset width: 1, 2 or 4
//	1                   w     n, unsigned little-endian
//	1+w                 n     tag[i] = the Kind of column i (KindNull for a NULL)
//	1+w+n               n*w   end[i] = end of column i's payload in P,
//	                          unsigned little-endian, w bytes each
//	1+w+n+n*w           |P|   P
//
// Column i's payload is P[end[i-1]:end[i]], with end[-1] = 0. w is the
// smallest of 1, 2 and 4 for which both n and |P| are below 2^(8w). Payloads:
//
//	Null                      empty
//	Bool                      1 byte, 0 or 1
//	Int, Timestamp, Date      two's complement little-endian, minimal length
//	                          (0 to 8 bytes; 0 bytes is zero; read sign-extended)
//	Float                     8 bytes, little-endian IEEE 754 bits, canonical
//	                          (+0 for -0, one NaN bit pattern)
//	String, Bytes             the raw bytes
//	Decimal                   1 byte of scale (0 to 38), then the unscaled
//	                          number in two's complement little-endian,
//	                          minimal length (0 to 16 bytes)
//	Array, Struct, Map        a count and an encoded row (see Array, Struct
//	                          and Map)
//
// Every choice above is forced, so the encoding of a value sequence is
// unique, and string equality of enc is value equality. FromEncoding rejects
// any string that is not in this canonical form.
type Row struct{ enc string }

// header reads w and n. It must only be called on a non-empty row.
func header(e string) (w, n int) {
	switch e[0] {
	case 1:
		return 1, int(e[1])
	case 2:
		return 2, int(e[1]) | int(e[2])<<8
	default:
		return 4, int(e[1]) | int(e[2])<<8 | int(e[3])<<16 | int(e[4])<<24
	}
}

func readUint(e string, at, w int) int {
	switch w {
	case 1:
		return int(e[at])
	case 2:
		return int(e[at]) | int(e[at+1])<<8
	default:
		return int(e[at]) | int(e[at+1])<<8 | int(e[at+2])<<16 | int(e[at+3])<<24
	}
}

// span returns column i's kind and payload. i must be below n.
func span(e string, w, n, i int) (Kind, string) {
	k := Kind(e[1+w+i])
	if k == KindNull {
		return KindNull, ""
	}
	offs := 1 + w + n
	data := offs + n*w
	start := 0
	if i > 0 {
		start = readUint(e, offs+(i-1)*w, w)
	}
	end := readUint(e, offs+i*w, w)
	return k, e[data+start : data+end]
}

// Len returns the number of stored columns: the position of the last
// non-NULL value plus one. It is not the schema width.
func (r Row) Len() int {
	if r.enc == "" {
		return 0
	}
	_, n := header(r.enc)
	return n
}

// Get returns the value at position i, in O(1). Positions at or after Len
// return NULL. Get panics if i is negative. String and Bytes values share
// memory with the row; they do not allocate.
func (r Row) Get(i int) Value {
	if i < 0 {
		panic("row: negative position")
	}
	if r.enc == "" {
		return Value{}
	}
	w, n := header(r.enc)
	if i >= n {
		return Value{}
	}
	return decodeValue(span(r.enc, w, n, i))
}

func decodeValue(k Kind, p string) Value {
	switch k {
	case KindNull:
		return Value{}
	case KindBool:
		return Value{kind: KindBool, n: uint64(p[0])}
	case KindInt, KindTimestamp, KindDate:
		return Value{kind: k, n: uint64(decodeInt(p))}
	case KindFloat:
		return Value{kind: KindFloat, n: uint64(p[0]) | uint64(p[1])<<8 | uint64(p[2])<<16 | uint64(p[3])<<24 |
			uint64(p[4])<<32 | uint64(p[5])<<40 | uint64(p[6])<<48 | uint64(p[7])<<56}
	case KindDecimal:
		return decodeDecimal(p)
	default:
		return Value{kind: k, s: p}
	}
}

func decodeInt(p string) int64 {
	if len(p) == 0 {
		return 0
	}
	var u uint64
	for i := len(p) - 1; i >= 0; i-- {
		u = u<<8 | uint64(p[i])
	}
	shift := 64 - 8*uint(len(p))
	return int64(u<<shift) >> shift
}

// intLen returns the minimal number of bytes that hold x in two's complement.
func intLen(x int64) int {
	if x == 0 {
		return 0
	}
	n := 1
	for x < -128 || x > 127 {
		x >>= 8
		n++
	}
	return n
}

func appendInt(dst []byte, x int64) []byte {
	for range intLen(x) {
		dst = append(dst, byte(x))
		x >>= 8
	}
	return dst
}

// Kinds yields each stored position and its kind without decoding payloads.
func (stored Row) Kinds() iter.Seq2[int, Kind] {
	return func(yield func(int, Kind) bool) {
		if stored.enc == "" {
			return
		}
		width, count := header(stored.enc)
		tags := stored.enc[1+width : 1+width+count]
		for index := range count {
			if !yield(index, Kind(tags[index])) {
				return
			}
		}
	}
}

// All yields each stored position and its value, for positions 0..Len()-1.
func (r Row) All() iter.Seq2[int, Value] {
	return func(yield func(int, Value) bool) {
		if r.enc == "" {
			return
		}
		w, n := header(r.enc)
		for i := range n {
			if !yield(i, decodeValue(span(r.enc, w, n, i))) {
				return
			}
		}
	}
}

// Values returns the values at positions 0..width-1, appended to dst.
func (r Row) Values(dst []Value, width int) []Value {
	for i := range width {
		dst = append(dst, r.Get(i))
	}
	return dst
}

// String formats the stored values for display, such as (1, abc, NULL, 2.5).
func (r Row) String() string {
	b := []byte{'('}
	for i, v := range r.All() {
		if i > 0 {
			b = append(b, ", "...)
		}
		b = v.AppendText(b)
	}
	return string(append(b, ')'))
}

// Hash returns a hash of r that agrees with ==.
func (r Row) Hash(seed maphash.Seed) uint64 { return maphash.String(seed, r.enc) }

// Encoding returns the canonical encoding of r (see Row). It does not copy.
func (r Row) Encoding() string { return r.enc }

// ErrEncoding is returned (wrapped) by FromEncoding for invalid input.
var ErrEncoding = errors.New("row: invalid encoding")

// FromEncoding returns the row with encoding s. It checks that s is a
// canonical encoding, so that the result keeps the identity guarantees.
func FromEncoding(s string) (Row, error) { return fromEncoding(s, 0) }

// fromEncoding is FromEncoding for a row that is depth nested values deep.
func fromEncoding(s string, depth int) (Row, error) {
	if s == "" {
		return Row{}, nil
	}
	bad := func(msg string, args ...any) (Row, error) {
		return Row{}, fmt.Errorf("%w: %s", ErrEncoding, fmt.Sprintf(msg, args...))
	}
	w := int(s[0])
	if w != 1 && w != 2 && w != 4 {
		return bad("offset width %d", w)
	}
	if len(s) < 1+w {
		return bad("short header")
	}
	_, n := header(s)
	if n == 0 {
		return bad("zero columns")
	}
	data := 1 + w + n + n*w
	if data > len(s) || data < 0 {
		return bad("short offset table")
	}
	plen := len(s) - data
	if widthFor(n, plen) != w {
		return bad("offset width %d is not minimal", w)
	}
	prev := 0
	for i := range n {
		k := Kind(s[1+w+i])
		end := readUint(s, 1+w+n+i*w, w)
		if end < prev || end > plen {
			return bad("column %d: end offset %d out of order", i, end)
		}
		p := s[data+prev : data+end]
		prev = end
		switch k {
		case KindNull:
			if len(p) != 0 {
				return bad("column %d: null with payload", i)
			}
			if i == n-1 {
				return bad("trailing null")
			}
		case KindBool:
			if len(p) != 1 || p[0] > 1 {
				return bad("column %d: bad bool", i)
			}
		case KindInt, KindTimestamp, KindDate:
			if len(p) > 8 || intLen(decodeInt(p)) != len(p) {
				return bad("column %d: non-minimal integer", i)
			}
		case KindFloat:
			if len(p) != 8 {
				return bad("column %d: bad float", i)
			}
			bits := decodeValue(KindFloat, p).n
			if canonicalFloatBits(math.Float64frombits(bits)) != bits {
				return bad("column %d: non-canonical float", i)
			}
		case KindDecimal:
			if !validDecimalPayload(p) {
				return bad("column %d: bad decimal", i)
			}
		case KindString, KindBytes:
		case KindArray, KindStruct, KindMap:
			if err := checkNested(k, p, depth+1); err != nil {
				return bad("column %d: %v", i, err)
			}
		default:
			return bad("column %d: unknown kind %d", i, k)
		}
	}
	if prev != plen {
		return bad("trailing bytes")
	}
	return Row{enc: s}, nil
}

// widthFor returns the smallest offset width that holds n and plen.
func widthFor(n, plen int) int {
	m := max(n, plen)
	switch {
	case m <= 0xFF:
		return 1
	case m <= 0xFFFF:
		return 2
	case m <= 0xFFFFFFFF:
		return 4
	}
	panic("row: row larger than 4 GiB")
}

func putUint(b []byte, w, x int) {
	switch w {
	case 1:
		b[0] = byte(x)
	case 2:
		b[0], b[1] = byte(x), byte(x>>8)
	default:
		b[0], b[1], b[2], b[3] = byte(x), byte(x>>8), byte(x>>16), byte(x>>24)
	}
}

// encoder writes a row of known n and payload length into one allocation.
type encoder struct {
	buf             []byte
	w, n            int
	tags, offs, dat int
	pos             int // next payload write position, relative to dat
	col             int
}

// newEncoder returns an encoder for a row built in arena, or in memory of
// its own when arena is nil.
func newEncoder(arena *Arena, columns, payloadSize int) encoder {
	return prefixedEncoder(arena, columns, payloadSize, nil)
}

// A nested payload has its count before the row. Keep both in one
// allocation. The count does not affect the row's offset width.
func prefixedEncoder(arena *Arena, columns, payloadSize int, prefix []byte) encoder {
	width := widthFor(columns, payloadSize)
	size := len(prefix) + 1 + width + columns + columns*width + payloadSize
	result := encoder{w: width, n: columns}
	if arena == nil {
		result.buf = make([]byte, size)
	} else {
		result.buf = arena.take(size)
	}
	copy(result.buf, prefix)
	result.buf[len(prefix)] = byte(width)
	putUint(result.buf[len(prefix)+1:], width, columns)
	result.tags = len(prefix) + 1 + width
	result.offs = result.tags + columns
	result.dat = result.offs + columns*width
	return result
}

func (e *encoder) put(k Kind, p string) {
	e.buf[e.tags+e.col] = byte(k)
	copy(e.buf[e.dat+e.pos:], p)
	e.pos += len(p)
	putUint(e.buf[e.offs+e.col*e.w:], e.w, e.pos)
	e.col++
}

func (e *encoder) row() Row { return Row{enc: unsafe.String(&e.buf[0], len(e.buf))} }

// Project returns a row holding r's values at the given positions, in that
// order: position j of the result is r.Get(positions[j]). It allocates once,
// and not at all when the result is r itself (for example positions
// 0, 1, ..., k-1 with k >= r.Len()).
func Project(r Row, positions []int) Row { return project(nil, r, positions) }

// project is Project with the result built in arena, unless that is nil.
func project(arena *Arena, source Row, positions []int) Row {
	if source.enc == "" {
		return Row{}
	}
	w, n := header(source.enc)
	if len(positions) >= n {
		identity := true
		for j, p := range positions {
			if (j < n && p != j) || (j >= n && p < n) {
				identity = false
				break
			}
		}
		if identity {
			return source
		}
	}
	// Pass 1: the last non-null output position and the payload length.
	outN, plen := 0, 0
	for j, p := range positions {
		if p < 0 {
			panic("row: negative position")
		}
		if p >= n {
			continue
		}
		k, pay := span(source.enc, w, n, p)
		if k != KindNull {
			outN = j + 1
			plen += len(pay)
		}
	}
	if outN == 0 {
		return Row{}
	}
	e := newEncoder(arena, outN, plen)
	for _, p := range positions[:outN] {
		if p >= n {
			e.put(KindNull, "")
			continue
		}
		e.put(span(source.enc, w, n, p))
	}
	return e.row()
}

// Key returns the grouping or join key of r made of the values at the given
// positions. It is the same row as Project(r, positions); the name says what
// the result is for. Rows with equal keys have == keys. SQL joins must not
// match NULL keys; use AnyNull to skip them.
func Key(r Row, positions []int) Row { return Project(r, positions) }

// AnyNull reports whether r holds NULL at any of the given positions.
func AnyNull(r Row, positions []int) bool {
	if r.enc == "" {
		return len(positions) > 0
	}
	w, n := header(r.enc)
	for _, p := range positions {
		if p >= n || r.enc[1+w+p] == byte(KindNull) {
			return true
		}
	}
	return false
}

// Concat returns a row with a's values at positions 0..width-1 followed by
// b's values, as used for joins. width is the width of a's schema: it is
// needed because a does not store its trailing NULLs. Concat panics if a
// stores more than width values.
func Concat(a Row, width int, b Row) Row {
	an := a.Len()
	if an > width {
		panic("row: Concat: row is wider than width")
	}
	if b.enc == "" {
		return a
	}
	bw, bn := header(b.enc)
	plen := len(b.enc) - (1 + bw + bn + bn*bw)
	var aw int
	if an > 0 {
		aw, _ = header(a.enc)
		plen += len(a.enc) - (1 + aw + an + an*aw)
	}
	e := newEncoder(nil, width+bn, plen)
	for i := range an {
		e.put(span(a.enc, aw, an, i))
	}
	for range width - an {
		e.put(KindNull, "")
	}
	for i := range bn {
		e.put(span(b.enc, bw, bn, i))
	}
	return e.row()
}

// Make returns a row holding vals at positions 0..len(vals)-1.
func Make(vals ...Value) Row {
	var b Builder
	for _, v := range vals {
		b.Append(v)
	}
	return b.Row()
}
