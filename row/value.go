// Package row holds dynamic, schema-less data: values (Value), rows (Row),
// schemas that are inferred from data and evolve (Schema), and the rules for
// schema evolution (Evolve).
//
// A Row is a comparable Go value, so it can be a map key and a zset element.
// Two rows are the same Z-set element exactly when they hold the same values
// in the same positions. Trailing null values are not stored, so a row read
// before a column was appended and the same row read after are equal.
package row

import (
	"encoding/base64"
	"encoding/json/jsontext"
	"errors"
	"fmt"
	"hash/maphash"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/uhstray-io/stream/internal/decimal"
)

// Kind is the type of a Value or of a schema column.
type Kind uint8

// The kinds. The numeric values are stored in encoded rows and in schemas, so
// they must never change.
const (
	KindNull      Kind = 0
	KindBool      Kind = 1
	KindInt       Kind = 2 // int64
	KindFloat     Kind = 3 // float64
	KindString    Kind = 4 // UTF-8 text
	KindBytes     Kind = 5
	KindTimestamp Kind = 6  // microseconds since the Unix epoch, UTC
	KindDate      Kind = 7  // days since the Unix epoch
	KindDecimal   Kind = 8  // an exact number: a 128-bit integer and a scale (see Decimal)
	KindArray     Kind = 9  // a list of values (see Array)
	KindStruct    Kind = 10 // named fields (see Struct)
	KindMap       Kind = 11 // entries sorted by key (see Map)
	numKinds           = 12
)

var kindNames = [numKinds]string{"null", "bool", "int", "float", "string", "bytes", "timestamp", "date", "decimal", "array", "struct", "map"}

// String returns the lower-case kind name, such as "int".
func (k Kind) String() string {
	if k < numKinds {
		return kindNames[k]
	}
	return "kind(" + strconv.Itoa(int(k)) + ")"
}

// Valid reports whether k is a known kind.
func (k Kind) Valid() bool { return k < numKinds }

// ParseKind parses a kind name. Besides the names that Kind.String returns,
// it accepts common SQL names, case-insensitively: boolean, bigint, long,
// integer, double, real, varchar, text, binary, numeric, void. A decimal's
// precision and scale are not part of its kind, nor are the parts of a
// nested kind (see Column).
func ParseKind(s string) (Kind, error) {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "null", "void":
		return KindNull, nil
	case "bool", "boolean":
		return KindBool, nil
	case "int", "integer", "bigint", "long", "smallint", "tinyint":
		return KindInt, nil
	case "float", "double", "real":
		return KindFloat, nil
	case "string", "varchar", "text", "char":
		return KindString, nil
	case "bytes", "binary":
		return KindBytes, nil
	case "timestamp":
		return KindTimestamp, nil
	case "date":
		return KindDate, nil
	case "decimal", "numeric":
		return KindDecimal, nil
	case "array":
		return KindArray, nil
	case "struct":
		return KindStruct, nil
	case "map":
		return KindMap, nil
	}
	return 0, fmt.Errorf("row: unknown kind %q", s)
}

// MarshalText implements encoding.TextMarshaler.
func (k Kind) MarshalText() ([]byte, error) {
	if !k.Valid() {
		return nil, fmt.Errorf("row: invalid kind %d", k)
	}
	return []byte(kindNames[k]), nil
}

// UnmarshalText implements encoding.TextUnmarshaler.
func (k *Kind) UnmarshalText(b []byte) error {
	v, err := ParseKind(string(b))
	if err != nil {
		return err
	}
	*k = v
	return nil
}

// Value is one dynamically typed value. The zero Value is NULL.
//
// Values are small and are passed by value. Scalar kinds do not allocate;
// String and Bytes values hold a Go string.
//
// Value is comparable, and == is the same as Equal: it compares kind and
// value. Float values are stored canonically (-0 becomes +0 and every NaN is
// the same NaN), so equal floats are == and hash the same. Two decimals are
// == when their number and their scale are: 1.50 and 1.5 are not, which
// does not arise within one column, whose values all have its scale.
type Value struct {
	s     string // String and Bytes payload; a Decimal's number when an int64 cannot hold it; a nested value's payload; empty otherwise
	n     uint64 // Bool (0/1), Int, Timestamp, Date (int64 bits), Float (canonical bits), Decimal (low 64 bits)
	kind  Kind
	scale uint8 // Decimal only
}

const canonicalNaN = 0x7FF8000000000001

func canonicalFloatBits(f float64) uint64 {
	switch {
	case f != f:
		return canonicalNaN
	case f == 0:
		return 0
	}
	return math.Float64bits(f)
}

// Null returns the NULL value. It is the same as Value{}.
func Null() Value { return Value{} }

// Bool returns a Bool value.
func Bool(b bool) Value {
	if b {
		return Value{kind: KindBool, n: 1}
	}
	return Value{kind: KindBool}
}

// Int returns an Int value.
func Int(i int64) Value { return Value{kind: KindInt, n: uint64(i)} }

// Float returns a Float value. -0 is stored as +0 and every NaN as one NaN.
func Float(f float64) Value { return Value{kind: KindFloat, n: canonicalFloatBits(f)} }

// String returns a String value. It does not copy s.
func String(s string) Value { return Value{kind: KindString, s: s} }

// Bytes returns a Bytes value holding a copy of b.
func Bytes(b []byte) Value { return Value{kind: KindBytes, s: string(b)} }

// BytesString returns a Bytes value holding the bytes of s, without a copy.
func BytesString(s string) Value { return Value{kind: KindBytes, s: s} }

// Timestamp returns a Timestamp value for t, truncated to microseconds.
func Timestamp(t time.Time) Value { return Value{kind: KindTimestamp, n: uint64(t.UnixMicro())} }

// TimestampMicros returns a Timestamp value from microseconds since the Unix
// epoch, UTC.
func TimestampMicros(us int64) Value { return Value{kind: KindTimestamp, n: uint64(us)} }

// Date returns a Date value from days since the Unix epoch (1970-01-01 is 0).
func Date(days int64) Value { return Value{kind: KindDate, n: uint64(days)} }

// DateOf returns the Date value of t's calendar date in t's location.
func DateOf(t time.Time) Value {
	y, m, d := t.Date()
	u := time.Date(y, m, d, 0, 0, 0, 0, time.UTC)
	return Date(floorDiv(u.Unix(), 86400))
}

func floorDiv(a, b int64) int64 {
	q := a / b
	if (a%b != 0) && ((a < 0) != (b < 0)) {
		q--
	}
	return q
}

// Kind returns the value's kind.
func (v Value) Kind() Kind { return v.kind }

// IsNull reports whether v is NULL.
func (v Value) IsNull() bool { return v.kind == KindNull }

func (v Value) mustBe(k Kind) {
	if v.kind != k {
		panic("row: " + k.String() + " accessor called on " + v.kind.String() + " value")
	}
}

// Bool returns a Bool value's boolean. It panics for other kinds.
func (v Value) Bool() bool { v.mustBe(KindBool); return v.n != 0 }

// Int returns an Int value's integer. It panics for other kinds.
func (v Value) Int() int64 { v.mustBe(KindInt); return int64(v.n) }

// Float returns a Float value's number, or an Int value converted to float64
// (a column widened from int to float can still hold Int values). It panics
// for other kinds.
func (v Value) Float() float64 {
	if v.kind == KindInt {
		return float64(int64(v.n))
	}
	v.mustBe(KindFloat)
	return math.Float64frombits(v.n)
}

// Str returns the text of a String value or the bytes of a Bytes value as a
// string, without a copy. It panics for other kinds.
func (v Value) Str() string {
	if v.kind != KindBytes {
		v.mustBe(KindString)
	}
	return v.s
}

// Bytes returns a copy of the bytes of a Bytes or String value. It panics for
// other kinds.
func (v Value) Bytes() []byte { return []byte(v.Str()) }

// Micros returns a Timestamp value's microseconds since the Unix epoch. It
// panics for other kinds.
func (v Value) Micros() int64 { v.mustBe(KindTimestamp); return int64(v.n) }

// Days returns a Date value's days since the Unix epoch. It panics for other
// kinds.
func (v Value) Days() int64 { v.mustBe(KindDate); return int64(v.n) }

// Time returns a Timestamp value, or a Date value at midnight, as a UTC
// time. It panics for other kinds.
func (v Value) Time() time.Time {
	if v.kind == KindDate {
		return time.Unix(int64(v.n)*86400, 0).UTC()
	}
	v.mustBe(KindTimestamp)
	return time.UnixMicro(int64(v.n)).UTC()
}

// Equal reports whether a and b have the same kind and the same value. It is
// the identity used for rows: Int 1 and Float 1 are not Equal (Compare says
// they are the same number). It is the same as a == b.
func Equal(a, b Value) bool { return a == b }

// Hash returns a hash of v that agrees with Equal.
func (v Value) Hash(seed maphash.Seed) uint64 { return maphash.Comparable(seed, v) }

// rank groups kinds for Compare: Int and Float compare as numbers, and Date
// and Timestamp compare as instants.
var rank = [16]uint8{
	KindNull: 0, KindBool: 1, KindInt: 2, KindFloat: 2, KindDecimal: 2, KindString: 3,
	KindBytes: 4, KindDate: 5, KindTimestamp: 5, KindArray: 6, KindStruct: 7, KindMap: 8,
}

// Compare orders values the way SQL does, with NULLS FIRST. It returns -1, 0
// or +1.
//
//   - NULL sorts before every other value and equals NULL.
//   - Int, Float and Decimal compare as numbers, exactly (no rounding of
//     large ints, and decimals of any scale). NaN sorts after every other
//     number and equals NaN.
//   - Date and Timestamp compare as instants (a date is its midnight UTC).
//   - Bool: false < true. String and Bytes: byte-wise.
//   - Arrays compare element by element and then by length, structs field
//     by field, and maps entry by entry (key, then value) and then by count.
//   - Values of unrelated kinds sort by kind: Bool, numbers, String, Bytes,
//     dates and times, arrays, structs, maps.
func Compare(a, b Value) int {
	if a.kind == b.kind {
		switch a.kind {
		case KindNull:
			return 0
		case KindBool:
			return cmpU(a.n, b.n)
		case KindInt, KindTimestamp, KindDate:
			return cmpI(int64(a.n), int64(b.n))
		case KindFloat:
			return cmpF(math.Float64frombits(a.n), math.Float64frombits(b.n))
		case KindDecimal:
			return compareDecimals(a, b)
		case KindArray, KindStruct, KindMap:
			return compareNested(a, b)
		default:
			return strings.Compare(a.s, b.s)
		}
	}
	ra, rb := rank[a.kind&15], rank[b.kind&15]
	if ra != rb {
		return cmpU(uint64(ra), uint64(rb))
	}
	if a.kind == KindDecimal || b.kind == KindDecimal {
		return compareWithDecimal(a, b)
	}
	switch a.kind {
	case KindInt: // b is Float
		return cmpIF(int64(a.n), math.Float64frombits(b.n))
	case KindFloat: // b is Int
		return -cmpIF(int64(b.n), math.Float64frombits(a.n))
	case KindDate: // b is Timestamp
		return cmpDateTS(int64(a.n), int64(b.n))
	default: // Timestamp vs Date
		return -cmpDateTS(int64(b.n), int64(a.n))
	}
}

func cmpU(a, b uint64) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	}
	return 0
}

func cmpI(a, b int64) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	}
	return 0
}

func cmpF(a, b float64) int {
	an, bn := a != a, b != b
	switch {
	case an || bn:
		if an && bn {
			return 0
		}
		if an {
			return 1
		}
		return -1
	case a < b:
		return -1
	case a > b:
		return 1
	}
	return 0
}

// cmpIF compares an int64 with a float64 exactly.
func cmpIF(i int64, f float64) int {
	switch {
	case f != f:
		return -1 // NaN is the largest number
	case f >= 0x1p63:
		return -1
	case f < -0x1p63:
		return 1
	}
	t := math.Trunc(f)
	if c := cmpI(i, int64(t)); c != 0 {
		return c
	}
	return cmpF(0, f-t)
}

const microsPerDay = 86400 * 1_000_000

func cmpDateTS(days, us int64) int {
	// Avoid overflow: compare days first.
	ud := floorDiv(us, microsPerDay)
	if c := cmpI(days, ud); c != 0 {
		return c
	}
	if us-ud*microsPerDay > 0 {
		return -1
	}
	return 0
}

// String formats v for display: NULL, true, 42, 1.5, 1.0 (a float always
// shows a decimal point or exponent), the text of a string as is, bytes as
// 0x-prefixed hex, a timestamp as RFC 3339 with microseconds in UTC, a
// date as 2006-01-02, and an array, struct or map as JSON (see AppendJSON).
func (v Value) String() string { return string(v.AppendText(nil)) }

// AppendText appends the display form of v (see String) to dst.
func (v Value) AppendText(dst []byte) []byte {
	switch v.kind {
	case KindNull:
		return append(dst, "NULL"...)
	case KindBool:
		return strconv.AppendBool(dst, v.n != 0)
	case KindInt:
		return strconv.AppendInt(dst, int64(v.n), 10)
	case KindFloat:
		return appendFloat(dst, math.Float64frombits(v.n))
	case KindString:
		return append(dst, v.s...)
	case KindBytes:
		dst = append(dst, "0x"...)
		const hex = "0123456789abcdef"
		for i := 0; i < len(v.s); i++ {
			dst = append(dst, hex[v.s[i]>>4], hex[v.s[i]&15])
		}
		return dst
	case KindTimestamp:
		return v.Time().AppendFormat(dst, timestampLayout)
	case KindDate:
		return v.Time().AppendFormat(dst, time.DateOnly)
	case KindDecimal:
		return decimal.Append(dst, v.unscaled(), int(v.scale))
	case KindArray, KindStruct, KindMap:
		return v.AppendJSON(dst)
	}
	return append(dst, "?"...)
}

const timestampLayout = "2006-01-02T15:04:05.999999Z07:00"

func appendFloat(dst []byte, f float64) []byte {
	switch {
	case math.IsNaN(f):
		return append(dst, "NaN"...)
	case math.IsInf(f, 1):
		return append(dst, "Infinity"...)
	case math.IsInf(f, -1):
		return append(dst, "-Infinity"...)
	}
	start := len(dst)
	dst = strconv.AppendFloat(dst, f, 'g', -1, 64)
	for _, c := range dst[start:] {
		if c == '.' || c == 'e' {
			return dst
		}
	}
	return append(dst, ".0"...)
}

// AppendJSON appends v as a JSON value to dst: null, true/false, a number,
// or a string. Bytes are base64 strings, timestamps RFC 3339 strings, dates
// 2006-01-02 strings, and NaN and infinities the strings "NaN", "Infinity"
// and "-Infinity". A decimal is a string of its exact digits, such as
// "12.50": most JSON readers, JavaScript's among them, would read a number
// as a float and lose digits. A String value is always written as a JSON
// string, even when it holds nested JSON text. An array is a JSON array, and
// a struct or a map a JSON object, of the same forms of their parts.
func (v Value) AppendJSON(dst []byte) []byte {
	switch v.kind {
	case KindNull:
		return append(dst, "null"...)
	case KindBool, KindInt:
		return v.AppendText(dst)
	case KindFloat:
		f := math.Float64frombits(v.n)
		if math.IsNaN(f) || math.IsInf(f, 0) {
			dst = append(dst, '"')
			return append(appendFloat(dst, f), '"')
		}
		return strconv.AppendFloat(dst, f, 'g', -1, 64)
	case KindString:
		// On invalid UTF-8, AppendQuote writes U+FFFD and reports an
		// error; the replaced text is the best JSON form, so it is kept.
		out, _ := jsontext.AppendQuote(dst, v.s)
		return out
	case KindBytes:
		dst = append(dst, '"')
		dst = base64.StdEncoding.AppendEncode(dst, []byte(v.s))
		return append(dst, '"')
	case KindTimestamp, KindDate, KindDecimal:
		dst = append(dst, '"')
		dst = v.AppendText(dst)
		return append(dst, '"')
	case KindArray, KindStruct, KindMap:
		return appendNestedJSON(dst, v)
	}
	return append(dst, "null"...)
}

// ErrSyntax is returned (wrapped) by ParseTimestamp and ParseDate.
var ErrSyntax = errors.New("invalid syntax")

var timestampLayouts = []string{
	time.RFC3339Nano,
	"2006-01-02T15:04:05.999999999",
	"2006-01-02 15:04:05.999999999Z07:00",
	"2006-01-02 15:04:05.999999999",
	time.DateOnly,
}

// ParseTimestamp parses RFC 3339 text, or the same with a space instead of
// "T", with or without a zone (no zone means UTC), or a bare date.
func ParseTimestamp(s string) (Value, error) {
	for _, layout := range timestampLayouts {
		if t, err := time.Parse(layout, s); err == nil {
			return Timestamp(t), nil
		}
	}
	return Value{}, fmt.Errorf("row: timestamp %q: %w", s, ErrSyntax)
}

// ParseDate parses a date in the form 2006-01-02.
func ParseDate(s string) (Value, error) {
	t, err := time.Parse(time.DateOnly, s)
	if err != nil {
		return Value{}, fmt.Errorf("row: date %q: %w", s, ErrSyntax)
	}
	return DateOf(t), nil
}
