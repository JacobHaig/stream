package row

import (
	"fmt"
	"math"

	"github.com/uhstray-io/stream/internal/decimal"
)

// MaxDecimalPrecision is the most digits a decimal holds.
const MaxDecimalPrecision = decimal.MaxPrecision

// Decimal returns a Decimal value: the number unscaled × 10^-scale, where
// unscaled is the 128-bit two's-complement integer high × 2^64 + low. The
// scale is 0 to MaxDecimalPrecision. Its precision is not part of the
// value: it is the column's (see Column).
//
// It panics for a scale out of range, or an unscaled number of more than
// MaxDecimalPrecision digits.
func Decimal(high int64, low uint64, scale int) Value {
	number := decimal.Int128{High: high, Low: low}
	if scale < 0 || scale > MaxDecimalPrecision || !number.Fits(MaxDecimalPrecision) {
		panic(fmt.Sprintf("row: decimal %s at scale %d is out of range", decimal.String(number, 0), scale))
	}
	value := Value{kind: KindDecimal, n: low, scale: uint8(scale)}
	if _, fits := number.Int64(); !fits {
		value.s = string(appendWide(nil, number))
	}
	return value
}

// ParseDecimal reads text, such as "12.5" or "-1e3", as a value of
// DECIMAL(precision, scale): it rounds the number half away from zero to the
// scale, and fails when it has more digits than the precision allows.
func ParseDecimal(text string, precision, scale int) (Value, error) {
	if precision < 1 || precision > MaxDecimalPrecision || scale < 0 || scale > precision {
		return Value{}, fmt.Errorf("row: DECIMAL(%d, %d) is not a type: the precision is 1 to %d and the scale 0 to the precision", precision, scale, MaxDecimalPrecision)
	}
	if number, from, short := decimal.ParseShort(text); short {
		number, fits := decimal.Rescale(number, from, scale)
		if !fits || !number.Fits(precision) {
			return Value{}, fmt.Errorf("row: decimal %q does not fit DECIMAL(%d, %d)", text, precision, scale)
		}
		return Decimal(number.High, number.Low, scale), nil
	}
	whole, from, err := decimal.Parse(text)
	if err != nil {
		return Value{}, fmt.Errorf("row: decimal %q: %w", text, ErrSyntax)
	}
	number, fits := decimal.Round(whole, from, scale, precision)
	if !fits {
		return Value{}, fmt.Errorf("row: decimal %q does not fit DECIMAL(%d, %d)", text, precision, scale)
	}
	return Decimal(number.High, number.Low, scale), nil
}

// Decimal returns a Decimal value's unscaled number, as Decimal takes it,
// and its scale. It panics for other kinds.
func (value Value) Decimal() (high int64, low uint64, scale int) {
	value.mustBe(KindDecimal)
	number := value.unscaled()
	return number.High, number.Low, int(value.scale)
}

// unscaled returns a Decimal value's unscaled number.
func (value Value) unscaled() decimal.Int128 {
	if value.s == "" {
		return decimal.FromInt64(int64(value.n))
	}
	return readWide(value.s)
}

// The payload of a Decimal in an encoded row is a byte of scale and then the
// unscaled number in two's complement, little-endian, in the fewest bytes
// (0 to 16). A Value keeps those bytes as its string when an int64 cannot
// hold the number, so that reading one from a row does not allocate.

// appendWide appends the number in two's complement, little-endian, in the
// fewest bytes.
func appendWide(dst []byte, number decimal.Int128) []byte {
	if value, fits := number.Int64(); fits {
		return appendInt(dst, value)
	}
	for range 8 {
		dst = append(dst, byte(number.Low))
		number.Low >>= 8
	}
	high := number.High
	for range highLen(high) {
		dst = append(dst, byte(high))
		high >>= 8
	}
	return dst
}

// highLen returns how many bytes the high word of a number takes that an
// int64 cannot hold: at least one, which carries the sign.
func highLen(high int64) int { return max(intLen(high), 1) }

// readWide reads what appendWide wrote: 9 to 16 bytes.
func readWide(text string) decimal.Int128 {
	var low uint64
	for index := 7; index >= 0; index-- {
		low = low<<8 | uint64(text[index])
	}
	return decimal.Int128{High: decodeInt(text[8:]), Low: low}
}

// decodeDecimal returns the value of a Decimal payload.
func decodeDecimal(payload string) Value {
	value := Value{kind: KindDecimal, scale: payload[0]}
	digits := payload[1:]
	if len(digits) <= 8 {
		value.n = uint64(decodeInt(digits))
		return value
	}
	value.s = digits
	value.n = readWide(digits).Low
	return value
}

// AppendDecimalPayload appends the bytes a Decimal value is stored as in an
// encoded row (see Row): a byte of scale and the unscaled number. It panics
// for other kinds.
func (value Value) AppendDecimalPayload(dst []byte) []byte {
	value.mustBe(KindDecimal)
	return appendDecimalPayload(dst, value)
}

// DecimalFromPayload returns the Decimal value stored as payload, which
// AppendDecimalPayload wrote. It checks that the payload is canonical. The
// value may share memory with payload.
func DecimalFromPayload(payload string) (Value, error) {
	if !validDecimalPayload(payload) {
		return Value{}, fmt.Errorf("%w: bad decimal", ErrEncoding)
	}
	return decodeDecimal(payload), nil
}

// appendDecimalPayload appends the payload of a Decimal value.
func appendDecimalPayload(dst []byte, value Value) []byte {
	dst = append(dst, value.scale)
	if value.s != "" {
		return append(dst, value.s...)
	}
	return appendInt(dst, int64(value.n))
}

// validDecimalPayload reports whether a payload is canonical: a scale in
// range and a number in the fewest bytes with at most 38 digits.
func validDecimalPayload(payload string) bool {
	if len(payload) == 0 || len(payload) > 17 || payload[0] > MaxDecimalPrecision {
		return false
	}
	digits := payload[1:]
	if len(digits) <= 8 {
		return intLen(decodeInt(digits)) == len(digits)
	}
	number := readWide(digits)
	if _, fits := number.Int64(); fits || highLen(number.High) != len(digits)-8 {
		return false
	}
	return number.Fits(MaxDecimalPrecision)
}

// compareDecimals compares two Decimal values as numbers.
func compareDecimals(left, right Value) int {
	return decimal.Compare(left.unscaled(), int(left.scale), right.unscaled(), int(right.scale))
}

// compareWithDecimal compares two numbers of different kinds, one of them a
// Decimal, exactly.
func compareWithDecimal(left, right Value) int {
	if right.kind == KindDecimal {
		return -compareWithDecimal(right, left)
	}
	number, scale := left.unscaled(), int(left.scale)
	if right.kind == KindInt {
		return decimal.Compare(number, scale, decimal.FromInt64(int64(right.n)), 0)
	}
	return decimal.CompareFloat(number, scale, math.Float64frombits(right.n))
}
