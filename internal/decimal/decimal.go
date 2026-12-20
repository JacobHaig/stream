// Package decimal is the arithmetic of exact decimal numbers: an unscaled
// 128-bit integer and a scale, the number being unscaled × 10^-scale. It is
// the arithmetic behind SQL's DECIMAL(p, s), where p, the precision, is at
// most MaxPrecision digits.
//
// Every operation is exact, or rounds once, half away from zero (Spark's
// HALF_UP). An operation whose result the caller's type cannot hold reports
// false; nothing here wraps around. The common cases work on two 64-bit
// words; a result that needs more than 128 bits on the way, such as a
// product before it is rounded to a smaller scale, is worked out with
// math/big.
package decimal

import (
	"math"
	"math/big"
	"math/bits"
)

// MaxPrecision is the most digits a decimal holds: 10^38 is below 2^127,
// so every such number fits an Int128.
const MaxPrecision = 38

// Int128 is a 128-bit integer in two's complement.
type Int128 struct {
	High int64
	Low  uint64
}

// FromInt64 returns value as an Int128.
func FromInt64(value int64) Int128 { return Int128{High: value >> 63, Low: uint64(value)} }

// Int64 returns the number, and false when an int64 cannot hold it.
func (number Int128) Int64() (int64, bool) {
	return int64(number.Low), number.High == int64(number.Low)>>63
}

// Sign returns -1, 0 or +1.
func (number Int128) Sign() int {
	switch {
	case number.High < 0:
		return -1
	case number.High == 0 && number.Low == 0:
		return 0
	}
	return 1
}

// Neg returns -number. It is wrong only for -2^127, which no decimal is.
func (number Int128) Neg() Int128 {
	low, borrow := bits.Sub64(0, number.Low, 0)
	return Int128{High: -number.High - int64(borrow), Low: low}
}

// Add returns number + other, and false when 128 bits cannot hold it. In
// Add, Sub and Mul, 128 bits hold the numbers from -(2^127 - 1) to
// 2^127 - 1.
func (number Int128) Add(other Int128) (Int128, bool) {
	low, carry := bits.Add64(number.Low, other.Low, 0)
	high := number.High + other.High + int64(carry)
	// The sum overflows when both have one sign and it has the other.
	fits := (number.High^high)&(other.High^high) >= 0 && !isLowest(high, low)
	return Int128{High: high, Low: low}, fits
}

// Sub returns number - other, and false when 128 bits cannot hold it.
func (number Int128) Sub(other Int128) (Int128, bool) {
	low, borrow := bits.Sub64(number.Low, other.Low, 0)
	high := number.High - other.High - int64(borrow)
	fits := (number.High^other.High)&(number.High^high) >= 0 && !isLowest(high, low)
	return Int128{High: high, Low: low}, fits
}

// isLowest reports whether a number is -2^127, which has no negation. It
// counts as out of range, so the range is the same on both sides of zero.
func isLowest(high int64, low uint64) bool { return high == math.MinInt64 && low == 0 }

// Mul returns number × other, and false when 128 bits cannot hold it.
func (number Int128) Mul(other Int128) (Int128, bool) {
	negative := (number.Sign() < 0) != (other.Sign() < 0)
	left, right := number.abs(), other.abs()
	if left.High != 0 && right.High != 0 {
		return Int128{}, false
	}
	if left.High != 0 {
		left, right = right, left
	}
	// left < 2^64 now.
	carry, low := bits.Mul64(left.Low, right.Low)
	top, middle := bits.Mul64(left.Low, uint64(right.High))
	high, overflow := bits.Add64(middle, carry, 0)
	if top != 0 || overflow != 0 || high >= 1<<63 {
		return Int128{}, false
	}
	product := Int128{High: int64(high), Low: low}
	if negative {
		product = product.Neg()
	}
	return product, true
}

// abs returns the absolute value as an unsigned 128-bit number, held in the
// same two words.
func (number Int128) abs() Int128 {
	if number.High < 0 {
		return number.Neg()
	}
	return number
}

// Cmp returns -1, 0 or +1 as number is less than, equal to or more than
// other.
func (number Int128) Cmp(other Int128) int {
	switch {
	case number.High < other.High:
		return -1
	case number.High > other.High:
		return 1
	case number.Low < other.Low:
		return -1
	case number.Low > other.Low:
		return 1
	}
	return 0
}

// Big returns the number as a new big.Int.
func (number Int128) Big() *big.Int {
	total := big.NewInt(number.High)
	total.Lsh(total, 64)
	return total.Add(total, new(big.Int).SetUint64(number.Low))
}

// FromBig returns value as an Int128, and false when it needs more bits.
func FromBig(value *big.Int) (Int128, bool) {
	if value.BitLen() > 127 {
		return Int128{}, false
	}
	var magnitude big.Int
	magnitude.Abs(value)
	words := magnitude.Bits()
	var low, high uint64
	if bits.UintSize == 64 {
		if len(words) > 0 {
			low = uint64(words[0])
		}
		if len(words) > 1 {
			high = uint64(words[1])
		}
	} else {
		var digits [16]byte
		magnitude.FillBytes(digits[:])
		for index := range 8 {
			high = high<<8 | uint64(digits[index])
			low = low<<8 | uint64(digits[8+index])
		}
	}
	number := Int128{High: int64(high), Low: low}
	if value.Sign() < 0 {
		number = number.Neg()
	}
	return number, true
}

// powers holds 10^0 to 10^38.
var powers = func() [MaxPrecision + 1]Int128 {
	var table [MaxPrecision + 1]Int128
	table[0] = FromInt64(1)
	for exponent := 1; exponent <= MaxPrecision; exponent++ {
		table[exponent], _ = table[exponent-1].Mul(FromInt64(10))
	}
	return table
}()

// Pow10 returns 10^exponent, for exponent from 0 to MaxPrecision.
func Pow10(exponent int) Int128 { return powers[exponent] }

// Fits reports whether number has at most precision digits:
// |number| < 10^precision.
func (number Int128) Fits(precision int) bool {
	if precision > MaxPrecision {
		return true
	}
	return number.abs().Cmp(powers[precision]) < 0 && number.High != math.MinInt64
}

// Rescale returns number, read at scale from, as a number at scale target: it
// multiplies by 10^(target-from), or divides by 10^(from-target) and rounds half
// away from zero. It reports false when 128 bits cannot hold the result.
func Rescale(number Int128, from, target int) (Int128, bool) {
	switch {
	case target == from:
		return number, true
	case target > from:
		if target-from > MaxPrecision {
			return number, number.Sign() == 0
		}
		return number.Mul(powers[target-from])
	}
	if from-target > MaxPrecision {
		return Int128{}, true // below half of the last place kept
	}
	return roundDivide(number, powers[from-target]), true
}

// roundDivide returns number / divisor rounded half away from zero, for a
// positive divisor.
func roundDivide(number, divisor Int128) Int128 {
	value, small := number.Int64()
	over, smallDivisor := divisor.Int64()
	if small && smallDivisor {
		quotient, rest := value/over, absInt64(value%over)
		if over-rest <= rest {
			if value < 0 {
				quotient--
			} else {
				quotient++
			}
		}
		return FromInt64(quotient)
	}
	quotient := RoundQuotient(number.Big(), divisor.Big())
	result, _ := FromBig(quotient)
	return result
}

// absInt64 returns |value| for a value that is not math.MinInt64.
func absInt64(value int64) int64 {
	if value < 0 {
		return -value
	}
	return value
}

// RoundQuotient returns dividend / divisor rounded half away from zero. The
// divisor must not be zero.
func RoundQuotient(dividend, divisor *big.Int) *big.Int {
	var quotient, rest big.Int
	quotient.QuoRem(dividend, divisor, &rest) // truncated toward zero
	if rest.Sign() == 0 {
		return &quotient
	}
	var twice, magnitude big.Int
	twice.Lsh(twice.Abs(&rest), 1)
	if twice.Cmp(magnitude.Abs(divisor)) >= 0 {
		if (dividend.Sign() < 0) != (divisor.Sign() < 0) {
			quotient.Sub(&quotient, big.NewInt(1))
		} else {
			quotient.Add(&quotient, big.NewInt(1))
		}
	}
	return &quotient
}

// RescaleBig is Rescale for a number of any size. It returns a new big.Int.
func RescaleBig(number *big.Int, from, target int) *big.Int {
	switch {
	case target == from:
		return new(big.Int).Set(number)
	case target > from:
		return new(big.Int).Mul(number, bigPow10(target-from))
	}
	return RoundQuotient(number, bigPow10(from-target))
}

// bigPow10 returns 10^exponent as a new big.Int.
func bigPow10(exponent int) *big.Int {
	return new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(exponent)), nil)
}

// Compare returns -1, 0 or +1 as left × 10^-leftScale is less than, equal
// to or more than right × 10^-rightScale.
func Compare(left Int128, leftScale int, right Int128, rightScale int) int {
	if leftScale == rightScale {
		return left.Cmp(right)
	}
	if leftSign, rightSign := left.Sign(), right.Sign(); leftSign != rightSign {
		return cmpInt(leftSign, rightSign)
	}
	if leftScale < rightScale {
		if scaled, fits := Rescale(left, leftScale, rightScale); fits {
			return scaled.Cmp(right)
		}
	} else if scaled, fits := Rescale(right, rightScale, leftScale); fits {
		return left.Cmp(scaled)
	}
	scale := max(leftScale, rightScale)
	return RescaleBig(left.Big(), leftScale, scale).Cmp(RescaleBig(right.Big(), rightScale, scale))
}

func cmpInt(left, right int) int {
	switch {
	case left < right:
		return -1
	case left > right:
		return 1
	}
	return 0
}

// Rat returns the number as an exact fraction.
func Rat(number Int128, scale int) *big.Rat {
	return new(big.Rat).SetFrac(number.Big(), bigPow10(scale))
}

// CompareFloat compares number × 10^-scale with value exactly. NaN is larger
// than every number, as row.Compare orders it.
func CompareFloat(number Int128, scale int, value float64) int {
	switch {
	case math.IsNaN(value), math.IsInf(value, 1):
		return -1
	case math.IsInf(value, -1):
		return 1
	}
	return Rat(number, scale).Cmp(new(big.Rat).SetFloat64(value))
}

// Float64 returns the float64 nearest to number × 10^-scale.
func Float64(number Int128, scale int) float64 {
	// Both are exact as float64s, and one division rounds once.
	if value, small := number.Int64(); small && absInt64(value) < 1<<53 && scale <= 22 {
		return float64(value) / math.Pow10(scale)
	}
	value, _ := Rat(number, scale).Float64()
	return value
}

// FromFloat64 returns the exact value of a finite float64 rounded half away
// from zero to scale, and false when it is not finite or needs more than
// precision digits.
func FromFloat64(value float64, scale, precision int) (Int128, bool) {
	if math.IsNaN(value) || math.IsInf(value, 0) {
		return Int128{}, false
	}
	// A float64 is a whole number times a power of two.
	mantissa, exponent := math.Frexp(value)
	whole := new(big.Int)
	new(big.Float).SetFloat64(math.Ldexp(mantissa, 53)).Int(whole)
	exponent -= 53
	scaled := new(big.Int).Mul(whole, bigPow10(scale))
	var result *big.Int
	if exponent >= 0 {
		result = scaled.Lsh(scaled, uint(exponent))
	} else {
		result = RoundQuotient(scaled, new(big.Int).Lsh(big.NewInt(1), uint(-exponent)))
	}
	number, fits := FromBig(result)
	return number, fits && number.Fits(precision)
}
