package dataflow

import (
	"encoding/binary"
	"fmt"
	"math"
	"math/big"
	"math/bits"
)

// Exact sums.
//
// A running float64 total is rounded after every addition, so subtracting a
// value does not undo adding it: 1e16 + 1.25 - 1e16 is 2, not 1.25. A total
// kept that way depends on the order of the changes and on what was once in
// the group. The sums here are never rounded. They hold the mathematical
// total, and only reading one rounds it, once. So the result depends on
// nothing but the rows that are in the group: not on their order, on how
// they were split over epochs, pieces or workers, or on a restart.

// IntegerSum is an exact sum of 64-bit integers: a 128-bit number in two's
// complement. Every int64 total of up to 2^63 rows fits, so it cannot
// overflow. Its fields are exported only so that encoding/gob can save it.
type IntegerSum struct {
	High int64
	Low  uint64
}

// Add adds value weight times. A negative weight takes it out.
func (sum *IntegerSum) Add(value, weight int64) {
	high, low := bits.Mul64(uint64(value), uint64(weight))
	// Mul64 reads a negative number as 2^64 too large.
	if value < 0 {
		high -= uint64(weight)
	}
	if weight < 0 {
		high -= uint64(value)
	}
	*sum = sum.plus(IntegerSum{High: int64(high), Low: low})
}

func (sum IntegerSum) plus(other IntegerSum) IntegerSum {
	low, carry := bits.Add64(sum.Low, other.Low, 0)
	return IntegerSum{High: sum.High + other.High + int64(carry), Low: low}
}

// Int64 returns the sum, and false when an int64 cannot hold it.
func (sum IntegerSum) Int64() (int64, bool) {
	return int64(sum.Low), sum.High == int64(sum.Low)>>63
}

// String returns the sum in decimal.
func (sum IntegerSum) String() string { return sum.wide().String() }

func (sum IntegerSum) isZero() bool { return sum.High == 0 && sum.Low == 0 }

// wide returns the sum as a new big.Int.
func (sum IntegerSum) wide() *big.Int {
	total := big.NewInt(sum.High)
	total.Lsh(total, 64)
	return total.Add(total, new(big.Int).SetUint64(sum.Low))
}

// magnitude returns the absolute value.
func (sum IntegerSum) magnitude() (negative bool, high, low uint64) {
	if sum.High >= 0 {
		return false, uint64(sum.High), sum.Low
	}
	sum = sum.negated()
	return true, uint64(sum.High), sum.Low
}

func (sum IntegerSum) negated() IntegerSum {
	low, borrow := bits.Sub64(0, sum.Low, 0)
	return IntegerSum{High: -sum.High - int64(borrow), Low: low}
}

// shiftLeft multiplies the sum by 2^by. It reports false when the result
// needs more than 126 bits and a sign, so two results that fit can be added.
func (sum IntegerSum) shiftLeft(by int) (IntegerSum, bool) {
	sign := uint64(sum.High >> 63)
	if length128(uint64(sum.High)^sign, sum.Low^sign)+by > 126 {
		return IntegerSum{}, false
	}
	if by >= 64 {
		return IntegerSum{High: int64(sum.Low << (by - 64))}, true
	}
	return IntegerSum{High: sum.High<<by | int64(sum.Low>>(64-by)), Low: sum.Low << by}, true
}

// shiftRight divides the sum by 2^by, where nothing is lost.
func (sum IntegerSum) shiftRight(by int) IntegerSum {
	if by >= 64 {
		return IntegerSum{High: sum.High >> 63, Low: uint64(sum.High >> (by - 64))}
	}
	return IntegerSum{High: sum.High >> by, Low: sum.Low>>by | uint64(sum.High)<<(64-by)}
}

// length128 returns the number of bits of a 128-bit number.
func length128(high, low uint64) int {
	if high != 0 {
		return 64 + bits.Len64(high)
	}
	return bits.Len64(low)
}

// zeros128 returns the number of zero bits at the end of a number that is
// not zero.
func zeros128(high, low uint64) int {
	if low != 0 {
		return bits.TrailingZeros64(low)
	}
	return 64 + bits.TrailingZeros64(high)
}

// FloatSum is an exact sum of float64 values. Every finite float64 is a
// whole number times a power of two, and so is a sum of them, however far
// apart they are. The zero value is an empty sum.
//
// The whole number is always odd, or zero with the exponent zero. It is
// kept in narrow when 127 bits hold it, as they do for values within about
// 20 decimal digits of each other, and in big otherwise. So equal sums are
// equal in memory and in a checkpoint, whatever led to them. It is never
// longer than about 2,200 bits: from 2^-1074 to 2^1024, times the rows.
//
// NaN and the infinities are counted beside the sum, so that they leave it
// again when their rows do.
//
// A copy shares memory with the original, so only one may be added to.
type FloatSum struct {
	narrow  IntegerSum
	big     *big.Int // when not nil, in place of narrow
	exp     int
	special *specialFloats // nil when there are none
}

// specialFloats counts the values of a sum that are not finite.
type specialFloats struct {
	nan, plusInf, minusInf int64
}

// Add adds value weight times. A negative weight takes it out.
func (sum *FloatSum) Add(value float64, weight int64) {
	if math.IsNaN(value) || math.IsInf(value, 0) {
		sum.addSpecial(value, weight)
		return
	}
	if value == 0 || weight == 0 {
		return
	}
	pattern := math.Float64bits(value)
	exp := int(pattern>>52) & 0x7FF
	whole := int64(pattern & (1<<52 - 1))
	if exp == 0 {
		exp = 1 // a subnormal number has no hidden bit
	} else {
		whole |= 1 << 52
	}
	zeros := bits.TrailingZeros64(uint64(whole))
	whole >>= zeros
	if value < 0 {
		whole = -whole
	}
	var part IntegerSum
	part.Add(whole, weight)
	sum.add(part, exp-1075+zeros)
}

func (sum *FloatSum) addSpecial(value float64, weight int64) {
	if sum.special == nil {
		sum.special = &specialFloats{}
	}
	switch {
	case math.IsNaN(value):
		sum.special.nan += weight
	case value > 0:
		sum.special.plusInf += weight
	default:
		sum.special.minusInf += weight
	}
	if *sum.special == (specialFloats{}) {
		sum.special = nil
	}
}

// add adds part * 2^exp.
func (sum *FloatSum) add(part IntegerSum, exp int) {
	if part.isZero() {
		return
	}
	if sum.big == nil {
		if sum.narrow.isZero() {
			sum.exp = exp
		}
		// The two are added in the smaller of their units.
		unit := min(sum.exp, exp)
		total, fits := sum.narrow.shiftLeft(sum.exp - unit)
		other, otherFits := part.shiftLeft(exp - unit)
		if fits && otherFits {
			sum.narrow, sum.exp = total.plus(other), unit
			sum.settle()
			return
		}
	}
	total, other := sum.big, part.wide()
	if total == nil {
		total = sum.narrow.wide()
	}
	if exp > sum.exp {
		other.Lsh(other, uint(exp-sum.exp))
	} else {
		total.Lsh(total, uint(sum.exp-exp))
		sum.exp = exp
	}
	sum.big, sum.narrow = total.Add(total, other), IntegerSum{}
	sum.settle()
}

// settle brings the sum into the one form its value has.
func (sum *FloatSum) settle() {
	if sum.big != nil {
		if sum.big.Sign() != 0 {
			zeros := sum.big.TrailingZeroBits()
			sum.big.Rsh(sum.big, zeros)
			sum.exp += int(zeros)
		}
		if sum.big.BitLen() > 127 {
			return
		}
		high, low, _ := top128(sum.big)
		sum.narrow = IntegerSum{High: int64(high), Low: low}
		if sum.big.Sign() < 0 {
			sum.narrow = sum.narrow.negated()
		}
		sum.big = nil
	}
	if sum.narrow.isZero() {
		sum.exp = 0
		return
	}
	zeros := zeros128(uint64(sum.narrow.High), sum.narrow.Low)
	sum.narrow = sum.narrow.shiftRight(zeros)
	sum.exp += zeros
}

// top128 returns the first 128 bits of the absolute value, and how many bits
// come after them.
func top128(value *big.Int) (high, low uint64, after int) {
	after = max(value.BitLen()-128, 0)
	var top big.Int
	top.Rsh(top.Abs(value), uint(after))
	var digits [16]byte
	top.FillBytes(digits[:])
	return binary.BigEndian.Uint64(digits[:8]), binary.BigEndian.Uint64(digits[8:]), after
}

// Plus returns the sum with whole numbers added to it. It leaves the
// receiver as it is, which may be nil for an empty sum.
func (sum *FloatSum) Plus(integers IntegerSum) FloatSum {
	if sum == nil {
		sum = &FloatSum{}
	}
	total := *sum
	if integers.isZero() {
		return total
	}
	if total.big != nil {
		total.big = new(big.Int).Set(total.big)
	}
	total.add(integers, 0)
	return total
}

// notFinite returns the sum when a value in it is NaN or an infinity.
func (sum *FloatSum) notFinite() (float64, bool) {
	switch special := sum.special; {
	case special == nil:
		return 0, false
	case special.nan > 0, special.plusInf > 0 && special.minusInf > 0:
		return math.NaN(), true
	case special.plusInf > 0:
		return math.Inf(1), true
	case special.minusInf > 0:
		return math.Inf(-1), true
	}
	return 0, false
}

// magnitude returns the first 128 bits of the absolute value in units of
// 2^exp, and whether the bits after them hold anything.
func (sum *FloatSum) magnitude() (negative bool, high, low uint64, exp int, more bool) {
	if sum.big == nil {
		negative, high, low = sum.narrow.magnitude()
		return negative, high, low, sum.exp, false
	}
	high, low, after := top128(sum.big)
	return sum.big.Sign() < 0, high, low, sum.exp + after, after > 0 // the last bit is always set
}

// Float64 returns the float64 nearest to the sum: an infinity only when the
// sum itself is out of range, whatever the totals on the way to it were.
func (sum *FloatSum) Float64() float64 {
	if value, ok := sum.notFinite(); ok {
		return value
	}
	negative, high, low, exp, more := sum.magnitude()
	return nearest(negative, high, low, exp, more)
}

// Mean returns the float64 nearest to the sum divided by count, which must
// be positive. It is rounded once: the mean of values near the largest
// float64 is right even where their sum is out of range.
func (sum *FloatSum) Mean(count int64) float64 {
	if value, ok := sum.notFinite(); ok {
		return value
	}
	negative, high, low, exp, more := sum.magnitude()
	length := length128(high, low)
	if length == 0 {
		return 0
	}
	// With 128 bits above and at most 63 below, the quotient has 65 bits or
	// more, which is enough to round it.
	if up := 128 - length; up >= 64 {
		high, low, exp = low<<(up-64), 0, exp-up
	} else {
		high, low, exp = high<<up|low>>(64-up), low<<up, exp-up
	}
	high, rest := high/uint64(count), high%uint64(count)
	low, rest = bits.Div64(rest, low, uint64(count))
	return nearest(negative, high, low, exp, more || rest != 0)
}

// nearest rounds a 128-bit number times 2^exp to a float64, half to even.
// more says that the number goes on after its last bit, which is only
// allowed when it has 55 bits or more.
func nearest(negative bool, high, low uint64, exp int, more bool) float64 {
	const (
		precision = 53    // bits of a float64
		smallest  = -1074 // exponent of the smallest float64
	)
	length := length128(high, low)
	drop := max(length-precision, smallest-exp)
	kept := low
	switch {
	case length == 0 || drop > length:
		return 0 // less than half of the smallest float64
	case drop > 0:
		// First with one bit too many, which says which half it is.
		if drop <= 64 {
			kept = high<<(64-drop)<<1 | low>>(drop-1)
		} else {
			kept = high >> (drop - 65)
		}
		half := kept&1 == 1
		kept >>= 1
		if half && (more || zeros128(high, low) < drop-1 || kept&1 == 1) {
			kept++
		}
		exp += drop
	}
	value := math.Ldexp(float64(kept), exp) // exact, or out of range
	if negative {
		return -value
	}
	return value
}

// The saved form of a FloatSum: a byte of flags, the exponent, the counts of
// the special values if there are any, and the digits of the whole number.
const (
	sumNegative = 1 << iota
	sumSpecial
)

// GobEncode implements gob.GobEncoder. Equal sums give equal bytes.
func (sum FloatSum) GobEncode() ([]byte, error) {
	whole := sum.big
	if whole == nil {
		whole = sum.narrow.wide()
	}
	var flags byte
	if whole.Sign() < 0 {
		flags |= sumNegative
	}
	if sum.special != nil {
		flags |= sumSpecial
	}
	encoded := binary.AppendVarint([]byte{flags}, int64(sum.exp))
	if sum.special != nil {
		encoded = binary.AppendVarint(encoded, sum.special.nan)
		encoded = binary.AppendVarint(encoded, sum.special.plusInf)
		encoded = binary.AppendVarint(encoded, sum.special.minusInf)
	}
	return append(encoded, whole.Bytes()...), nil
}

// GobDecode implements gob.GobDecoder.
func (sum *FloatSum) GobDecode(encoded []byte) error {
	if len(encoded) == 0 || encoded[0]&^(sumNegative|sumSpecial) != 0 {
		return fmt.Errorf("%w: bad float sum", errState)
	}
	flags, rest := encoded[0], encoded[1:]
	var numbers [4]int64 // the exponent and the three counts
	count := 1
	if flags&sumSpecial != 0 {
		count = len(numbers)
	}
	for index := range numbers[:count] {
		number, size := binary.Varint(rest)
		if size <= 0 {
			return fmt.Errorf("%w: truncated float sum", errState)
		}
		numbers[index], rest = number, rest[size:]
	}
	// Far more than any sum has, and far less than would hurt to shift by.
	// A sum of squares (AddSquare) reaches from 2^-2148 to 2^2048, times
	// the rows: about 4,300 bits.
	const limit = 1 << 13
	if numbers[0] < -limit || numbers[0] > limit || len(rest) > limit/8 {
		return fmt.Errorf("%w: float sum out of range", errState)
	}
	*sum = FloatSum{big: new(big.Int).SetBytes(rest), exp: int(numbers[0])}
	if flags&sumNegative != 0 {
		sum.big.Neg(sum.big)
	}
	if flags&sumSpecial != 0 {
		sum.special = &specialFloats{nan: numbers[1], plusInf: numbers[2], minusInf: numbers[3]}
	}
	sum.settle()
	return nil
}

// DecimalSum is an exact sum of 128-bit integers, the unscaled numbers of
// decimals of one scale. It adds the high 64 bits of each number, and the
// two 32-bit halves of the low 64 bits, each into an IntegerSum of its own.
// Each of those is exact for up to 2^63 rows, so the total is exact however
// large it grows on the way, and taking a number out undoes adding it. Its
// fields are exported only so that encoding/gob can save it.
type DecimalSum struct {
	High, Middle, Low IntegerSum
}

// Add adds the number high × 2^64 + low weight times. A negative weight
// takes it out.
func (sum *DecimalSum) Add(high int64, low uint64, weight int64) {
	sum.High.Add(high, weight)
	sum.Middle.Add(int64(low>>32), weight)
	sum.Low.Add(int64(low&(1<<32-1)), weight)
}

// Big returns the sum as a new big.Int. A nil sum is zero.
func (sum *DecimalSum) Big() *big.Int {
	if sum == nil {
		return new(big.Int)
	}
	total := sum.High.wide()
	total.Lsh(total, 32)
	total.Add(total, sum.Middle.wide())
	total.Lsh(total, 32)
	return total.Add(total, sum.Low.wide())
}

// Big returns the sum as a new big.Int.
func (sum IntegerSum) Big() *big.Int { return sum.wide() }

// AddSquare adds the square of value weight times, exactly. The square of
// NaN is NaN, and that of an infinity is +Inf.
func (sum *FloatSum) AddSquare(value float64, weight int64) {
	switch {
	case math.IsNaN(value):
		sum.addSpecial(value, weight)
		return
	case math.IsInf(value, 0):
		sum.addSpecial(math.Inf(1), weight)
		return
	case value == 0 || weight == 0:
		return
	}
	whole, exp := math.Frexp(math.Abs(value))
	// whole is in [0.5, 1): 53 bits above the point hold it.
	mantissa := uint64(math.Ldexp(whole, 53))
	exp -= 53
	high, low := bits.Mul64(mantissa, mantissa)
	// The square has up to 106 bits. Each half of 53 bits, times a weight
	// of up to 63 bits, fits an IntegerSum.
	const half = 53
	top := high<<(64-half) | low>>half
	bottom := low & (1<<half - 1)
	var part IntegerSum
	part.Add(int64(top), weight)
	sum.add(part, 2*exp+half)
	part = IntegerSum{}
	part.Add(int64(bottom), weight)
	sum.add(part, 2*exp)
}

// Exact returns the sum as an exact fraction, and false when a value in
// it is NaN or an infinity. A nil sum is zero.
func (sum *FloatSum) Exact() (*big.Rat, bool) {
	if sum == nil {
		return new(big.Rat), true
	}
	if sum.special != nil {
		return nil, false
	}
	whole := sum.big
	if whole == nil {
		whole = sum.narrow.wide()
	}
	value := new(big.Rat).SetInt(whole)
	power := new(big.Int).Lsh(big.NewInt(1), uint(max(sum.exp, -sum.exp)))
	if sum.exp >= 0 {
		return value.Mul(value, new(big.Rat).SetInt(power)), true
	}
	return value.Quo(value, new(big.Rat).SetInt(power)), true
}

// SquareSum is an exact sum of the squares of 128-bit integers: of
// integers, or of the unscaled numbers of decimals of one scale. A square
// has up to 254 bits. It is added in eight parts of 32 bits, each into an
// IntegerSum of its own, which is exact for up to 2^63 rows, so taking a
// square out undoes adding it. Its fields are exported only so that
// encoding/gob can save it.
type SquareSum struct {
	Parts [8]IntegerSum
}

// Add adds the square of the number high × 2^64 + low weight times. A
// negative weight takes it out.
func (sum *SquareSum) Add(high int64, low uint64, weight int64) {
	if high < 0 {
		var borrow uint64
		low, borrow = bits.Sub64(0, low, 0)
		high = -high - int64(borrow)
	}
	upper := uint64(high)
	// (upper × 2^64 + low)^2 in four words, the lowest first.
	var words [4]uint64
	var carry uint64
	words[1], words[0] = bits.Mul64(low, low)
	crossHigh, crossLow := bits.Mul64(upper, low)
	// Twice the cross product, at 2^64.
	crossTop := crossHigh >> 63
	crossHigh, crossLow = crossHigh<<1|crossLow>>63, crossLow<<1
	words[1], carry = bits.Add64(words[1], crossLow, 0)
	words[2], carry = bits.Add64(crossHigh, 0, carry)
	words[3] = crossTop + carry
	squareHigh, squareLow := bits.Mul64(upper, upper)
	words[2], carry = bits.Add64(words[2], squareLow, 0)
	words[3] += squareHigh + carry
	for index := range sum.Parts {
		if part := words[index/2] >> (32 * (index % 2)) & (1<<32 - 1); part != 0 {
			sum.Parts[index].Add(int64(part), weight)
		}
	}
}

// Big returns the sum as a new big.Int. A nil sum is zero.
func (sum *SquareSum) Big() *big.Int {
	total := new(big.Int)
	if sum == nil {
		return total
	}
	for index := len(sum.Parts) - 1; index >= 0; index-- {
		total.Lsh(total, 32)
		total.Add(total, sum.Parts[index].wide())
	}
	return total
}
