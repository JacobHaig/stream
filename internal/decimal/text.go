package decimal

import (
	"errors"
	"math/big"
	"strconv"
	"strings"
)

// ErrSyntax is returned by Parse for text that is not a number.
var ErrSyntax = errors.New("not a decimal number")

// Parse reads a decimal number: an optional sign, digits with an optional
// point, and an optional exponent, such as "12.50", "-.5", "1e3" or
// "2.5E-2". It returns the number exactly, as a whole number of any size
// and a scale, which may be negative for an exponent: "1e3" is 1 at scale
// -3. Use Round to bring it to a type.
func Parse(text string) (whole *big.Int, scale int, err error) {
	mantissa, exponent := text, 0
	if cut := strings.IndexAny(text, "eE"); cut >= 0 {
		mantissa = text[:cut]
		power, err := strconv.Atoi(text[cut+1:])
		if err != nil || power > 1<<20 || power < -(1<<20) {
			return nil, 0, ErrSyntax
		}
		exponent = power
	}
	sign := ""
	if mantissa != "" && (mantissa[0] == '+' || mantissa[0] == '-') {
		sign, mantissa = mantissa[:1], mantissa[1:]
	}
	integer, fraction, _ := strings.Cut(mantissa, ".")
	if integer == "" && fraction == "" || !allDigits(integer) || !allDigits(fraction) {
		return nil, 0, ErrSyntax
	}
	whole, valid := new(big.Int).SetString(sign+integer+fraction, 10)
	if !valid {
		return nil, 0, ErrSyntax
	}
	return whole, len(fraction) - exponent, nil
}

func allDigits(text string) bool {
	for index := range len(text) {
		if text[index] < '0' || text[index] > '9' {
			return false
		}
	}
	return true
}

// Round brings a whole number at a scale to the given scale, rounding half
// away from zero, and reports false when the result has more than precision
// digits.
func Round(whole *big.Int, from, scale, precision int) (Int128, bool) {
	rescaled := RescaleBig(whole, from, scale)
	number, fits := FromBig(rescaled)
	return number, fits && number.Fits(precision)
}

// Append appends number × 10^-scale as text to dst: every digit of the
// scale is shown, with a zero before the point, as in "12.50", "-0.05" or
// "7".
func Append(dst []byte, number Int128, scale int) []byte {
	if number.Sign() < 0 {
		dst = append(dst, '-')
		number = number.Neg()
	}
	var digits []byte
	if value, small := number.Int64(); small {
		digits = strconv.AppendUint(make([]byte, 0, 20), uint64(value), 10)
	} else {
		digits = number.Big().Append(make([]byte, 0, 40), 10)
	}
	if scale <= 0 {
		return append(dst, digits...)
	}
	if len(digits) <= scale {
		dst = append(dst, '0', '.')
		for range scale - len(digits) {
			dst = append(dst, '0')
		}
		return append(dst, digits...)
	}
	point := len(digits) - scale
	dst = append(dst, digits[:point]...)
	dst = append(dst, '.')
	return append(dst, digits[point:]...)
}

// String returns number × 10^-scale as text (see Append).
func String(number Int128, scale int) string { return string(Append(nil, number, scale)) }
