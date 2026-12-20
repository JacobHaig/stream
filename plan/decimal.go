package plan

import (
	"fmt"
	"math"
	"math/big"
	"strings"

	"github.com/uhstray-io/stream/internal/decimal"
	"github.com/uhstray-io/stream/row"
)

// DECIMAL(p, s) in the planner. A decimal expression has a type, its
// precision and scale, beside its kind; every value it gives has that
// scale and at most that many digits. The result types follow Spark, so a
// ported pipeline gets the same types (see
// plans/development/2026-12-19-exact-numbers.md). A result that does not
// fit its type stops the run, like a BIGINT overflow (see outOfRange).

// decimalType is the precision and scale of a decimal expression. It is the
// zero value for the other kinds.
type decimalType struct {
	precision, scale int
}

// MaxDecimalPrecision is the most digits a DECIMAL holds.
const MaxDecimalPrecision = decimal.MaxPrecision

// minimumAdjustedScale is the least scale a result keeps when its precision
// is cut to 38 (Spark's MINIMUM_ADJUSTED_SCALE).
const minimumAdjustedScale = 6

// String returns the type as SQL, such as DECIMAL(10,2).
func (typ decimalType) String() string {
	return fmt.Sprintf("DECIMAL(%d,%d)", typ.precision, typ.scale)
}

// valid reports whether the type is one a column can have.
func (typ decimalType) valid() bool {
	return typ.precision >= 1 && typ.precision <= MaxDecimalPrecision &&
		typ.scale >= 0 && typ.scale <= typ.precision
}

// bigintDecimal is the decimal type that holds every BIGINT.
var bigintDecimal = decimalType{precision: 19, scale: 0}

// adjusted cuts a result type whose precision passes 38 to 38 digits, and
// takes the digits from the scale, but leaves at least min(scale, 6) of it
// (Spark's adjustPrecisionScale with precision loss allowed).
func adjusted(precision, scale int) decimalType {
	if precision <= MaxDecimalPrecision {
		return decimalType{precision: max(precision, 1), scale: scale}
	}
	integer := precision - scale
	kept := max(MaxDecimalPrecision-integer, min(scale, minimumAdjustedScale))
	return decimalType{precision: MaxDecimalPrecision, scale: kept}
}

// bounded caps a type at 38 digits of precision and of scale, without
// moving digits between them (Spark's DecimalType.bounded).
func bounded(precision, scale int) decimalType {
	return decimalType{precision: min(precision, MaxDecimalPrecision), scale: min(scale, MaxDecimalPrecision)}
}

// operandType returns the decimal type an operand of kind kind takes in
// decimal arithmetic: its own, or DECIMAL(19, 0) for a BIGINT.
func operandType(kind row.Kind, own decimalType) decimalType {
	if kind == row.KindDecimal {
		return own
	}
	return bigintDecimal
}

// arithDecimalType returns the type of left op right, where both are
// decimals or BIGINTs and one is a decimal.
func arithDecimalType(op Op, left, right decimalType) decimalType {
	p1, s1, p2, s2 := left.precision, left.scale, right.precision, right.scale
	switch op {
	case OpAdd, OpSub:
		scale := max(s1, s2)
		return adjusted(max(p1-s1, p2-s2)+scale+1, scale)
	case OpMul:
		return adjusted(p1+p2+1, s1+s2)
	case OpDiv:
		scale := max(minimumAdjustedScale, s1+p2+1)
		return adjusted(p1-s1+s2+scale, scale)
	default: // OpMod
		scale := max(s1, s2)
		return adjusted(min(p1-s1, p2-s2)+scale, scale)
	}
}

// widerDecimal returns the smallest type that holds the values of both
// (Spark's widerDecimalType).
func widerDecimal(left, right decimalType) decimalType {
	scale := max(left.scale, right.scale)
	return bounded(max(left.precision-left.scale, right.precision-right.scale)+scale, scale)
}

// sumType is the type of SUM over a decimal: ten more digits.
func sumType(argument decimalType) decimalType {
	return bounded(argument.precision+10, argument.scale)
}

// avgType is the type of AVG over a decimal: four more digits, all after
// the point.
func avgType(argument decimalType) decimalType {
	return bounded(argument.precision+4, argument.scale+4)
}

// literalType is the type of a decimal value written as a constant: as many
// digits as it has.
func literalType(value row.Value) decimalType {
	high, low, scale := value.Decimal()
	number := decimal.Int128{High: high, Low: low}
	digits := 1
	for digits < MaxDecimalPrecision && !number.Fits(digits) {
		digits++
	}
	return decimalType{precision: max(digits, scale, 1), scale: scale}
}

// unscaledOf returns a number as an unscaled decimal and its scale: a
// Decimal as it is and an Int at scale 0. It reports false for the other
// kinds.
func unscaledOf(value row.Value) (decimal.Int128, int, bool) {
	switch value.Kind() {
	case row.KindDecimal:
		high, low, scale := value.Decimal()
		return decimal.Int128{High: high, Low: low}, scale, true
	case row.KindInt:
		return decimal.FromInt64(value.Int()), 0, true
	}
	return decimal.Int128{}, 0, false
}

// decimalValue returns the Decimal value of an unscaled number.
func decimalValue(number decimal.Int128, scale int) row.Value {
	return row.Decimal(number.High, number.Low, scale)
}

// fitted brings an exact number at scale from to the type, rounding half
// away from zero, and reports false when it has too many digits.
func fitted(number decimal.Int128, from int, target decimalType) (row.Value, bool) {
	rounded, fits := decimal.Rescale(number, from, target.scale)
	if !fits || !rounded.Fits(target.precision) {
		return vNull, false
	}
	return decimalValue(rounded, target.scale), true
}

// fittedBig is fitted for a number of any size.
func fittedBig(number *big.Int, from int, target decimalType) (row.Value, bool) {
	rounded, fits := decimal.FromBig(decimal.RescaleBig(number, from, target.scale))
	if !fits || !rounded.Fits(target.precision) {
		return vNull, false
	}
	return decimalValue(rounded, target.scale), true
}

// arithDecimal applies an arithmetic operator to two numbers that are
// decimals or BIGINTs, and gives a value of the type target. It reports
// false when the result does not fit. Division and remainder by zero give
// NULL.
func arithDecimal(op Op, left, right row.Value, target decimalType) (row.Value, bool) {
	leftNumber, leftScale, _ := unscaledOf(left)
	rightNumber, rightScale, _ := unscaledOf(right)
	switch op {
	case OpAdd, OpSub:
		scale := max(leftScale, rightScale)
		leftAligned, leftFits := decimal.Rescale(leftNumber, leftScale, scale)
		rightAligned, rightFits := decimal.Rescale(rightNumber, rightScale, scale)
		if leftFits && rightFits {
			var result decimal.Int128
			var fits bool
			if op == OpAdd {
				result, fits = leftAligned.Add(rightAligned)
			} else {
				result, fits = leftAligned.Sub(rightAligned)
			}
			if fits {
				return fitted(result, scale, target)
			}
		}
		leftBig := decimal.RescaleBig(leftNumber.Big(), leftScale, scale)
		rightBig := decimal.RescaleBig(rightNumber.Big(), rightScale, scale)
		if op == OpAdd {
			return fittedBig(leftBig.Add(leftBig, rightBig), scale, target)
		}
		return fittedBig(leftBig.Sub(leftBig, rightBig), scale, target)
	case OpMul:
		if product, fits := leftNumber.Mul(rightNumber); fits {
			return fitted(product, leftScale+rightScale, target)
		}
		product := new(big.Int).Mul(leftNumber.Big(), rightNumber.Big())
		return fittedBig(product, leftScale+rightScale, target)
	case OpDiv:
		if rightNumber.Sign() == 0 {
			return vNull, true
		}
		// left / right at the target scale is
		// left × 10^(target - leftScale + rightScale) / right, rounded once.
		exponent := target.scale - leftScale + rightScale
		dividend, divisor := leftNumber.Big(), rightNumber.Big()
		if exponent >= 0 {
			dividend = decimal.RescaleBig(dividend, 0, exponent)
		} else {
			divisor = decimal.RescaleBig(divisor, 0, -exponent)
		}
		quotient, fits := decimal.FromBig(decimal.RoundQuotient(dividend, divisor))
		if !fits || !quotient.Fits(target.precision) {
			return vNull, false
		}
		return decimalValue(quotient, target.scale), true
	default: // OpMod
		if rightNumber.Sign() == 0 {
			return vNull, true
		}
		scale := max(leftScale, rightScale)
		leftBig := decimal.RescaleBig(leftNumber.Big(), leftScale, scale)
		rightBig := decimal.RescaleBig(rightNumber.Big(), rightScale, scale)
		return fittedBig(leftBig.Rem(leftBig, rightBig), scale, target) // the sign of the dividend
	}
}

// castToDecimal converts a value to the type target. It reports false when
// the number does not fit the type; a value that is not a number, such as
// text that does not read as one, gives NULL.
func castToDecimal(value row.Value, target decimalType) (row.Value, bool) {
	switch value.Kind() {
	case row.KindNull:
		return vNull, true
	case row.KindDecimal, row.KindInt:
		number, scale, _ := unscaledOf(value)
		return fitted(number, scale, target)
	case row.KindBool:
		if value.Bool() {
			return fitted(decimal.FromInt64(1), 0, target)
		}
		return fitted(decimal.FromInt64(0), 0, target)
	case row.KindFloat:
		if float := value.Float(); math.IsNaN(float) || math.IsInf(float, 0) {
			return vNull, true // not a number: a failed cast
		}
		number, fits := decimal.FromFloat64(value.Float(), target.scale, target.precision)
		if !fits {
			return vNull, false
		}
		return decimalValue(number, target.scale), true
	case row.KindString:
		whole, scale, err := decimal.Parse(strings.TrimSpace(value.Str()))
		if err != nil {
			return vNull, true
		}
		number, fits := decimal.Round(whole, scale, target.scale, target.precision)
		if !fits {
			return vNull, false
		}
		return decimalValue(number, target.scale), true
	}
	return vNull, true
}

// decimalToInt converts a decimal to a BIGINT, dropping the fraction as
// Spark does, and reports false when BIGINT cannot hold it.
func decimalToInt(value row.Value) (row.Value, bool) {
	high, low, scale := value.Decimal()
	number := decimal.Int128{High: high, Low: low}
	whole := new(big.Int).Quo(number.Big(), new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(scale)), nil))
	if !whole.IsInt64() {
		return vNull, false
	}
	return row.Int(whole.Int64()), true
}

// decimalFloat returns a decimal as the nearest float64.
func decimalFloat(value row.Value) float64 {
	high, low, scale := value.Decimal()
	return decimal.Float64(decimal.Int128{High: high, Low: low}, scale)
}

// castValueTo converts v to the kind, and for a decimal to the type, of an
// expression. text names the expression for an overflow.
func castValueTo(value row.Value, kind row.Kind, target decimalType, text string) row.Value {
	if kind == row.KindDecimal {
		result, fits := castToDecimal(value, target)
		if !fits {
			outOfRange(text, fmt.Sprintf("%s does not fit %s", value, target))
		}
		return result
	}
	if value.Kind() == row.KindDecimal && kind == row.KindInt {
		result, fits := decimalToInt(value)
		if !fits {
			outOfRange(text, fmt.Sprintf("BIGINT cannot hold %s", value))
		}
		return result
	}
	return castValue(value, kind)
}

// exprType is the type of an expression: its kind, and for a decimal its
// precision and scale.
type exprType struct {
	kind    row.Kind
	decimal decimalType
	nested  string // the type of an array, struct or map (row.Type.String)
}

// typ returns the type of a bound expression.
func (b bexpr) typ() exprType { return exprType{kind: b.kind, decimal: b.decimal, nested: b.nested} }

// typ returns the type of a column of a relation.
func (column relCol) typ() exprType {
	return exprType{kind: column.kind, decimal: column.decimal, nested: column.nested}
}

// String returns the type as SQL.
func (typ exprType) String() string {
	if typ.kind == row.KindDecimal {
		return typ.decimal.String()
	}
	if typ.kind.Nested() {
		return typ.rowType().SQL()
	}
	return sqlType(typ.kind)
}

// commonType returns the type that values of both types convert to without
// loss of meaning: the wider decimal for two decimals, or a decimal and a
// BIGINT, and DOUBLE for a decimal and a DOUBLE.
func commonType(left, right exprType) (exprType, bool) {
	if left.kind.Nested() || right.kind.Nested() {
		switch {
		case left == right, right.kind == row.KindNull:
			return left, true
		case left.kind == row.KindNull:
			return right, true
		}
		return exprType{}, false
	}
	kind, ok := commonKind(left.kind, right.kind)
	if !ok || kind != row.KindDecimal {
		return exprType{kind: kind}, ok
	}
	switch {
	case left.kind == row.KindNull:
		return right, true
	case right.kind == row.KindNull:
		return left, true
	}
	return exprType{kind: kind, decimal: widerDecimal(operandType(left.kind, left.decimal), operandType(right.kind, right.decimal))}, true
}

// widenTo returns the values of an expression converted to the type
// target, when that is a widening: int to float or decimal, a decimal to a
// wider decimal or a float, date to timestamp.
func widenTo(from bexpr, target exprType) func(row.Row) row.Value {
	evaluate := from.eval
	if from.typ() == target || from.kind == row.KindNull {
		return evaluate
	}
	text := from.text
	return func(r row.Row) row.Value {
		value := evaluate(r)
		if value.IsNull() {
			return value
		}
		return castValueTo(value, target.kind, target.decimal, text)
	}
}

// negated returns -value for a decimal, which always fits its type.
func negated(value row.Value) row.Value {
	number, scale, _ := unscaledOf(value)
	return decimalValue(number.Neg(), scale)
}

// canonicalDecimal returns the one value that stands for a decimal's number
// in an IN list: the equal BIGINT when it is whole, else the equal float64
// when there is one, else the decimal with no zeros at the end.
func canonicalDecimal(value row.Value) row.Value {
	number, scale, _ := unscaledOf(value)
	for scale > 0 {
		shorter, fits := decimal.Rescale(number, scale, scale-1)
		if back, _ := decimal.Rescale(shorter, scale-1, scale); !fits || back != number {
			break
		}
		number, scale = shorter, scale-1
	}
	if whole, small := number.Int64(); small && scale == 0 {
		return row.Int(whole)
	}
	if float := decimal.Float64(number, scale); decimal.CompareFloat(number, scale, float) == 0 {
		return row.Float(float)
	}
	return decimalValue(number, scale)
}

// roundDecimal binds round(x, digits) for a decimal x: half away from zero
// to digits places after the point, or to a multiple of 10^-digits. Its type
// keeps the digits before the point, one more for a carry, and at most the
// scale x has (Spark's rule).
func roundDecimal(evaluate func(row.Row) row.Value, argument decimalType, digits int64, text string) bexpr {
	scale := int(min(max(digits, 0), int64(argument.scale)))
	target := bounded(argument.precision-argument.scale+scale+1, scale)
	places := int(max(min(digits, int64(argument.scale)), -2*MaxDecimalPrecision))
	return bexpr{kind: row.KindDecimal, decimal: target, eval: func(r row.Row) row.Value {
		value := evaluate(r)
		if value.IsNull() {
			return value
		}
		number, from, _ := unscaledOf(value)
		rounded := decimal.RescaleBig(number.Big(), from, places)
		result, fits := fittedBig(rounded, places, target)
		if !fits {
			outOfRange(text, fmt.Sprintf("%s rounded to %d digits does not fit %s", value, digits, target))
		}
		return result
	}}
}
