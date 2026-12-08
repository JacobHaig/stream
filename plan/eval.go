package plan

import (
	"math"
	"strconv"
	"strings"

	"github.com/uhstray-io/stream/row"
)

// Evaluation follows SQL three-valued logic. Errors that SQL would raise at
// run time in ANSI mode (a failed cast, a division by zero) give NULL, as in
// Spark's default mode, so that one bad row cannot stop a pipeline; use an
// expectation to catch such rows.

var (
	vTrue  = row.Bool(true)
	vFalse = row.Bool(false)
	vNull  = row.Null()
)

func boolValue(b bool) row.Value {
	if b {
		return vTrue
	}
	return vFalse
}

// isTrue reports whether v is the boolean TRUE.
func isTrue(v row.Value) bool { return v.Kind() == row.KindBool && v.Bool() }

func isNumeric(k row.Kind) bool { return k == row.KindInt || k == row.KindFloat }

func isTemporal(k row.Kind) bool { return k == row.KindDate || k == row.KindTimestamp }

// toFloat returns v as a float64 when v is a number.
func toFloat(v row.Value) (float64, bool) {
	switch v.Kind() {
	case row.KindInt, row.KindFloat:
		return v.Float(), true
	}
	return 0, false
}

// toText returns the text of v: the string itself, or the display form of
// other kinds. NULL has no text.
func toText(v row.Value) (string, bool) {
	switch v.Kind() {
	case row.KindNull:
		return "", false
	case row.KindString, row.KindBytes:
		return v.Str(), true
	}
	return v.String(), true
}

// castValue converts v to kind k, or returns NULL when it cannot.
func castValue(v row.Value, k row.Kind) row.Value {
	if v.Kind() == k || v.IsNull() {
		return v
	}
	switch k {
	case row.KindNull:
		return vNull
	case row.KindBool:
		switch v.Kind() {
		case row.KindInt:
			return boolValue(v.Int() != 0)
		case row.KindFloat:
			return boolValue(v.Float() != 0)
		case row.KindString:
			switch strings.ToLower(strings.TrimSpace(v.Str())) {
			case "true", "t", "yes", "y", "1":
				return vTrue
			case "false", "f", "no", "n", "0":
				return vFalse
			}
		}
	case row.KindInt:
		switch v.Kind() {
		case row.KindBool:
			if v.Bool() {
				return row.Int(1)
			}
			return row.Int(0)
		case row.KindFloat:
			f := v.Float()
			if math.IsNaN(f) || f >= 0x1p63 || f < -0x1p63 {
				return vNull
			}
			return row.Int(int64(f))
		case row.KindString:
			s := strings.TrimSpace(v.Str())
			if i, err := strconv.ParseInt(s, 10, 64); err == nil {
				return row.Int(i)
			}
			if f, err := strconv.ParseFloat(s, 64); err == nil {
				return castValue(row.Float(f), row.KindInt)
			}
		case row.KindTimestamp:
			return row.Int(floorDiv(v.Micros(), 1_000_000))
		}
	case row.KindFloat:
		switch v.Kind() {
		case row.KindBool:
			if v.Bool() {
				return row.Float(1)
			}
			return row.Float(0)
		case row.KindInt:
			return row.Float(float64(v.Int()))
		case row.KindString:
			if f, err := strconv.ParseFloat(strings.TrimSpace(v.Str()), 64); err == nil {
				return row.Float(f)
			}
		case row.KindTimestamp:
			return row.Float(float64(v.Micros()) / 1e6)
		}
	case row.KindString:
		if v.Kind() == row.KindBytes {
			return row.String(v.Str())
		}
		return row.String(v.String())
	case row.KindBytes:
		if v.Kind() == row.KindString {
			return row.BytesString(v.Str())
		}
	case row.KindTimestamp:
		switch v.Kind() {
		case row.KindDate:
			return row.TimestampMicros(v.Days() * microsPerDay)
		case row.KindString:
			if t, err := row.ParseTimestamp(strings.TrimSpace(v.Str())); err == nil {
				return t
			}
		case row.KindInt:
			return row.TimestampMicros(v.Int() * 1_000_000)
		}
	case row.KindDate:
		switch v.Kind() {
		case row.KindTimestamp:
			return row.Date(floorDiv(v.Micros(), microsPerDay))
		case row.KindString:
			s := strings.TrimSpace(v.Str())
			if d, err := row.ParseDate(s); err == nil {
				return d
			}
			if t, err := row.ParseTimestamp(s); err == nil {
				return castValue(t, row.KindDate)
			}
		}
	}
	return vNull
}

const microsPerDay = 86400 * 1_000_000

func floorDiv(a, b int64) int64 {
	q := a / b
	if (a%b != 0) && ((a < 0) != (b < 0)) {
		q--
	}
	return q
}

// arith applies an arithmetic operator to two non-null values.
func arith(op Op, a, b row.Value) row.Value {
	if a.Kind() == row.KindInt && b.Kind() == row.KindInt {
		x, y := a.Int(), b.Int()
		switch op {
		case OpAdd:
			return row.Int(x + y)
		case OpSub:
			return row.Int(x - y)
		case OpMul:
			return row.Int(x * y)
		case OpDiv:
			if y == 0 {
				return vNull
			}
			return row.Float(float64(x) / float64(y))
		case OpMod:
			if y == 0 {
				return vNull
			}
			return row.Int(x % y)
		}
		return vNull
	}
	x, ok1 := toFloat(a)
	y, ok2 := toFloat(b)
	if !ok1 || !ok2 {
		return vNull
	}
	switch op {
	case OpAdd:
		return row.Float(x + y)
	case OpSub:
		return row.Float(x - y)
	case OpMul:
		return row.Float(x * y)
	case OpDiv:
		if y == 0 {
			return vNull
		}
		return row.Float(x / y)
	case OpMod:
		if y == 0 {
			return vNull
		}
		return row.Float(math.Mod(x, y))
	}
	return vNull
}

// compareOp applies a comparison operator to the result of row.Compare.
func compareOp(op Op, c int) bool {
	switch op {
	case OpEq:
		return c == 0
	case OpNe:
		return c != 0
	case OpLt:
		return c < 0
	case OpLe:
		return c <= 0
	case OpGt:
		return c > 0
	case OpGe:
		return c >= 0
	}
	return false
}
