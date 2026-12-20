package plan

import (
	"fmt"
	"math"
	"math/big"

	"github.com/uhstray-io/stream/internal/dataflow"
	"github.com/uhstray-io/stream/internal/decimal"
	"github.com/uhstray-io/stream/row"
)

// aggSpec is one compiled aggregate.
type aggSpec struct {
	fn       AggFunc
	args     []func(row.Row) row.Value
	distinct bool
	kind     row.Kind    // result kind
	decimal  decimalType // result type of a decimal
	nested   string      // result type of an array, struct or map
	argument exprType    // type of the (first) argument
	text     string      // the call as written, for an error
}

// aggAcc is the accumulator of one group: one slot per aggregate. Its
// fields are exported for encoding/gob.
type aggAcc struct {
	Slots []aggSlot
}

// aggSlot holds the state of one aggregate of one group.
type aggSlot struct {
	N        int64                // rows counted (count), or non-null values (sum, avg)
	Integers dataflow.IntegerSum  // exact sum of the Int values
	Floats   *dataflow.FloatSum   // exact sum of the Float values; nil before the first
	NF       int64                // number of Float values in the sum
	Decimals *dataflow.DecimalSum // exact sum of the unscaled Decimal values; nil before the first
	// The exact sums of the squares, for a variance: of the Int values and
	// the unscaled Decimal values in Squares, of the Float values in
	// FloatSquares. Each is nil before the first.
	Squares      *dataflow.SquareSum
	FloatSquares *dataflow.FloatSum
	Vals         []row.Value // sorted distinct values (min, max, DISTINCT)
	Cnts         []int64     // weight of each value in Vals
}

// addVal changes the weight of v by w in the sorted multiset.
func (s *aggSlot) addVal(v row.Value, w int64) {
	lo, hi := 0, len(s.Vals)
	for lo < hi {
		m := (lo + hi) / 2
		if row.Compare(s.Vals[m], v) < 0 {
			lo = m + 1
		} else {
			hi = m
		}
	}
	if lo < len(s.Vals) && row.Compare(s.Vals[lo], v) == 0 {
		s.Cnts[lo] += w
		if s.Cnts[lo] == 0 {
			s.Vals = append(s.Vals[:lo], s.Vals[lo+1:]...)
			s.Cnts = append(s.Cnts[:lo], s.Cnts[lo+1:]...)
		}
		return
	}
	if w == 0 {
		return
	}
	s.Vals = append(s.Vals, row.Value{})
	s.Cnts = append(s.Cnts, 0)
	copy(s.Vals[lo+1:], s.Vals[lo:])
	copy(s.Cnts[lo+1:], s.Cnts[lo:])
	s.Vals[lo], s.Cnts[lo] = v, w
}

// distinctValue returns the value counted by count(DISTINCT args...), or
// false when an argument is NULL.
func distinctValue(args []func(row.Row) row.Value, r row.Row) (row.Value, bool) {
	if len(args) == 1 {
		v := args[0](r)
		return v, !v.IsNull()
	}
	var b row.Builder
	for i, f := range args {
		v := f(r)
		if v.IsNull() {
			return row.Value{}, false
		}
		b.Set(i, v)
	}
	return row.BytesString(b.Row().Encoding()), true
}

// add folds one change (row r with weight w) into acc.
func addToAcc(specs []aggSpec, acc *aggAcc, r row.Row, w int64) *aggAcc {
	if acc == nil {
		acc = &aggAcc{Slots: make([]aggSlot, len(specs))}
	}
	for i := range specs {
		sp, s := &specs[i], &acc.Slots[i]
		switch sp.fn {
		case AggCount:
			if len(sp.args) == 0 {
				s.N += w
				continue
			}
			v, ok := distinctValue(sp.args, r)
			if !ok {
				continue
			}
			if sp.distinct {
				s.addVal(v, w)
			} else {
				s.N += w
			}
		case AggCountIf:
			if isTrue(sp.args[0](r)) {
				s.N += w
			}
		case AggSum, AggAvg:
			v := sp.args[0](r)
			if v.IsNull() {
				continue
			}
			if sp.distinct {
				s.addVal(v, w)
				continue
			}
			s.addNumber(v, w, sp.argument.decimal.scale)
		case AggMin, AggMax:
			if v := sp.args[0](r); !v.IsNull() {
				s.addVal(v, w)
			}
		case AggVarPop, AggVarSamp, AggStddevPop, AggStddevSamp:
			value := sp.args[0](r)
			if value.IsNull() {
				continue
			}
			if sp.distinct {
				s.addVal(value, w)
				continue
			}
			s.addMoments(value, w, sp.argument)
		}
	}
	return acc
}

// addMoments adds value to the count, the sum and the sum of squares,
// weight times, for a variance. A decimal argument is added as its
// unscaled number at the scale of the argument's type.
func (slot *aggSlot) addMoments(value row.Value, weight int64, argument exprType) {
	if argument.kind == row.KindDecimal {
		number, from, isNumber := unscaledOf(value)
		if !isNumber {
			return
		}
		if from != argument.decimal.scale {
			number, _ = decimal.Rescale(number, from, argument.decimal.scale)
		}
		slot.N += weight
		if slot.Decimals == nil {
			slot.Decimals, slot.Squares = &dataflow.DecimalSum{}, &dataflow.SquareSum{}
		}
		slot.Decimals.Add(number.High, number.Low, weight)
		slot.Squares.Add(number.High, number.Low, weight)
		return
	}
	switch value.Kind() {
	case row.KindInt:
		slot.N += weight
		if slot.Squares == nil {
			slot.Squares = &dataflow.SquareSum{}
		}
		slot.Integers.Add(value.Int(), weight)
		slot.Squares.Add(value.Int()>>63, uint64(value.Int()), weight)
	case row.KindFloat:
		slot.N += weight
		if slot.Floats == nil {
			slot.Floats, slot.FloatSquares = &dataflow.FloatSum{}, &dataflow.FloatSum{}
		}
		slot.Floats.Add(value.Float(), weight)
		slot.FloatSquares.AddSquare(value.Float(), weight)
	}
}

// spreadValue returns a variance or a standard deviation of a group, as a
// DOUBLE. It is worked out exactly from the count, the sum and the sum of
// squares, and rounded once: n × Σx² − (Σx)² is never below zero, and
// does not lose the digits that a running mean would. A sample needs two
// values; with fewer it is NULL, as in Spark.
func spreadValue(spec *aggSpec, slot *aggSlot) row.Value {
	if spec.distinct {
		var once aggSlot
		for place, value := range slot.Vals {
			if slot.Cnts[place] > 0 {
				once.addMoments(value, 1, spec.argument)
			}
		}
		slot = &once
	}
	sample := spec.fn == AggVarSamp || spec.fn == AggStddevSamp
	if slot.N <= 0 || sample && slot.N < 2 {
		return vNull
	}
	var values, squares *big.Rat
	if spec.argument.kind == row.KindDecimal {
		scale := spec.argument.decimal.scale
		values = new(big.Rat).SetFrac(slot.Decimals.Big(), decimalPower(scale))
		squares = new(big.Rat).SetFrac(slot.Squares.Big(), decimalPower(2*scale))
	} else {
		var finite, squaresFinite bool
		values, finite = slot.Floats.Exact()
		squares, squaresFinite = slot.FloatSquares.Exact()
		if !finite || !squaresFinite {
			return row.Float(math.NaN()) // as Spark gives for an infinity
		}
		values.Add(values, new(big.Rat).SetInt(slot.Integers.Big()))
		squares.Add(squares, new(big.Rat).SetInt(slot.Squares.Big()))
	}
	count := new(big.Rat).SetInt64(slot.N)
	// (n × Σx² − (Σx)²) / (n × n) or / (n × (n − 1)).
	spread := new(big.Rat).Mul(count, squares)
	spread.Sub(spread, new(big.Rat).Mul(values, values))
	divisor := new(big.Rat).Mul(count, count)
	if sample {
		divisor.Mul(count, new(big.Rat).SetInt64(slot.N-1))
	}
	spread.Quo(spread, divisor)
	if spec.fn == AggVarPop || spec.fn == AggVarSamp {
		variance, _ := spread.Float64()
		return row.Float(variance)
	}
	// The square root to 256 bits, then rounded to 53: it is wrong in the
	// last place only if those 256 bits lie within 2^-200 of a midpoint.
	root := new(big.Float).SetPrec(256).SetRat(spread)
	deviation, _ := root.Sqrt(root).Float64()
	return row.Float(deviation)
}

// decimalPower returns 10^exponent as a new big.Int.
func decimalPower(exponent int) *big.Int {
	return new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(exponent)), nil)
}

// addNumber adds v to the sum w times. A decimal is added at scale, the
// scale of the argument's type.
func (s *aggSlot) addNumber(v row.Value, w int64, scale int) {
	s.N += w
	switch v.Kind() {
	case row.KindDecimal:
		if s.Decimals == nil {
			s.Decimals = &dataflow.DecimalSum{}
		}
		number, from, _ := unscaledOf(v)
		if from != scale {
			number, _ = decimal.Rescale(number, from, scale) // a wider scale always fits 128 bits at 38 digits
		}
		s.Decimals.Add(number.High, number.Low, w)
	case row.KindInt:
		s.Integers.Add(v.Int(), w)
	case row.KindFloat:
		if s.Floats == nil {
			s.Floats = &dataflow.FloatSum{}
		}
		s.Floats.Add(v.Float(), w)
		s.NF += w
	}
}

// slotValue returns the value one aggregate of one group has reached. It
// fails for a sum of integers that an Int cannot hold.
func slotValue(sp *aggSpec, s *aggSlot) (row.Value, error) {
	switch sp.fn {
	case AggCount:
		if sp.distinct {
			return row.Int(int64(positive(s))), nil
		}
		return row.Int(s.N), nil
	case AggCountIf:
		return row.Int(s.N), nil
	case AggMin:
		for j := range s.Vals {
			if s.Cnts[j] > 0 {
				return s.Vals[j], nil
			}
		}
		return vNull, nil
	case AggMax:
		for j := len(s.Vals) - 1; j >= 0; j-- {
			if s.Cnts[j] > 0 {
				return s.Vals[j], nil
			}
		}
		return vNull, nil
	case AggVarPop, AggVarSamp, AggStddevPop, AggStddevSamp:
		return spreadValue(sp, s), nil
	}
	// sum and avg
	if sp.distinct {
		var once aggSlot
		for place, value := range s.Vals {
			if s.Cnts[place] > 0 {
				once.addNumber(value, 1, sp.argument.decimal.scale)
			}
		}
		s = &once
	}
	if s.N <= 0 {
		return vNull, nil
	}
	if sp.kind == row.KindDecimal {
		return decimalResult(sp, s)
	}
	if sp.fn == AggSum && s.NF == 0 && sp.kind == row.KindInt {
		total, fits := s.Integers.Int64()
		if !fits {
			return vNull, fmt.Errorf("%s: %w: it is %s, which BIGINT cannot hold; CAST the argument to DOUBLE for a rounded sum",
				sp.text, dataflow.ErrOverflow, s.Integers)
		}
		return row.Int(total), nil
	}
	total := s.Floats.Plus(s.Integers)
	if sp.fn == AggAvg {
		return row.Float(total.Mean(s.N)), nil
	}
	return row.Float(total.Float64()), nil
}

// sumsFormat is the version of the saved groups (dataflow.Agg.Format): none
// for aggregates without a sum or a mean, whose state never changed. A
// DISTINCT sum keeps the values it always kept, but the result saved beside
// them was rounded another way, so its older state is refused as well.
func sumsFormat(specs []aggSpec) byte {
	format := byte(0)
	for index := range specs {
		if specs[index].fn == AggSum || specs[index].fn == AggAvg || specs[index].fn.isSpread() {
			if specs[index].argument.kind == row.KindDecimal {
				return dataflow.DecimalSums
			}
			format = dataflow.ExactSums
		}
	}
	return format
}

// decimalResult returns the SUM or AVG of a group's decimals. It fails when
// the result does not fit its type.
func decimalResult(sp *aggSpec, s *aggSlot) (row.Value, error) {
	total, from := s.Decimals.Big(), sp.argument.decimal.scale
	if sp.fn == AggAvg {
		// The mean at the result's scale, rounded once.
		total = decimal.RoundQuotient(decimal.RescaleBig(total, from, sp.decimal.scale), big.NewInt(s.N))
		from = sp.decimal.scale
	}
	value, fits := fittedBig(total, from, sp.decimal)
	if !fits {
		return vNull, fmt.Errorf("%s: %w: it is %s, which %s cannot hold", sp.text, dataflow.ErrOverflow,
			decimalText(total, from), sp.decimal)
	}
	return value, nil
}

// decimalText returns a whole number at a scale as text.
func decimalText(whole *big.Int, scale int) string {
	digits := new(big.Int).Abs(whole).String()
	sign := ""
	if whole.Sign() < 0 {
		sign = "-"
	}
	if scale <= 0 {
		return sign + digits
	}
	for len(digits) <= scale {
		digits = "0" + digits
	}
	return sign + digits[:len(digits)-scale] + "." + digits[len(digits)-scale:]
}

func positive(s *aggSlot) int {
	n := 0
	for _, c := range s.Cnts {
		if c > 0 {
			n++
		}
	}
	return n
}

// aggType returns the result type of an aggregate whose (first) argument
// has the type argument.
func aggType(f AggFunc, argument exprType) exprType {
	switch f {
	case AggCount, AggCountIf:
		return exprType{kind: row.KindInt}
	case AggVarPop, AggVarSamp, AggStddevPop, AggStddevSamp:
		return exprType{kind: row.KindFloat} // as in Spark, for every argument
	case AggAvg:
		if argument.kind == row.KindDecimal {
			return exprType{kind: row.KindDecimal, decimal: avgType(argument.decimal)}
		}
		return exprType{kind: row.KindFloat}
	case AggSum:
		switch argument.kind {
		case row.KindFloat:
			return exprType{kind: row.KindFloat}
		case row.KindDecimal:
			return exprType{kind: row.KindDecimal, decimal: sumType(argument.decimal)}
		}
		return exprType{kind: row.KindInt}
	}
	return argument
}
