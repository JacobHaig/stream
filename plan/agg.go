package plan

import (
	"fmt"

	"github.com/uhstray-io/stream/internal/dataflow"
	"github.com/uhstray-io/stream/row"
)

// aggSpec is one compiled aggregate.
type aggSpec struct {
	fn       AggFunc
	args     []func(row.Row) row.Value
	distinct bool
	kind     row.Kind // result kind
	text     string   // the call as written, for an error
}

// aggAcc is the accumulator of one group: one slot per aggregate. Its
// fields are exported for encoding/gob.
type aggAcc struct {
	Slots []aggSlot
}

// aggSlot holds the state of one aggregate of one group.
type aggSlot struct {
	N        int64               // rows counted (count), or non-null values (sum, avg)
	Integers dataflow.IntegerSum // exact sum of the Int values
	Floats   *dataflow.FloatSum  // exact sum of the Float values; nil before the first
	NF       int64               // number of Float values in the sum
	Vals     []row.Value         // sorted distinct values (min, max, DISTINCT)
	Cnts     []int64             // weight of each value in Vals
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
			s.addNumber(v, w)
		case AggMin, AggMax:
			if v := sp.args[0](r); !v.IsNull() {
				s.addVal(v, w)
			}
		}
	}
	return acc
}

// addNumber adds v to the sum w times.
func (s *aggSlot) addNumber(v row.Value, w int64) {
	s.N += w
	switch v.Kind() {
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
	}
	// sum and avg
	if sp.distinct {
		var once aggSlot
		for place, value := range s.Vals {
			if s.Cnts[place] > 0 {
				once.addNumber(value, 1)
			}
		}
		s = &once
	}
	if s.N <= 0 {
		return vNull, nil
	}
	if sp.fn == AggSum && s.NF == 0 && sp.kind == row.KindInt {
		total, fits := s.Integers.Int64()
		if !fits {
			return vNull, fmt.Errorf("%s: %w: it is %s, which BIGINT cannot hold; CAST the argument to DOUBLE for a rounded sum",
				sp.text, dataflow.ErrSumOverflow, s.Integers)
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
	for index := range specs {
		if specs[index].fn == AggSum || specs[index].fn == AggAvg {
			return dataflow.ExactSums
		}
	}
	return 0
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

// aggKind returns the result kind of an aggregate whose (first) argument
// has kind k.
func aggKind(f AggFunc, k row.Kind) row.Kind {
	switch f {
	case AggCount, AggCountIf:
		return row.KindInt
	case AggAvg:
		return row.KindFloat
	case AggSum:
		if k == row.KindFloat {
			return row.KindFloat
		}
		return row.KindInt
	}
	return k
}
