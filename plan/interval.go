package plan

import (
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/uhstray-io/stream/row"
)

// Interval is a fixed length of time, written INTERVAL '10' MINUTE. It is
// only valid added to or subtracted from a TIMESTAMP or DATE, which gives a
// TIMESTAMP; it is not a value a column can hold.
type Interval struct {
	Length time.Duration
}

func (Interval) expr() {}

// intervalUnits are the units an interval may be written in, longest
// first, with their length. Months and years have no fixed length.
var intervalUnits = []struct {
	name   string
	length time.Duration
}{
	{"WEEK", 7 * 24 * time.Hour},
	{"DAY", 24 * time.Hour},
	{"HOUR", time.Hour},
	{"MINUTE", time.Minute},
	{"SECOND", time.Second},
	{"MILLISECOND", time.Millisecond},
	{"MICROSECOND", time.Microsecond},
}

// String implements Expr. It writes the length in the largest unit that
// holds it exactly, such as INTERVAL '90' MINUTE.
func (interval Interval) String() string {
	length := interval.Length
	for _, unit := range intervalUnits[1:] {
		if length%unit.length == 0 {
			return fmt.Sprintf("INTERVAL '%d' %s", length/unit.length, unit.name)
		}
	}
	return fmt.Sprintf("INTERVAL '%d' MICROSECOND", length/time.Microsecond)
}

// ParseInterval reads the length of an interval: one or more pairs of a
// whole number and a unit, such as "10 MINUTE", "10 minutes" or "1 hour 30
// minutes". The units are MICROSECOND, MILLISECOND, SECOND, MINUTE, HOUR,
// DAY and WEEK, singular or plural, in any case. A minus sign before a
// number makes that part negative. Months and years are refused: their
// length depends on the date.
func ParseInterval(text string) (time.Duration, error) {
	fields := strings.Fields(text)
	if len(fields) == 0 || len(fields)%2 != 0 {
		return 0, fmt.Errorf("interval %q: want a number and a unit, such as '10 MINUTE' or '1 hour 30 minutes'", text)
	}
	var total time.Duration
	for index := 0; index < len(fields); index += 2 {
		count, err := strconv.ParseInt(fields[index], 10, 64)
		if err != nil {
			return 0, fmt.Errorf("interval %q: %q is not a whole number", text, fields[index])
		}
		word := strings.TrimSuffix(strings.ToUpper(fields[index+1]), "S")
		if word == "MONTH" || word == "YEAR" {
			return 0, fmt.Errorf("interval %q: a %s has no fixed length; write it in days", text, strings.ToLower(word))
		}
		found := false
		for _, unit := range intervalUnits {
			if unit.name != word {
				continue
			}
			found = true
			part := time.Duration(count) * unit.length
			if count != 0 && (part/unit.length != time.Duration(count) || (part > 0) != (count > 0)) {
				return 0, fmt.Errorf("interval %q is too long", text)
			}
			total += part
		}
		if !found {
			return 0, fmt.Errorf("interval %q: unknown unit %q; use MICROSECOND, MILLISECOND, SECOND, MINUTE, HOUR, DAY or WEEK", text, fields[index+1])
		}
	}
	return total, nil
}

// interval reports whether e is an interval literal, and its length.
func interval(expr Expr) (time.Duration, bool) {
	switch literal := expr.(type) {
	case Interval:
		return literal.Length, true
	case *Interval:
		return literal.Length, true
	}
	return 0, false
}

// shiftTime binds time ± interval: the timestamp that length later (or
// earlier, for OpSub) than time. A DATE counts as its midnight UTC.
func (binder exprBinder) shiftTime(sum Binary, timeExpr Expr, length time.Duration) (bexpr, error) {
	moment, err := binder.bind(timeExpr)
	if err != nil {
		return bexpr{}, err
	}
	if moment.kind != row.KindTimestamp && moment.kind != row.KindDate && moment.kind != row.KindNull {
		return bexpr{}, bindErr("%s: an INTERVAL can only be added to or subtracted from a TIMESTAMP or DATE, and %s is %s", sum, timeExpr, sqlType(moment.kind))
	}
	if sum.Op == OpSub {
		length = -length
	}
	micros := int64(length / time.Microsecond)
	eval := moment.eval
	out := bexpr{kind: row.KindTimestamp, col: -1, text: sum.String(), volatile: moment.volatile,
		eval: func(input row.Row) row.Value { return shiftValue(eval(input), micros) }}
	return folded(out, moment), nil
}

// shiftValue moves a TIMESTAMP or DATE value by micros microseconds; any
// other value gives NULL.
func shiftValue(value row.Value, micros int64) row.Value {
	switch value.Kind() {
	case row.KindTimestamp:
		return row.TimestampMicros(value.Micros() + micros)
	case row.KindDate:
		return row.TimestampMicros(value.Time().UnixMicro() + micros)
	}
	return vNull
}
