package plan

import (
	"time"

	"github.com/uhstray-io/stream/row"
)

// The tumbling windows of time: window_start(ts, '10 minutes') is the start
// of the window of that length that holds ts, and window_end the end, which
// is not in the window. The windows follow each other from the Unix epoch
// (1970-01-01 00:00:00 UTC), moved by the optional third argument, as
// Spark's window(ts, length, length, start) does. SQL's window(ts, '10
// minutes') in GROUP BY is these two functions.

// bindWindowBound binds window_start (end false) or window_end (end true).
func bindWindowBound(end bool) func(Call, []bexpr) (bexpr, error) {
	return func(call Call, args []bexpr) (bexpr, error) {
		if err := need(call, args, 0, "a date or timestamp", dateLike); err != nil {
			return bexpr{}, err
		}
		length, err := windowLength(call, args, 1)
		if err != nil {
			return bexpr{}, err
		}
		if length <= 0 {
			return bexpr{}, bindErr("%s: the length of a window must be more than zero", call)
		}
		var offset int64
		if len(args) == 3 {
			start, err := windowLength(call, args, 2)
			if err != nil {
				return bexpr{}, err
			}
			offset = start
		}
		moment := args[0].eval
		return bexpr{kind: row.KindTimestamp, eval: func(input row.Row) row.Value {
			value := asTimestamp(moment(input))
			if value.IsNull() {
				return vNull
			}
			start := windowStart(value.Micros(), length, offset)
			if end {
				return row.TimestampMicros(start + length)
			}
			return row.TimestampMicros(start)
		}}, nil
	}
}

// windowLength reads argument index, a constant interval written as a
// string such as '10 minutes', in microseconds.
func windowLength(call Call, args []bexpr, index int) (int64, error) {
	value, err := needConst(call, args, index)
	if err != nil {
		return 0, err
	}
	text, isText := toText(value)
	if !isText || value.Kind() != row.KindString {
		return 0, bindErr("%s: argument %d (%s) must be an interval written as a string, such as '10 minutes'", call, index+1, call.Args[index])
	}
	length, err := ParseInterval(text)
	if err != nil {
		return 0, bindErr("%s: %v", call, err)
	}
	return int64(length / time.Microsecond), nil
}

// windowStart returns the start of the window of length that holds micros,
// with the windows moved by offset from the Unix epoch.
func windowStart(micros, length, offset int64) int64 {
	offset %= length
	since := micros - offset
	rest := since % length
	if rest < 0 {
		rest += length
	}
	return since - rest + offset
}
