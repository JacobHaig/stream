package plan

import (
	"slices"
	"time"

	"github.com/uhstray-io/stream/internal/dataflow"
	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/zset"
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

// Only SlidingWindow makes this generator. It is never a scalar call.
type windowGenerator struct{ Call }

const (
	startColumn = "__window_start"
	endColumn   = "__window_end"
)

// SlidingWindow expands each row into its covering windows and returns
// the two group keys. The generator is part of the query fingerprint.
func SlidingWindow(input Node, pos Pos, args ...Expr) (Node, Expr, Expr) {
	call := Call{Name: "window", Args: args, Pos: pos}
	generator := Item{Expr: windowGenerator{call}, Table: "window", Generated: []string{startColumn, endColumn}}
	return Project{Input: input, Items: []Item{{Star: true}, generator}}, C("window." + startColumn), C("window." + endColumn)
}

func slidingWindowOp(call Call, input *op) (*op, error) {
	if len(call.Args) < 3 || len(call.Args) > 4 {
		return nil, bindErr("%s needs a timestamp, length, slide and optional start", call)
	}
	args, err := (exprBinder{r: input.rel}).bindAll(call.Args)
	if err != nil {
		return nil, err
	}
	if err := need(call, args, 0, "a date or timestamp", dateLike); err != nil {
		return nil, at(err, call.Pos)
	}
	var intervals [3]int64
	for index := 1; index < len(args); index++ {
		intervals[index-1], err = windowLength(call, args, index)
		if err != nil {
			return nil, at(err, call.Pos)
		}
	}
	length, slide, offset := intervals[0], intervals[1], intervals[2]
	if slide <= 0 || slide > length || offset <= -slide || offset >= slide {
		return nil, at(bindErr("%s: need a positive slide no longer than the window and a smaller absolute start offset", call), call.Pos)
	}
	// FlatMap materializes every copy. Refuse an accidental expansion
	// such as a one-day window sliding by one microsecond.
	const maxWindowsPerRow = 65536
	if (length-1)/slide >= maxWindowsPerRow {
		return nil, at(bindErr("%s: more than %d windows per row, increase the slide", call, maxWindowsPerRow), call.Pos)
	}
	// The first covering start is the first aligned instant strictly
	// after ts-length. This also works when length is not a multiple of slide.
	earliest := func(micros int64) int64 { return windowStart(micros-length, slide, offset) + slide }
	moment := args[0]
	width := input.rel.width()
	cols := slices.Clone(input.rel.cols)
	from := make([]colFrom, width)
	for index := range width {
		from[index] = identityFrom(0, index)
	}
	floor := floorOf(call.Args[0], moment, input.rel)
	for index, name := range []string{startColumn, endColumn} {
		column := relCol{table: "window", name: name, kind: row.KindTimestamp}
		if floor != nil {
			column.floor = floor.through(func(value row.Value) row.Value {
				stamp := asTimestamp(value)
				if stamp.IsNull() {
					return vNull
				}
				return row.TimestampMicros(earliest(stamp.Micros()) + int64(index)*length)
			})
		}
		cols = append(cols, column)
		from = append(from, exprFrom(bexpr{col: -1}, call, input.rel, 0))
	}
	out := &op{rel: rel{cols: cols, retracts: input.rel.retracts}.withEmpty(input.rel), inputs: []*op{input}, provenance: from}
	out.schema = out.rel.schema()
	detail := call.String()
	out.explain = newExplain("window", detail, out.schema, input)
	out.add = func(graph *gctx, ids []dataflow.NodeID) dataflow.NodeID {
		cut := truncator(width)
		expand := func(batch zset.Batch[row.Row]) zset.Batch[row.Row] {
			var bounds row.Builder
			var rows zset.Batch[row.Row]
			for _, change := range batch {
				stamp := asTimestamp(moment.eval(change.Row))
				if stamp.IsNull() {
					continue
				}
				micros := stamp.Micros()
				record := cut(change.Row)
				first := earliest(micros)
				count := (micros-first)/slide + 1
				// Reserve for common overlaps only, and only after a
				// non-NULL timestamp, to bound speculative space.
				if rows == nil {
					rows = make(zset.Batch[row.Row], 0, len(batch)*int(min(count, 4)))
				}
				for index := range count {
					start := first + index*slide
					bounds.Append(row.TimestampMicros(start))
					bounds.Append(row.TimestampMicros(start + length))
					rows = append(rows, zset.Change[row.Row]{Row: row.Concat(record, width, bounds.Row()), Weight: change.Weight})
				}
			}
			return rows
		}
		return graph.node(out.explain, rowNode(dataflow.NewExpand(ids[0], expand), out.inputs, fixed(out.schema), detail))
	}
	return out, nil
}
