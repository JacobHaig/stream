package plan

import (
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/uhstray-io/stream/internal/dataflow"
	"github.com/uhstray-io/stream/row"
)

// Watermark is a streaming table's watermark: WATERMARK FOR Column AS
// Column - INTERVAL Delay. The watermark is the largest value of Column the
// table has accepted, less Delay. A row below it, or with a NULL Column,
// is late, and the table drops it. Operators downstream use it to drop
// state that no later row can change. See ADR-0029.
//
// An AUTO CDC table may declare one on its SEQUENCE BY column, which may
// be an integer: WATERMARK FOR Column AS Column - Lag, where Lag is a
// number in the column's own units (ADR-0056). Such a watermark is not a
// time, and bounds only the table's own state.
type Watermark struct {
	Column string
	Delay  time.Duration // the delay of a TIMESTAMP or DATE column
	Lag    int64         // the delay of an integer column, in its units
	Pos    Pos           // where the declaration is written (zero when unknown)
}

// String returns the declaration as SQL.
func (mark *Watermark) String() string {
	text := "WATERMARK FOR " + quoteIdent(mark.Column) + " AS " + quoteIdent(mark.Column)
	if mark.Delay > 0 {
		text += " - " + Interval{Length: mark.Delay}.String()
	}
	if mark.Lag > 0 {
		text += " - " + strconv.FormatInt(mark.Lag, 10)
	}
	return text
}

// LateRowsProperty is the table property (SQL TBLPROPERTIES) that says
// what a streaming table with a watermark does with a late row: "drop" it
// (the default) or "quarantine" it, which writes it to the table's
// quarantine table under the rule "watermark", as an expectation with ON
// VIOLATION QUARANTINE does. Either way the row stays out of the table and
// out of every table downstream, and is counted as late. A row without a
// time (NULL) is late too.
const LateRowsProperty = "pipelines.watermark.late"

// QuarantineLate reports whether a table's LateRowsProperty is
// "quarantine". A value other than "drop" or "quarantine" is an error.
func QuarantineLate(properties map[string]string) (bool, error) {
	text, ok := properties[LateRowsProperty]
	if !ok {
		return false, nil
	}
	switch lower(strings.TrimSpace(text)) {
	case "drop":
		return false, nil
	case "quarantine":
		return true, nil
	}
	return false, fmt.Errorf("%s = %q: want drop or quarantine", LateRowsProperty, text)
}

// watermarkTime returns the time of a row's watermark column, at position,
// in microseconds, and false when it is NULL. An integer column (the
// sequence of an AUTO CDC table) gives its value as it is.
func watermarkTime(position int) func(row.Row) (int64, bool) {
	return func(input row.Row) (int64, bool) {
		value := input.Get(position)
		switch value.Kind() {
		case row.KindTimestamp:
			return value.Micros(), true
		case row.KindDate:
			return value.Time().UnixMicro(), true
		case row.KindInt:
			return value.Int(), true
		}
		return 0, false
	}
}

// lateTest returns the test of the rows a table holds back as late, in
// the graph being built, or nil when the table drops them.
func lateTest(table *Table, input rel, build *gctx) func(row.Row) bool {
	if table.Watermark == nil {
		return nil
	}
	if quarantine, _ := QuarantineLate(table.Properties); !quarantine {
		return nil
	}
	position, err := input.lookup(Col{Name: table.Watermark.Column})
	if err != nil {
		return nil
	}
	timeOf, mark := watermarkTime(position), build.watermark(table.Name)
	return func(input row.Row) bool { return mark.Late(timeOf(input)) }
}

// timeFloor says that every change that can still reach a column from now
// on has a value at or above a bound that follows one or more watermarks:
// the least of the bounds of its parts. A column without one (nil) has no
// bound.
type timeFloor struct {
	parts []floorPart
}

// floorPart is the bound one watermark gives a column.
type floorPart struct {
	// table keys the watermark in the graph being built (gctx.watermark):
	// the table that declares it, or "source <name>" for the change feed
	// of a table of another pipeline.
	table  string
	column string // its name, such as "clicks.event_time", for messages
	// origin says where the watermark is declared.
	origin WatermarkSource
	// lowest maps the watermark, in microseconds, to the smallest value
	// the column can still take.
	lowest func(watermark int64) row.Value
}

// through returns the floor of a monotonic function of a column with this
// floor: each part's bound goes through the same function.
func (floor *timeFloor) through(apply func(row.Value) row.Value) *timeFloor {
	out := &timeFloor{}
	for _, part := range floor.parts {
		lowest := part.lowest
		out.parts = append(out.parts, floorPart{table: part.table, column: part.column, origin: part.origin,
			lowest: func(watermark int64) row.Value { return apply(lowest(watermark)) }})
	}
	return out
}

// without returns the floor without the part of a table's watermark, nil
// when nothing is left.
func (floor *timeFloor) without(table string) *timeFloor {
	if floor == nil {
		return nil
	}
	out := &timeFloor{}
	for _, part := range floor.parts {
		if part.table != table {
			out.parts = append(out.parts, part)
		}
	}
	if len(out.parts) == 0 {
		return nil
	}
	return out
}

// lowerOf is the floor of a column that takes values from either of two
// columns: the least of both.
func lowerOf(first, second *timeFloor) *timeFloor {
	if first == nil || second == nil {
		return nil
	}
	return &timeFloor{parts: append(slices.Clone(first.parts), second.parts...)}
}

// floorOf returns the floor of a bound expression over r: the floor of a
// column, or of a monotonic function of one floored column, such as
// date_trunc('hour', ts), window_start(ts, '1 hour'), to_date(ts), CAST(ts
// AS DATE) or ts - INTERVAL '5' MINUTE. Anything else has none.
func floorOf(expr Expr, bound bexpr, input rel) *timeFloor {
	if bound.konst {
		return nil
	}
	if bound.col >= 0 {
		return input.cols[bound.col].floor
	}
	if !monotonic(expr) {
		return nil
	}
	columns := exprCols(expr, input)
	if len(columns) == 0 {
		return nil
	}
	for _, column := range columns[1:] {
		if column != columns[0] {
			return nil
		}
	}
	floor := input.cols[columns[0]].floor
	if floor == nil {
		return nil
	}
	position, width, eval := columns[0], input.width(), bound.eval
	return floor.through(func(value row.Value) row.Value {
		var builder row.Builder
		for index := range width {
			builder.SetNull(index)
		}
		builder.Set(position, value)
		return eval(builder.Row())
	})
}

// monotonic reports whether expr never gives a smaller value for a larger
// time: a column, or one of the time functions that only round down or
// shift, applied to such an expression.
func monotonic(expr Expr) bool {
	switch expr := expr.(type) {
	case Col, *Col:
		return true
	case Cast:
		return (expr.To == row.KindDate || expr.To == row.KindTimestamp) && monotonic(expr.X)
	case Call:
		switch strings.ToLower(expr.Name) {
		case "date_trunc":
			_, constant := expr.Args[0].(Lit)
			return len(expr.Args) == 2 && constant && monotonic(expr.Args[1])
		case "to_date", "to_timestamp":
			return len(expr.Args) == 1 && monotonic(expr.Args[0])
		case "window_start", "window_end":
			return len(expr.Args) >= 2 && monotonic(expr.Args[0])
		}
	case Binary:
		if _, shifted := interval(expr.R); shifted && (expr.Op == OpAdd || expr.Op == OpSub) {
			return monotonic(expr.L)
		}
		if _, shifted := interval(expr.L); shifted && expr.Op == OpAdd {
			return monotonic(expr.R)
		}
	}
	return false
}

// clearFloors returns cols without floors, for an operator whose output
// can change rows that no watermark bounds.
func clearFloors(cols []relCol) []relCol {
	out := slices.Clone(cols)
	for index := range out {
		out[index].floor = nil
	}
	return out
}

// watermark returns the watermark of a table in the graph being built.
func (build *gctx) watermark(table string) *dataflow.Watermark {
	if build.marks == nil {
		build.marks = map[string]*dataflow.Watermark{}
	}
	mark := build.marks[table]
	if mark == nil {
		mark = &dataflow.Watermark{}
		build.marks[table] = mark
	}
	return mark
}

// in returns a function that gives the floor's bound in the graph being
// built, and false while one of its watermarks has none.
func (floor *timeFloor) in(build *gctx) func() (row.Value, bool) {
	marks := make([]*dataflow.Watermark, len(floor.parts))
	for index, part := range floor.parts {
		marks[index] = build.watermark(part.table)
	}
	parts := floor.parts
	return func() (row.Value, bool) {
		var lowest row.Value
		for index, mark := range marks {
			micros, known := mark.Load()
			if !known {
				return row.Value{}, false
			}
			value := parts[index].lowest(micros)
			if value.IsNull() {
				return row.Value{}, false
			}
			if index == 0 || row.Compare(value, lowest) < 0 {
				lowest = value
			}
		}
		return lowest, true
	}
}

// entryBound is one way an entry of an operator's state can be passed by
// a watermark: the value it reads from the entry is below the floor.
type entryBound struct {
	value func(row.Row) row.Value
	floor *timeFloor
	// nullPassed says that an entry whose value is NULL is passed too: a
	// join row with a NULL key or time matches nothing.
	nullPassed bool
}

// expiryTest returns the test a dataflow node asks at the end of each
// epoch: nil while no bound has moved since the last ask, else a test that
// is true for an entry that some bound has passed. It must be called once
// per graph.
func expiryTest(build *gctx, bounds []entryBound) func() func(row.Row) bool {
	current := boundTest(build, bounds)
	if current == nil {
		return nil
	}
	return func() func(row.Row) bool {
		test, moved := current()
		if !moved {
			return nil
		}
		return test
	}
}

// boundTest returns a function that gives the test of the bounds now, true
// for an entry that some bound has passed, and whether a bound has moved
// since the last call. It returns nil when there are no bounds. It must be
// called once per graph.
func boundTest(build *gctx, bounds []entryBound) func() (func(row.Row) bool, bool) {
	if len(bounds) == 0 {
		return nil
	}
	nows := make([]func() (row.Value, bool), len(bounds))
	for index, bound := range bounds {
		nows[index] = bound.floor.in(build)
	}
	var last []row.Value
	return func() (func(row.Row) bool, bool) {
		current := make([]row.Value, len(bounds))
		for index, now := range nows {
			if value, known := now(); known {
				current[index] = value
			}
		}
		moved := !slices.Equal(current, last)
		last = current
		return func(entry row.Row) bool {
			for index, bound := range bounds {
				limit := current[index]
				if limit.IsNull() {
					continue
				}
				value := bound.value(entry)
				if value.IsNull() {
					if bound.nullPassed {
						return true
					}
					continue
				}
				if row.Compare(value, limit) < 0 {
					return true
				}
			}
			return false
		}, moved
	}
}

// sequenceWatermark checks the watermark of an AUTO CDC table. It must be
// on the column the table is sequenced by. The stage then lets go of the
// state that only events below the watermark could need (cdcOp): it
// folds the events of an SCD type 1 table with merge rules into the key's
// row, drops the tombstones of a plain SCD type 1 table, and keeps of an
// SCD type 2 table only each key's open version below the watermark and
// its events since. Late events are handled as the late rows of a
// streaming table: dropped and counted, or held back for the quarantine
// table (LateRowsProperty).
func sequenceWatermark(table *Table) error {
	mark := table.Watermark
	if table.CDC == nil {
		return at(bindErr("WATERMARK on AUTO CDC table %s needs its CDC (KEYS and SEQUENCE BY)", quoteIdent(table.Name)), mark.Pos)
	}
	sequence, isColumn := table.CDC.Sequence.(Col)
	if !isColumn || sequence.Table != "" || !strings.EqualFold(sequence.Name, mark.Column) {
		return at(bindErr("WATERMARK FOR %s on AUTO CDC table %s must be on its SEQUENCE BY column, %s",
			quoteIdent(mark.Column), quoteIdent(table.Name), str(table.CDC.Sequence)), mark.Pos)
	}
	return nil
}

// sequenceFloor returns the floor of an AUTO CDC table's sequence that its
// watermark gives: the smallest sequence, as the stage orders events (see
// seqInt), that an event can still have, and false while there is no
// watermark yet. A TIMESTAMP sequence counts microseconds and an integer
// one its own units, as the watermark does. A DATE sequence counts days
// and the watermark microseconds; a division that rounds toward zero
// never gives more than the first day the watermark lets in.
func sequenceFloor(mark *dataflow.Watermark, kind row.Kind) func() (int64, bool) {
	if kind != row.KindDate {
		return mark.Load
	}
	const microsPerDay = int64(24 * time.Hour / time.Microsecond)
	return func() (int64, bool) {
		micros, known := mark.Load()
		return micros / microsPerDay, known
	}
}

// watermarkOp is the node of the watermark of a streaming table, or of the
// sequence of an AUTO CDC table (sequenceWatermark), between its query and
// the table: it drops late rows and keeps the watermark. The watermark
// column of its output gets the table's floor.
func (comp *compiler) watermarkOp(table *Table, input *op) (*op, error) {
	mark := table.Watermark
	switch table.Kind {
	case StreamingTable:
	case AutoCDC, AutoCDCHistory:
		if err := sequenceWatermark(table); err != nil {
			return nil, err
		}
	default:
		return nil, bindErr("WATERMARK needs a streaming table, and %s is a %s: a watermark bounds an append-only input", quoteIdent(table.Name), table.Kind)
	}
	if mark.Delay < 0 || mark.Lag < 0 {
		return nil, bindErr("%s: the delay is negative", mark)
	}
	position, err := input.rel.lookup(Col{Name: mark.Column})
	if err != nil {
		return nil, at(prefixed("WATERMARK", err), mark.Pos)
	}
	kind := input.rel.cols[position].kind
	switch {
	case kind == row.KindInt && table.CDC != nil:
		if mark.Delay != 0 {
			return nil, at(bindErr("WATERMARK FOR %s: the column is BIGINT, so its delay is a number in its units, such as %s - 1000, not an interval",
				quoteIdent(mark.Column), quoteIdent(mark.Column)), mark.Pos)
		}
	case kind == row.KindTimestamp || kind == row.KindDate:
		if mark.Lag != 0 {
			return nil, at(bindErr("WATERMARK FOR %s: the column is %s, so its delay is an interval, such as %s - INTERVAL '5' MINUTE, not a number",
				quoteIdent(mark.Column), sqlType(kind), quoteIdent(mark.Column)), mark.Pos)
		}
	case kind == row.KindInt:
		return nil, at(bindErr("WATERMARK FOR %s: the column is BIGINT, want TIMESTAMP or DATE (only the SEQUENCE BY column of an AUTO CDC table may be an integer)",
			quoteIdent(mark.Column)), mark.Pos)
	default:
		return nil, at(bindErr("WATERMARK FOR %s: the column is %s, want TIMESTAMP or DATE", quoteIdent(mark.Column), sqlType(kind)), mark.Pos)
	}
	out := &op{rel: input.rel, schema: input.schema, inputs: []*op{input}}
	out.rel.cols = slices.Clone(input.rel.cols)
	part := watermarkPart(table.Name, mark.Column)
	if kind == row.KindInt {
		// The watermark counts the sequence, not time: it is no clock for
		// a time to live here or downstream, and bounds the column in its
		// own units.
		part.lowest = func(watermark int64) row.Value { return row.Int(watermark) }
		if comp.cur != nil {
			comp.cur.clock = comp.cur.clock.without(table.Name)
			if ttl := comp.cur.ttl; ttl != nil {
				// The time to live was given the table's clock before its
				// query showed the sequence is an integer.
				if comp.cur.clock == nil {
					return nil, bindErr("%s is measured in event time, and the watermark on the integer sequence of %s is not a time: declare WATERMARK FOR on a streaming table %s reads",
						StateTTLProperty, quoteIdent(table.Name), quoteIdent(table.Name))
				}
				ttl.clock = comp.cur.clock
			}
		}
	}
	out.rel.cols[position].floor = &timeFloor{parts: []floorPart{part}}
	detail := mark.String()
	out.explain = newExplain("watermark", detail, input.schema, input)
	out.needIn = func(need []bool) [][]bool { return [][]bool{needWith(need, []int{position})} }
	quarantine, err := QuarantineLate(table.Properties)
	if err != nil {
		return nil, bindErr("%v", err)
	}
	if quarantine {
		out.explain.Detail += " (late rows to the quarantine table)"
	}
	name, delay := table.Name, int64(mark.Delay/time.Microsecond)+mark.Lag
	out.add = func(build *gctx, ids []dataflow.NodeID) dataflow.NodeID {
		node := dataflow.NewWatermark(ids[0], build.watermark(name), watermarkTime(position), delay)
		if quarantine {
			node.PassLate()
		}
		return build.node(out.explain, rowNode(node, out.inputs, passThrough, detail))
	}
	return out, nil
}
