package plan

import (
	"fmt"
	"strings"
	"time"

	"github.com/uhstray-io/stream/internal/dataflow"
	"github.com/uhstray-io/stream/row"
)

// StateTTLProperty is the table property (SQL TBLPROPERTIES) that gives the
// state of a table's query a time to live, such as '1 hour' or '7 days'.
// It bounds the state that no watermark bounds because it has no time in
// its key: a DISTINCT whose rows have no watermarked column, and the
// tombstones of an AUTO CDC table (SCD type 1). An entry that no change has
// touched for that long is dropped. The time is event time: the watermark
// of a streaming table this table reads, or its own. See ADR-0029.
//
// A time to live changes results on purpose. A DISTINCT removes duplicates
// only within it, and an AUTO CDC table takes an update older than a
// delete that has expired as a new row.
const StateTTLProperty = "pipelines.state.ttl"

// StateTTL returns the value of StateTTLProperty, and whether it is set. A
// value that is not an interval of fixed length above zero is an error.
func StateTTL(properties map[string]string) (time.Duration, bool, error) {
	text, ok := properties[StateTTLProperty]
	if !ok {
		return 0, false, nil
	}
	length, err := ParseInterval(text)
	if err != nil || length <= 0 {
		return 0, false, fmt.Errorf("%s = %q: want a length of time above zero, such as '1 hour' or '7 days'", StateTTLProperty, text)
	}
	return length, true, nil
}

// stateTTL is the time to live of a table being compiled: its length, and
// the clock it is measured on.
type stateTTL struct {
	length time.Duration
	clock  *timeFloor
}

// text says what the time to live is, for validate: its length and its
// clock.
func (ttl *stateTTL) text() string {
	columns := make([]string, len(ttl.clock.parts))
	for index, part := range ttl.clock.parts {
		columns[index] = part.column
	}
	return Interval{Length: ttl.length}.String() + " of event time, on the watermark of " + strings.Join(columns, ", ")
}

// in returns the time to live in the graph being built.
func (ttl *stateTTL) in(build *gctx) dataflow.StateTTL {
	now := ttl.clock.in(build)
	return dataflow.StateTTL{
		Now: func() (int64, bool) {
			value, known := now()
			if !known {
				return 0, false
			}
			return value.Micros(), true
		},
		Length: int64(ttl.length / time.Microsecond),
	}
}

// watermarkPart is the floor that a table's watermark gives its own
// column: the watermark itself.
func watermarkPart(table, column string) floorPart {
	return floorPart{table: table, column: table + "." + column,
		origin: WatermarkSource{Name: table + "." + column, Table: table, Column: column},
		lowest: func(watermark int64) row.Value { return row.TimestampMicros(watermark) }}
}

// clockOf returns the event-time clock of a table: the watermarks of the
// table and of every pipeline table it reads, directly or further up. The
// clock is the least of them. It is nil when there is none.
func (comp *compiler) clockOf(table *Table) *timeFloor {
	var parts []floorPart
	add := func(part floorPart) {
		for _, known := range parts {
			if known.table == part.table {
				return
			}
		}
		parts = append(parts, part)
	}
	if table.Watermark != nil {
		add(watermarkPart(table.Name, table.Watermark.Column))
	}
	for _, name := range tableRefs(table.Query) {
		if upstream := comp.tables[name]; upstream != nil && upstream.clock != nil {
			for _, part := range upstream.clock.parts {
				add(part)
			}
		}
	}
	for _, source := range sourceRefs(table.Query) {
		if info, err := comp.source(source); err == nil && info.mark != nil {
			add(info.mark.part)
		}
	}
	if len(parts) == 0 {
		return nil
	}
	return &timeFloor{parts: parts}
}

// tableTTL returns the time to live of a table, or nil when it has none.
func (comp *compiler) tableTTL(table *Table, clock *timeFloor) (*stateTTL, error) {
	length, set, err := StateTTL(table.Properties)
	if err != nil || !set {
		return nil, err
	}
	if table.Kind == AutoCDCHistory {
		return nil, bindErr("%s does not apply to an AUTO CDC table that keeps history (SCD type 2): its state is the history the table holds", StateTTLProperty)
	}
	if clock == nil {
		return nil, bindErr("%s is measured in event time, and table %s reads no streaming table with a watermark: declare WATERMARK FOR on the streaming table it reads", StateTTLProperty, quoteIdent(table.Name))
	}
	return &stateTTL{length: length, clock: clock}, nil
}

// tombstones returns the time to live of an AUTO CDC table's tombstones
// in the graph being built, or nil.
func (ttl *stateTTL) tombstones(build *gctx) *dataflow.StateTTL {
	if ttl == nil {
		return nil
	}
	value := ttl.in(build)
	return &value
}
