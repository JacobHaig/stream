package plan

import (
	"slices"
	"strings"
)

// State is one operator of a table's query that keeps state from one epoch
// to the next, and what that state grows with.
type State struct {
	// Operator is "join", "lookup join", "distinct", "aggregate", "row
	// number", "rank", "dense rank" or "auto cdc".
	Operator string `json:"operator"`
	// Detail names the operator's inputs or keys, such as
	// "orders INNER JOIN customers" or "GROUP BY region".
	Detail string `json:"detail"`
	// Keeps says what the state holds, in words, such as "every row of
	// both inputs".
	Keeps string `json:"keeps"`
	// GrowsWithInput is true when the state grows with every input row,
	// not with a set of groups or keys. Such state has no bound while the
	// input keeps growing.
	GrowsWithInput bool `json:"grows_with_input"`
	// BoundBy names the watermarks that bound the state, such as
	// "clicks.event_time": the operator drops what they have passed. It
	// is set only on a compiled table (TableInfo.State).
	BoundBy string `json:"bound_by,omitempty"`
	// TTL says how long the state keeps an entry no change touches, and on
	// which clock, such as "INTERVAL '1' HOUR of event time, on the
	// watermark of clicks.event_time" (the table property
	// pipelines.state.ttl). For an AUTO CDC table it is the deleted keys
	// that expire. It is set only on a compiled table.
	TTL string `json:"ttl,omitempty"`
}

// stateNote is what bounds the state of one op: the watermarks, or ""
// when none does, and the time to live, or "".
type stateNote struct {
	bound string
	ttl   string
}

// boundState marks the states of a table (StateOf, outermost first) with
// what bounds them. The ops that keep state are met in the same order, by
// a walk from the root that takes each op before its inputs. A table that
// declares a watermark keeps it too, as one more state.
func boundState(states []State, root *op) []State {
	var notes []*stateNote
	var walk func(node *op)
	walk = func(node *op) {
		if node.keeps != nil {
			notes = append(notes, node.keeps)
		}
		for _, input := range node.inputs {
			walk(input)
		}
	}
	walk(root)
	out := slices.Clone(states)
	if len(notes) != len(out) {
		return out
	}
	for index, note := range notes {
		if note.bound != "" {
			out[index].BoundBy = note.bound
			out[index].GrowsWithInput = false
		}
		if note.ttl != "" {
			out[index].TTL = note.ttl
			out[index].GrowsWithInput = false
		}
	}
	return out
}

// floorsText names the watermarks that bound the floored columns of cols.
func floorsText(cols []relCol) string {
	var bounds []entryBound
	for _, col := range cols {
		if col.floor != nil {
			bounds = append(bounds, entryBound{floor: col.floor})
		}
	}
	return boundsText(bounds)
}

// boundsText names the watermarks of bounds, each once.
func boundsText(bounds []entryBound) string {
	var names []string
	for _, bound := range bounds {
		for _, part := range bound.floor.parts {
			if !slices.Contains(names, part.column) {
				names = append(names, part.column)
			}
		}
	}
	return strings.Join(names, ", ")
}

// StateOf returns the operators of a table that keep state, outermost
// first. A table whose query only filters, projects and unions keeps none.
func StateOf(table *Table) []State {
	var out []State
	switch table.Kind {
	case AutoCDC:
		if orderFreeRules(table.CDC) {
			// The row of each key is a function of the set of its events,
			// so a late event needs only the row and its first and last
			// events (ADR-0048).
			out = append(out, State{Operator: "auto cdc", Detail: cdcDetail(table.CDC) + " with merge rules",
				Keeps: "the current row of each key, with its first and last events"})
			break
		}
		if hasMergeRules(table.CDC) && table.Watermark != nil {
			// No event below the watermark comes any more, so the events
			// below it are folded into the key's row (ADR-0051).
			out = append(out, State{Operator: "auto cdc", Detail: cdcDetail(table.CDC) + " with merge rules",
				Keeps: "the row of each key folded up to the watermark, and its events since"})
			break
		}
		if hasMergeRules(table.CDC) {
			// The rules fold a key's events in sequence order, so a late
			// event needs the events of the key's row.
			out = append(out, State{Operator: "auto cdc", Detail: cdcDetail(table.CDC) + " with merge rules",
				Keeps: "every event of each key since its last delete", GrowsWithInput: true})
			break
		}
		if table.Watermark != nil {
			// A tombstone below the watermark turns away only events that
			// can no longer come, so it is dropped (ADR-0056). With a
			// time to live as well, it goes at the first of the two
			// (ADR-0061).
			keeps := "the current row of each key, and the deleted keys whose delete is at or above the watermark"
			if _, ttl, _ := StateTTL(table.Properties); ttl {
				keeps += " and that a change touched within the time to live"
			}
			out = append(out, State{Operator: "auto cdc", Detail: cdcDetail(table.CDC), Keeps: keeps})
			break
		}
		out = append(out, State{Operator: "auto cdc", Detail: cdcDetail(table.CDC),
			Keeps: "the current row of each key, and every deleted key"})
	case AutoCDCHistory:
		detail := cdcDetail(table.CDC) + " (SCD type 2)"
		if hasMergeRules(table.CDC) {
			detail += " with merge rules"
		}
		if table.Watermark != nil {
			// The versions that end below the watermark are final: only
			// the version open at the watermark can still end sooner
			// (ADR-0056).
			out = append(out, State{Operator: "auto cdc", Detail: detail,
				Keeps: "the version of each key open at the watermark, and its events since"})
			break
		}
		// A late event ends the version before it sooner, so every event
		// of every key is kept. The table holds a version for each of
		// them already, so the state grows no faster than the table, and
		// there is no warning for it.
		out = append(out, State{Operator: "auto cdc", Detail: detail, Keeps: "every event of each key, one for each version the table holds"})
	}
	walkState(table.Query, &out)
	return out
}

func walkState(node Node, out *[]State) {
	switch node := node.(type) {
	case Filter:
		walkState(node.Input, out)
	case Project:
		walkState(node.Input, out)
	case Union:
		for _, input := range node.Inputs {
			walkState(input, out)
		}
	case Distinct:
		*out = append(*out, State{Operator: "distinct", Detail: "SELECT DISTINCT over " + inputName(node.Input),
			Keeps: "every distinct row of its input", GrowsWithInput: true})
		walkState(node.Input, out)
	case Aggregate:
		*out = append(*out, aggregateState(node))
		walkState(node.Input, out)
	case OffsetWindow:
		*out = append(*out, State{Operator: "offset window", Detail: node.text(), Keeps: "every distinct row and its weight in each partition", GrowsWithInput: true})
		walkState(node.Input, out)
	case Scalar:
		*out = append(*out, State{Operator: "scalar subquery", Detail: node.Name, Keeps: "at most one row"})
		walkState(node.Input, out)
	case RowNumber:
		*out = append(*out, State{Operator: node.label(), Detail: node.text() + node.predicate() + " over " + inputName(node.Input),
			Keeps: "every row of each partition, or only the qualifying rows when the input only inserts", GrowsWithInput: true})
		walkState(node.Input, out)
	case Join:
		detail := inputName(node.Left) + " " + node.Kind.String() + " JOIN " + inputName(node.Right)
		switch {
		case node.Lookup:
			*out = append(*out, State{Operator: "lookup join", Detail: detail,
				Keeps: "the current rows of " + inputName(node.Right)})
		default:
			*out = append(*out, State{Operator: "join", Detail: detail,
				Keeps: "every row of both inputs", GrowsWithInput: true})
		}
		walkState(node.Left, out)
		walkState(node.Right, out)
	}
}

// aggregateState describes an aggregate. MIN, MAX and DISTINCT aggregates
// keep every value of their group, so that a deleted row can be taken out
// again; the others keep one running value per group.
func aggregateState(node Aggregate) State {
	detail := "one group"
	if len(node.Keys) > 0 {
		keys := make([]string, len(node.Keys))
		for i, key := range node.Keys {
			keys[i] = itemText(key)
		}
		detail = "GROUP BY " + strings.Join(keys, ", ")
	}
	var everyValue []string
	for _, agg := range node.Aggs {
		if agg.Distinct || agg.Func == AggMin || agg.Func == AggMax {
			everyValue = append(everyValue, aggText(agg))
		}
	}
	if len(everyValue) > 0 {
		return State{Operator: "aggregate", Detail: detail,
			Keeps: "every value of " + strings.Join(everyValue, ", ") + " in each group", GrowsWithInput: true}
	}
	return State{Operator: "aggregate", Detail: detail, Keeps: "one running value per aggregate in each group"}
}

func aggText(agg Agg) string {
	if agg.Name != "" {
		return agg.Name
	}
	args := make([]string, len(agg.Args))
	for i, arg := range agg.Args {
		args[i] = str(arg)
	}
	distinct := ""
	if agg.Distinct {
		distinct = "DISTINCT "
	}
	return agg.Func.String() + "(" + distinct + strings.Join(args, ", ") + ")"
}

func itemText(item Item) string {
	if item.Name != "" {
		return item.Name
	}
	return str(item.Expr)
}

// hasMergeRules reports whether an AUTO CDC table has merge rules.
func hasMergeRules(cdc *CDC) bool {
	return cdc != nil && (len(cdc.OnUpdate) > 0 || cdc.IgnoreNullUpdates)
}

func cdcDetail(cdc *CDC) string {
	if cdc == nil || len(cdc.Keys) == 0 {
		return "by key"
	}
	return "KEYS (" + strings.Join(cdc.Keys, ", ") + ")"
}

// inputName names the input of an operator: the table or source it scans,
// or "a subquery".
func inputName(node Node) string {
	for {
		switch inner := node.(type) {
		case Scan:
			switch {
			case inner.Table != "":
				return inner.Table
			case inner.Source != nil:
				return inner.Source.Name()
			}
			return inner.Alias
		case Filter:
			node = inner.Input
		case Project:
			if inner.Alias != "" {
				return inner.Alias
			}
			node = inner.Input
		default:
			return "a subquery"
		}
	}
}
