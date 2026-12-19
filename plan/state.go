package plan

import (
	"strings"
)

// State is one operator of a table's query that keeps state from one epoch
// to the next, and what that state grows with.
type State struct {
	// Operator is "join", "lookup join", "distinct", "aggregate" or
	// "auto cdc".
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
}

// StateOf returns the operators of a table that keep state, outermost
// first. A table whose query only filters, projects and unions keeps none.
func StateOf(table *Table) []State {
	var out []State
	switch table.Kind {
	case AutoCDC:
		out = append(out, State{Operator: "auto cdc", Detail: cdcDetail(table.CDC),
			Keeps: "the current row of each key"})
	case AutoCDCHistory:
		out = append(out, State{Operator: "auto cdc", Detail: cdcDetail(table.CDC) + " (SCD type 2)",
			Keeps: "the current version of each key"})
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
