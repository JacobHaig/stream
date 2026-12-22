package partitionexec

import (
	"errors"
	"fmt"
	"strings"

	"github.com/uhstray-io/stream/internal/dataflow"
	"github.com/uhstray-io/stream/plan"
)

// ErrUnsupported is returned (wrapped) by New for a pipeline that this
// package would run wrongly.
var ErrUnsupported = errors.New("partitionexec: not supported on partitions")

// role is how the slots work on a node.
type role int

const (
	reads    role = iota // a source: a slot takes its piece of the batch
	local                // each slot works on what it has
	gathers              // a union of ordered inputs: a slot takes its share of them
	exchange             // a keyed operator: each row goes to the slot of its key
)

// step is one node of the graph, as every slot runs it.
type step struct {
	node     dataflow.NodeID
	label    string
	role     role
	source   string // the name of a source
	inputs   []dataflow.NodeID
	stateful bool
	// ordered says that the node's output, the pieces of all slots one
	// after another, is in the order in which one graph would give it.
	ordered bool
}

// output is a table whose delta is the result of an epoch.
type output struct {
	name string
	node dataflow.NodeID
	// ordered says that the delta is committed in the order it has. Any
	// other is sorted.
	ordered bool
}

// topology works out how the slots run a graph.
func topology(graph *dataflow.Graph) (steps []step, outputs []output, err error) {
	for _, node := range graph.Nodes() {
		next := step{node: node.ID(), label: node.Label(), inputs: node.Inputs(), stateful: node.Stateful()}
		allOrdered := true
		for _, input := range next.inputs {
			allOrdered = allOrdered && steps[input].ordered
		}
		_, keyed := dataflow.RowKeys(node)
		source, isSource := node.(dataflow.Source)
		switch {
		case isSource && node.Kind() == dataflow.KindSource:
			next.role, next.source, next.ordered = reads, source.Name(), true
		case keyed:
			next.role = exchange
		case next.stateful:
			return nil, nil, fmt.Errorf("%w: %s keeps state that is not split by a key", ErrUnsupported, next.label)
		case len(next.inputs) > 1 && allOrdered:
			next.role, next.ordered = gathers, true
		default:
			next.role, next.ordered = local, allOrdered && len(next.inputs) == 1
		}
		if table, isTable := node.(dataflow.Table); isTable && node.Kind() == dataflow.KindTable {
			if err := checkTable(table, allOrdered); err != nil {
				return nil, nil, err
			}
			// A materialized view adds the equal rows of its delta together,
			// and each slot does so with its own only. So neither its delta
			// nor what reads it has the order of one graph.
			next.ordered = next.ordered && table.TableKind() == dataflow.StreamingTable
			outputs = append(outputs, output{name: table.Name(), node: node.ID(), ordered: next.ordered})
		}
		steps = append(steps, next)
	}
	return steps, outputs, nil
}

// checkTable refuses what the engine applies to the whole of a table.
func checkTable(table dataflow.Table, inputOrdered bool) error {
	refuse := func(what string) error {
		return fmt.Errorf("%w: table %s has %s", ErrUnsupported, table.Name(), what)
	}
	rows, dynamic := table.(*dataflow.RowTable)
	if !dynamic {
		return refuse("rows of a Go type")
	}
	if rows.Gated() {
		return refuse("a gate")
	}
	if len(table.Sinks()) > 0 {
		return refuse("a sink")
	}
	for _, rule := range rows.RowChecks() {
		if rule.Policy == dataflow.Quarantine {
			return refuse("a quarantine rule")
		}
	}
	changes := table.TableKind() == dataflow.AutoCDC || table.TableKind() == dataflow.AutoCDCHistory
	if changes && !inputOrdered {
		return refuse("AUTO CDC over the output of a join or another keyed operator, which has no arrival order")
	}
	return nil
}

// checkQueries refuses what only the definition shows: a contract, and a
// key that is not a function of the row. A row with such a key would be
// sent to the slot of one value and then be used with another.
func checkQueries(pipeline *plan.Pipeline) error {
	for _, table := range pipeline.Tables {
		if table == nil {
			continue // Compile reports it
		}
		if table.Contract != nil {
			return fmt.Errorf("%w: table %s has a contract", ErrUnsupported, table.Name)
		}
		if key := volatileKey(table.Query); key != nil {
			return fmt.Errorf("%w: table %s has the key %s, which is not the same each time it is computed", ErrUnsupported, table.Name, key)
		}
	}
	return nil
}

// volatileKey returns a key in a query that is not a function of its row, or
// nil.
func volatileKey(query plan.Node) plan.Expr {
	switch node := query.(type) {
	case *plan.Filter:
		return volatileKey(*node)
	case *plan.Project:
		return volatileKey(*node)
	case *plan.Aggregate:
		return volatileKey(*node)
	case *plan.Join:
		return volatileKey(*node)
	case *plan.Union:
		return volatileKey(*node)
	case *plan.Distinct:
		return volatileKey(*node)
	case *plan.RowNumber:
		return volatileKey(*node)
	case *plan.OffsetWindow:
		return volatileKey(*node)
	case *plan.Scalar:
		return volatileKey(*node)
	case plan.Filter:
		return volatileKey(node.Input)
	case plan.Project:
		return volatileKey(node.Input)
	case plan.Distinct:
		return volatileKey(node.Input)
	case plan.RowNumber:
		for _, partition := range node.Partition {
			if volatile(partition) {
				return partition
			}
		}
		return volatileKey(node.Input)
	case plan.OffsetWindow:
		for _, partition := range node.Partition {
			if volatile(partition) {
				return partition
			}
		}
		return volatileKey(node.Input)
	case plan.Scalar:
		return volatileKey(node.Input)
	case plan.Aggregate:
		for _, key := range node.Keys {
			if key.Expr != nil && volatile(key.Expr) {
				return key.Expr
			}
		}
		return volatileKey(node.Input)
	case plan.Join:
		if node.On != nil && volatile(node.On) {
			return node.On
		}
		if key := volatileKey(node.Left); key != nil {
			return key
		}
		return volatileKey(node.Right)
	case plan.Union:
		for _, input := range node.Inputs {
			if key := volatileKey(input); key != nil {
				return key
			}
		}
	}
	return nil
}

// volatile reports whether an expression can have two values for one row.
func volatile(expression plan.Expr) bool {
	some := func(parts ...plan.Expr) bool {
		for _, part := range parts {
			if part != nil && volatile(part) {
				return true
			}
		}
		return false
	}
	switch node := expression.(type) {
	case plan.Call:
		switch strings.ToLower(node.Name) {
		case "current_date", "current_timestamp", "now":
			return true
		}
		return some(node.Args...)
	case plan.UDF:
		return node.Fn != nil && node.Fn.Volatile || some(node.Args...)
	case plan.Cast:
		return some(node.X)
	case plan.Unary:
		return some(node.X)
	case plan.Binary:
		return some(node.L, node.R)
	case plan.Between:
		return some(node.X, node.Lo, node.Hi)
	case plan.Like:
		return some(node.X, node.Pattern)
	case plan.In:
		return some(node.X) || some(node.List...)
	case plan.Case:
		for _, branch := range node.Whens {
			if some(branch.Cond, branch.Then) {
				return true
			}
		}
		return some(node.Operand, node.Else)
	}
	return false
}
