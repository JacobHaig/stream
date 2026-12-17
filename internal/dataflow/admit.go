package dataflow

import (
	"fmt"

	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/zset"
)

// Which rows a table lets in.
//
// A data contract can say of a single row that it may not be in the table.
// The table acts on that inside the graph, so what it passes on is what it
// stores: a table that reads it, its gates and its sinks see only the rows
// that were let in.
//
// The verdict depends on the row alone. So a change that takes a row out is
// judged as the one that added it was: a row that was let in can leave, and
// one that was not has nothing to take back. In the terms of a Z-set the rule
// is a filter, which is linear. The output over any epochs, pieces or
// recomputes adds up to the rows of the whole input that keep the rule.

// Admission is a rule on the single rows of a table.
type Admission struct {
	// Judge returns the changes that may go on, and the names of the rules
	// each other one broke, by its position in changes. It may not change
	// the batch, and what it says of a row may depend on nothing else.
	Judge func(schema *row.Schema, changes zset.Batch[row.Row]) (admitted zset.Batch[row.Row], broken map[int][]string)
	// Holds keeps the rows that are not let in for the quarantine table
	// (Quarantined). Otherwise they are left out.
	Holds bool
}

// Admit gives a table a rule on its rows. Call it before the graph runs.
//
// A table that stores the rows that enter it judges them as they enter,
// behind its expectations. An AUTO CDC table judges the rows it stores, which
// are not the events that enter it. It can hold none back, because a
// quarantine table has the columns of what enters.
func (graph *Graph) Admit(table string, admission Admission) error {
	rowTable, dynamic := graph.Table(table).(*RowTable)
	if !dynamic {
		return fmt.Errorf("dataflow: %s has no dynamic table %s to judge the rows of", graph.name, table)
	}
	inner, plain := rowTable.table.(*TableNode[row.Row, row.Row])
	if !plain {
		return fmt.Errorf("dataflow: table %s does not store rows its rules can judge", table)
	}
	if !inner.stage.stateful() {
		rowTable.holds = admission.Holds
		inner.judgeEntering = func(changes zset.Batch[row.Row]) (zset.Batch[row.Row], map[int][]string) {
			admitted, broken := admission.Judge(rowTable.InputSchema(), changes)
			if !admission.Holds {
				broken = nil
			}
			return admitted, broken
		}
		return nil
	}
	if admission.Holds {
		return fmt.Errorf("dataflow: table %s cannot hold back the rows it stores: its quarantine table has the columns of the events it reads", table)
	}
	inner.judgeStored = func(changes zset.Batch[row.Row]) zset.Batch[row.Row] {
		admitted, _ := admission.Judge(rowTable.OutputSchema(), changes)
		return admitted
	}
	return nil
}

// admit applies the table's Admission to what its expectations let through.
func (n *TableNode[I, O]) admit(changes zset.Batch[I]) zset.Batch[I] {
	if n.judgeEntering == nil || len(changes) == 0 {
		return changes
	}
	admitted, broken := n.judgeEntering(changes)
	if len(broken) == 0 {
		return admitted
	}
	for index, change := range changes {
		rules := broken[index]
		if len(rules) == 0 {
			continue
		}
		input := index
		if n.passedAt != nil {
			input = n.passedAt[index]
		}
		n.held = append(n.held, Quarantined{Row: change.Row, Weight: change.Weight, Rules: rules, input: input})
	}
	return admitted
}
