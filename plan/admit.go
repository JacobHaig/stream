package plan

import (
	"fmt"

	"github.com/uhstray-io/stream/internal/dataflow"
	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/zset"
)

// admitRows gives the tables of a graph whose contract drops or quarantines
// rows that rule, so that the rows which break it get neither into the table
// nor to what reads it. It is part of building a graph, so that a preview
// lets in the rows a run does.
//
// A contract that fails the epoch changes no row. Who runs the graph checks
// the result against it.
func (program *Program) admitRows(graph *dataflow.Graph) {
	for _, info := range program.tables {
		name, contract := info.Name, info.Contract
		if contract == nil || contract.Mode == ContractFail {
			continue
		}
		if err := graph.Admit(name, dataflow.Admission{
			Holds: contract.Mode == ContractQuarantine,
			Judge: func(schema *row.Schema, changes zset.Batch[row.Row]) (zset.Batch[row.Row], map[int][]string) {
				_, violations := contract.CheckRows(name, schema, changes)
				return violations.Keep(changes), violations.Rules()
			},
		}); err != nil {
			// Compile refuses every contract that a table cannot act on.
			panic(fmt.Sprintf("plan: the contract of table %s: %v", name, err))
		}
	}
}

// contractChecks returns the conditions by which a contract keeps rows with
// this schema out of a table, one for each column, named as in the
// quarantine table.
func contractChecks(contract *Contract, schema *row.Schema) []Check {
	if contract == nil || contract.Mode == ContractFail {
		return nil
	}
	policy := Drop
	if contract.Mode == ContractQuarantine {
		policy = Quarantine
	}
	var checks []Check
	add := func(column, text string, part *Contract) {
		checks = append(checks, Check{Text: text, Expectation: "contract." + column, Policy: policy, holds: func(value row.Row) bool {
			_, violations := part.CheckRows("", schema, zset.Insert(value))
			return len(violations) == 0
		}})
	}
	for _, column := range contract.Columns {
		add(column.Name, column.String(), &Contract{Columns: []ContractColumn{column}, AllowRescued: true})
	}
	if _, present := schema.Index(row.RescuedColumn); present && !contract.AllowRescued {
		add(row.RescuedColumn, "no rescued data", &Contract{})
	}
	return checks
}
