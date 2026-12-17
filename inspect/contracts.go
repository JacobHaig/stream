package inspect

import (
	"fmt"

	"github.com/uhstray-io/stream/internal/dataflow"
	"github.com/uhstray-io/stream/plan"
)

// contractWarnings says which tables of a preview break their contract in a
// way that stops a run: a row that breaks a contract which fails the epoch,
// or rows that share a declared key, whatever the contract's mode. The other
// rows a contract is about never got into the table.
func contractWarnings(program *plan.Program, graph *dataflow.Graph, result *dataflow.Result) []string {
	var warnings []string
	for _, info := range program.Tables() {
		table := graph.Table(info.Name)
		if info.Contract == nil || table == nil {
			continue
		}
		schema, rows := RowsOf(result.Output(table.ID()))
		if schema == nil {
			continue
		}
		var found plan.Violations
		if info.Contract.Mode == plan.ContractFail {
			_, found = info.Contract.CheckRows(info.Name, schema, rows)
		}
		keys := plan.NewKeyGuard(info.Name, info.Contract).Epoch()
		err := keys.Add(schema, rows)
		if err == nil {
			err = append(found, keys.Violations()...).Err()
		}
		if err != nil {
			warnings = append(warnings, fmt.Sprintf("a run would be refused if it ended with these rows: the contract of table %s is broken: %v", info.Name, err))
		}
	}
	return warnings
}
