package cli

import (
	"fmt"
	"strings"

	"github.com/uhstray-io/stream/plan"
)

// stateWarnings warns about every table whose query keeps state that grows
// with every input row: a join, a DISTINCT, or a MIN, MAX or DISTINCT
// aggregate. Such state is held in memory and has no bound while the input
// grows, so a long-running pipeline can run out of memory. State that a
// watermark or a time to live bounds does not grow so, and gets no
// warning; nor does a table that sets state.expected_rows, which has said
// its inputs stay small.
func stateWarnings(rep report) []string {
	var out []string
	for _, pipeline := range rep.Pipelines {
		for _, table := range pipeline.Tables {
			if table.ExpectedStateRows > 0 {
				continue
			}
			var growing []string
			for _, state := range table.State {
				if state.GrowsWithInput {
					growing = append(growing, fmt.Sprintf("%s %s keeps %s", state.Operator, state.Detail, state.Keeps))
				}
			}
			if len(growing) == 0 {
				continue
			}
			out = append(out, fmt.Sprintf("pipeline %s: table %s keeps state in memory that grows with every input row (%s). "+
				"It has no bound while the input grows. Declare a WATERMARK on the streaming table it reads "+
				"and group or join on that time; for a DISTINCT without a time, give it a time to live with "+
				"TBLPROPERTIES ('%s' = '<interval>'); or if the inputs stay small, say so with "+
				"TBLPROPERTIES ('%s' = '<rows>')",
				pipeline.Name, table.Name, strings.Join(growing, "; "), plan.StateTTLProperty, plan.ExpectedRowsProperty))
		}
	}
	return out
}

// printState prints a table's stateful operators, one line each.
func printState(env *Env, table tableReport) {
	for _, state := range table.State {
		line := fmt.Sprintf("%s %s: keeps %s", state.Operator, state.Detail, state.Keeps)
		switch {
		case state.BoundBy != "":
			line += env.style(ansiDim, " (bounded by the watermark on "+state.BoundBy+")")
		case state.TTL != "" && state.Operator == "auto cdc":
			line += env.style(ansiDim, " (a deleted key is forgotten after "+state.TTL+")")
		case state.TTL != "":
			line += env.style(ansiDim, " (bounded by a time to live of "+state.TTL+")")
		case state.GrowsWithInput && table.ExpectedStateRows > 0:
			line += env.style(ansiDim, fmt.Sprintf(" (grows with the input; expected at most %d rows)", table.ExpectedStateRows))
		case state.GrowsWithInput:
			line += env.style(ansiYellow, " (grows with every input row)")
		}
		fmt.Fprintf(env.Stdout, "    state     %s\n", line)
	}
}

// printWatermarks prints where each watermark that reaches a table comes
// from, one line each.
func printWatermarks(env *Env, table tableReport) {
	for _, mark := range table.Watermarks {
		var from string
		switch {
		case mark.Pipeline != "":
			from = fmt.Sprintf("declared on %s.%s by pipeline %s; read with each version of that table (source %s)",
				mark.Table, mark.Column, mark.Pipeline, mark.Source)
		case mark.Table == table.Name:
			from = "declared on this table"
		default:
			from = "declared on table " + mark.Table + " of this pipeline"
		}
		fmt.Fprintf(env.Stdout, "    watermark %s %s\n", mark.Name, env.style(ansiDim, "("+from+")"))
	}
}
