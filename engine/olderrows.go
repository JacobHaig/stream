package engine

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/uhstray-io/stream/internal/dataflow"
	"github.com/uhstray-io/stream/plan"
	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/zset"
)

// Tables that hold rows of an earlier definition.
//
// With refresh_policy = new_data_only a table keeps its stored rows when its
// definition changes. What it holds is then no longer what its query gives
// over the whole input. A view whose query takes a row back can so be told
// to take out a row that it never had, because the earlier definition kept
// it out. Doing that would leave a weight of -1, and the table could not be
// read any more.
//
// Such a table is marked in the commit record (tableMeta.OlderRows). An
// epoch takes out of a marked table only what the table held before it. The
// rows of the earlier definition that nothing takes out stay. The mark does
// not depend on the policy, which can be removed at any time without a
// recompute. It ends when the table is recomputed or refreshed.
//
// An operator below can be in the same position, and has no such record: a
// count that never saw a row cannot tell that it has to leave it alone. So
// a change that would let such a row reach an operator that keeps its state
// is refused before anything is written (checkKeptState, checkGivenRows).
//
// The gates of a table measure what it holds, so they can follow it. They
// measure the stored rows again when the table keeps them over a change
// (measureStored), and a row that is left out is left out of their figures.

// olderRows returns which tables hold rows of an earlier definition once
// the next epoch commits. stored is what the last commit says of the tables,
// and epoch the recompute under way, if it is one.
func olderRows(prog *program, stored map[string]tableMeta, epoch *recomputing) map[string]bool {
	older := map[string]bool{}
	if !prog.dynamic || len(stored) == 0 {
		return older // the first epoch, or the first after a full refresh
	}
	for _, info := range prog.tables { // each after the tables it reads
		before, known := stored[info.Name]
		fromOlder := slices.ContainsFunc(info.Inputs, func(input string) bool { return older[input] })
		switch {
		case epoch != nil && epoch.recompute(info.Name):
			// From the history of the sources, or from what the tables it
			// reads hold.
			older[info.Name] = epoch.partial && fromOlder
		case !known:
			older[info.Name] = true // a new table that starts with new data
		case before.Fingerprint == info.Fingerprint:
			older[info.Name] = before.OlderRows
		default:
			// The tables of a recompute run over the history under the new
			// definition, also those that keep their rows.
			older[info.Name] = before.OlderRows || epoch != nil || fromOlder || plan.LetsInMore(before.Definition, info.Definition)
		}
	}
	return older
}

// withoutNeverHad returns the changes of an ordinary epoch, with nothing
// taken out of a marked table that the table did not hold.
func (run *runner) withoutNeverHad(ctx context.Context, epoch uint64, result *dataflow.Result, changes func(dataflow.Table) any) (func(dataflow.Table) any, error) {
	left := map[string]dataflow.RowBatch{}
	for _, table := range run.g.Tables() {
		name := table.Name()
		if !run.older[name] {
			continue
		}
		computed, err := rowsOf(result, table)
		if err != nil {
			return nil, err
		}
		takenOut := released{}
		if takenOut.add(computed.Rows); len(takenOut) == 0 {
			continue
		}
		change := changes(table).(dataflow.RowBatch)
		change.Rows = zset.Consolidate(slices.Clone(change.Rows))
		absent, err := takenOut.neverHeld(ctx, name, run.writers[name], epoch, change.Schema, func(visit func(zset.Batch[row.Row])) error {
			visit(change.Rows)
			return nil
		})
		if err != nil {
			return nil, err
		}
		change.Rows = without(change.Rows, absent)
		leftOut(table, absent)
		left[name] = change
	}
	if len(left) == 0 {
		return changes, nil
	}
	return func(table dataflow.Table) any {
		if change, ok := left[table.Name()]; ok {
			return change
		}
		return changes(table)
	}, nil
}

// leftOut tells the gates of a table that it keeps rows its query took out,
// because it never held them.
func leftOut(table dataflow.Table, absent map[row.Row]int64) {
	if rowTable, ok := table.(*dataflow.RowTable); ok {
		changes := make(zset.Batch[row.Row], 0, len(absent))
		for content, copies := range absent {
			changes = append(changes, zset.Change[row.Row]{Row: content, Weight: -copies})
		}
		rowTable.LeftOut(changes)
	}
}

// measureKept makes the gates of each table that has a new definition and
// keeps its rows measure those rows. It is for an epoch that recomputes
// nothing, before its graph runs. The figures the gates have may be of other
// rules than they have now. The table's state is then written in full, also
// when the epoch brings it no rows: its files hold the figures from before.
func (run *runner) measureKept(ctx context.Context) error {
	for _, info := range run.prog.tables {
		if before, known := run.meta[info.Name]; known && before.Definition != info.Definition {
			table := run.g.Table(info.Name)
			if err := run.measureStored(ctx, table); err != nil {
				return err
			}
			run.manifest = run.manifest.without(table.ID())
		}
	}
	return nil
}

// measureStored makes the gates of a table measure what it held at the last
// committed epoch. It reads the table a block at a time, and not at all if
// the table has no gates.
func (run *runner) measureStored(ctx context.Context, table dataflow.Table) error {
	rowTable, ok := table.(*dataflow.RowTable)
	if !ok || !rowTable.Gated() {
		return nil
	}
	name := table.Name()
	reader, ok := run.writers[name].(priorRows)
	if !ok {
		return permanent(fmt.Errorf("table %s: its storage cannot read what it held before an epoch, which its gates need after a new definition", name))
	}
	if err := rowTable.MeasureStored(func(visit func(zset.Batch[row.Row]) error) error {
		return reader.EachBefore(ctx, run.epoch+1, rowTable.RowSchema(), visit)
	}); err != nil {
		return fmt.Errorf("table %s: measure its gates over the rows of epoch %d: %w", name, run.epoch, err)
	}
	return nil
}

// checkKeptState fails if the state the operators keep does not go with a
// definition that changed, because a row can now reach one of them to be
// taken back that the earlier definition kept from it. It is for a start
// that recomputes nothing: every table that changed has new_data_only.
func checkKeptState(prog *program, graph *dataflow.Graph, stored map[string]tableMeta) error {
	if !prog.dynamic {
		return nil
	}
	own, adds := owners(graph), graph.AddsOnly()
	var unsafe []string
	for _, table := range graph.Tables() {
		info := prog.table(table.Name())
		before, known := stored[table.Name()]
		if info == nil || !known || !plan.LetsInMore(before.Definition, info.Definition) {
			continue // a new operator has no state to restore, which fails by itself
		}
		affected := map[string]bool{}
		if plan.QueryChanged(before.Definition, info.Definition) {
			for _, node := range graph.Nodes() {
				if own[node.ID()] == info.Name && node.ID() != table.ID() && node.Stateful() &&
					slices.ContainsFunc(node.Inputs(), func(input dataflow.NodeID) bool { return !adds[input] }) {
					affected[info.Name] = true
				}
			}
		}
		if !adds[table.ID()] {
			maps.Copy(affected, statefulBelow(graph, own, table.ID(), nil))
		}
		if len(affected) > 0 {
			unsafe = append(unsafe, fmt.Sprintf("table %s has a new definition that may let in rows the earlier one kept out, and keeps its stored rows and state (%s = %s). "+
				"When it takes such a row back, the state of %s has never seen that row, and the result would be wrong",
				info.Name, plan.RefreshPolicyProperty, plan.RefreshNewDataOnly, tableNames(affected)))
		}
	}
	if len(unsafe) == 0 {
		return nil
	}
	return permanent(fmt.Errorf("%s. Nothing was written. Undo the change, or remove %s = %s from every table named here as affected so that it is recomputed, or run a full refresh",
		strings.Join(unsafe, "; "), plan.RefreshPolicyProperty, plan.RefreshNewDataOnly))
}

// checkGivenRows fails if a recompute would build the state of an operator
// from the rows a marked table holds. What that table passes on later can
// take back rows that are not among them.
func (epoch *recomputing) checkGivenRows(stored map[string]tableMeta) error {
	if !epoch.partial {
		return nil // every operator sees the history
	}
	adds := epoch.flow.AddsOnly()
	for _, table := range epoch.flow.Tables() {
		if epoch.redo[table.Name()] || !stored[table.Name()].OlderRows || adds[table.ID()] {
			continue
		}
		if affected := statefulBelow(epoch.flow, epoch.own, table.ID(), epoch.redo); len(affected) > 0 {
			return permanent(fmt.Errorf("%s would be computed from the stored rows of table %s, which kept rows of an earlier definition (%s = %s). "+
				"When %s takes back a row that is not among them, the result would be wrong. Nothing was written. Undo the change, or run a full refresh",
				tableNames(affected), table.Name(), plan.RefreshPolicyProperty, plan.RefreshNewDataOnly, table.Name()))
		}
	}
	return nil
}

// statefulBelow returns the tables whose computation keeps state about the
// rows that a table passes on. It goes through operators and tables that
// treat each row by itself, and no further than the first that keeps state.
// The gates of a table are no such state, because they follow what it holds.
// If only is not nil, it stays among the tables in it.
func statefulBelow(graph *dataflow.Graph, own []string, from dataflow.NodeID, only map[string]bool) map[string]bool {
	affected := map[string]bool{}
	reached := map[dataflow.NodeID]bool{from: true}
	for _, node := range graph.Nodes() { // each after its inputs
		name := own[node.ID()]
		if (only != nil && !only[name]) || !slices.ContainsFunc(node.Inputs(), func(input dataflow.NodeID) bool { return reached[input] }) {
			continue
		}
		stateful := node.Stateful()
		if table, ok := node.(*dataflow.RowTable); ok {
			stateful = table.KeepsState()
		}
		if stateful {
			affected[name] = true
		} else {
			reached[node.ID()] = true
		}
	}
	return affected
}

func tableNames(names map[string]bool) string {
	if len(names) == 1 {
		for name := range names {
			return "table " + name
		}
	}
	return "tables " + strings.Join(slices.Sorted(maps.Keys(names)), ", ")
}
