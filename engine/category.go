package engine

import (
	"fmt"
	"strings"

	"github.com/uhstray-io/stream/plan"
	"github.com/uhstray-io/stream/row"
)

// Categories of a change (ADR-0035).
//
// Each table a definition change touches gets a category, as SQLMesh names
// them: the change is direct when the table's own definition changed and
// indirect when only something upstream did; it is non-breaking when the
// table keeps its stored rows on the columns it had, and breaking when they
// can change. A table keeps its rows when its own change at most adds
// columns or changes checks that only report (plan.Shape), and every input
// that changed keeps its rows too.
//
// An indirectly non-breaking table whose schema is the same gets
// DecisionKeep: it is not computed again, and keeps its rows and operator
// state. So does a table whose own change is only in checks that report
// (ActionCheckOnly), unless it is an AUTO CDC table: the engine measures
// those checks over its stored rows instead. Its inputs give it the same rows as before on the columns it
// reads, so its state still fits, and in the recompute it takes in the
// epoch's new data only (runSkipping).

// classify sets the action and the category of a decision for a table of a
// pipeline that has committed, and may turn a recompute into DecisionKeep.
// rowsStay holds, for the tables before this one, whether their stored rows
// stay. It returns whether this table's stored rows stay.
func classify(change *TableChange, table *plan.TableInfo, prog *program, stored map[string]tableMeta, rowsStay map[string]bool) bool {
	change.Action = actionOf(change.Decision)
	meta, known := stored[table.Name]
	if !known {
		change.Action = ActionCreate
		return false
	}
	switch change.Decision {
	case DecisionUnchanged, DecisionSchemaGrew:
		return true
	}
	direct := meta.Definition != table.Definition
	schemaChanged, stay := keepsRows(table, meta, prog, stored, rowsStay, direct)
	switch {
	case direct && stay:
		change.Category = CategoryDirectlyNonBreaking
	case direct:
		change.Category = CategoryDirectlyBreaking
	case stay:
		change.Category = CategoryIndirectlyNonBreaking
	default:
		change.Category = CategoryIndirectlyBreaking
	}
	if change.Decision != DecisionRecompute || !stay {
		return stay
	}
	switch {
	case direct && !schemaChanged && table.Shape.OnlyChecks(meta.Shape) && !isCDC(table.Kind):
		change.Decision, change.Action = DecisionKeep, ActionCheckOnly
		change.Reason = checkOnlyReason
	case direct && !schemaChanged && table.Shape.OnlyChecks(meta.Shape):
		change.Action = ActionCheckOnly
		change.Reason = "only checks that report changed: the rows stay; the checks of an AUTO CDC table read its change events, so the table is computed again to check them"
	case direct:
		change.Reason = "definition changed, but it only adds columns: the other columns keep their values"
	case !schemaChanged:
		change.Decision, change.Action = DecisionKeep, ActionKeep
		change.Reason = fmt.Sprintf("an input changed (%s), but not the rows this table reads", strings.Join(changedInputs(prog, stored, table), ", ")) + keptNote
	default:
		change.Reason = fmt.Sprintf("an input changed (%s) and adds columns to this table: it is computed again to fill them; the other columns keep their values",
			strings.Join(changedInputs(prog, stored, table), ", "))
	}
	return true
}

// checkOnlyReason is the reason of a table whose checks that only report
// changed, and nothing else: it keeps its rows and state, and the engine
// measures those checks over its stored rows (measureCheckOnly).
const checkOnlyReason = "only checks that report changed: the rows and state stay, and the checks are measured over the stored rows" + keptNote

// isCDC reports whether a table is an AUTO CDC table, whose expectations
// read the change events and not the stored rows.
func isCDC(kind plan.TableKind) bool { return kind == plan.AutoCDC || kind == plan.AutoCDCHistory }

// keptNote ends the reason of DecisionKeep.
const keptNote = ": it keeps its rows and is not computed again"

// keepsRows reports whether a table keeps its stored rows on the columns
// it had: its own change keeps rows (plan.Shape.KeepsRows), its schema at
// most grows, it has no lookup join (whose recompute joins old rows with
// the right side as it is now), and every input table that changed keeps
// its rows. schemaChanged says that its schema is not the stored one.
func keepsRows(table *plan.TableInfo, meta tableMeta, prog *program, stored map[string]tableMeta, rowsStay map[string]bool, direct bool) (schemaChanged, stay bool) {
	changes, impact := schemaChanges(meta.Schema, table.Schema, !direct)
	schemaChanged = len(changes) > 0
	if impact > row.ImpactAppend || !table.Shape.KeepsRows(meta.Shape) || hasLookup(table.Explain) {
		return schemaChanged, false
	}
	for _, input := range table.Inputs {
		if prog.table(input) == nil {
			continue // a source: its description is in the shape
		}
		if !rowsStay[input] {
			return schemaChanged, false
		}
	}
	return schemaChanged, true
}

// keepAllTheSame turns DecisionKeep back into a recompute when the
// recompute could not keep a table: one with refresh_policy =
// new_data_only takes the history apart from the new data in a way that
// does not keep tables (runNewDataApart), and a recomputed table with a
// lookup join must read its whole history in one pass to join every row
// with the right side as it is now.
func keepAllTheSame(prog *program, changes []TableChange) {
	why := ""
	for _, table := range prog.tables {
		if plan.RefreshPolicy(table.Properties[plan.RefreshPolicyProperty]) == plan.RefreshNewDataOnly {
			why = fmt.Sprintf("table %s has %s = %s", table.Name, plan.RefreshPolicyProperty, plan.RefreshNewDataOnly)
			break
		}
	}
	for _, change := range changes {
		if table := prog.table(change.Table); why == "" && change.Decision == DecisionRecompute && table != nil && hasLookup(table.Explain) {
			why = fmt.Sprintf("table %s is computed again and has a lookup join", change.Table)
		}
	}
	if why == "" {
		return
	}
	for index, change := range changes {
		if change.Decision == DecisionKeep {
			changes[index].Decision = DecisionRecompute
			if change.Action != ActionCheckOnly {
				changes[index].Action = ActionRecompute
			}
			changes[index].Reason = strings.TrimSuffix(change.Reason, keptNote) + "; it is computed again all the same, because " + why
		}
	}
}
