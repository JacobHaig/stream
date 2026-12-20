package engine

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/uhstray-io/stream/plan"
)

// Backfill updates (ADR-0031).
//
// A backfill adds the input of another parameter value, such as the files
// of another day, to a pipeline's tables. Its definition is the
// pipeline's own SQL with that value, and plan.Pipeline.Backfill marks it.
// The engine runs it with the pipeline's checkpoints, tables and state,
// and with three rules:
//
//   - Only the sources named in Backfill.Reads read new input. The caller
//     names them apart from the pipeline's own sources, so their offsets
//     and their checkpoint areas are their own.
//   - Every other source is held: the epoch plans it from its offset to
//     the same offset, so it reads nothing, and the pipeline's own updates
//     find it where they left it.
//   - Every table keeps the fingerprint and the definition its checkpoint
//     holds. Only the schemas are compared, and every table must be
//     unchanged. So the backfill's rows are new data to every table, and
//     neither the backfill nor the update after it recomputes anything.
//
// The offset log carries the offsets of the sources the running
// definition does not have (runner.plan), so the pipeline's sources keep
// their offsets while a backfill runs, and the backfill's sources keep
// theirs after it: a place read once is not read again.

// keepStoredDefinitions returns copies of a backfill's tables, each with
// the fingerprint and the definition its checkpoint holds. A table the
// checkpoint does not hold keeps its own, and checkBackfill refuses it.
func keepStoredDefinitions(tables []*plan.TableInfo, stored map[string]tableMeta) []*plan.TableInfo {
	out := make([]*plan.TableInfo, len(tables))
	for index, table := range tables {
		kept := *table
		if meta, ok := stored[table.Name]; ok {
			kept.Fingerprint, kept.Definition = meta.Fingerprint, meta.Definition
		}
		out[index] = &kept
	}
	return out
}

// backfillChanges returns the decisions of a backfill's tables, which keep
// their stored definitions, against the stored ones.
func backfillChanges(tables []*plan.TableInfo, stored map[string]tableMeta) []TableChange {
	changes, _, _ := decide(&program{tables: keepStoredDefinitions(tables, stored)}, stored, true)
	return changes
}

// checkBackfill refuses a backfill that cannot leave every table as the
// pipeline defines it.
func checkBackfill(pipeline string, changes []TableChange, committed bool) error {
	if !committed {
		return permanent(fmt.Errorf("pipeline %s: a backfill adds to the tables of the pipeline, which has not committed an update yet; run the pipeline first", pipeline))
	}
	var refused []string
	for _, change := range changes {
		if change.Decision != DecisionUnchanged {
			refused = append(refused, fmt.Sprintf("table %s: %s (%s)", change.Table, change.Decision, change.Reason))
		}
	}
	if len(refused) > 0 {
		return permanent(fmt.Errorf("pipeline %s: a backfill must leave every table as the pipeline defines it, but %s", pipeline, strings.Join(refused, "; ")))
	}
	return nil
}

// PlanBackfill returns what a backfill definition does to each table of
// the pipeline, given its latest commit under the checkpoint location url:
// DecisionUnchanged for a table the backfill can add to, and another
// decision, with its reason, for a table that refuses the backfill. It
// returns an error when the pipeline has not committed an update.
func PlanBackfill(ctx context.Context, url, pipeline string, prog *plan.Program) ([]TableChange, error) {
	if prog == nil {
		return nil, fmt.Errorf("engine: pipeline %s: missing compiled program", pipeline)
	}
	stored, found, err := storedTables(ctx, url, pipeline)
	if err != nil {
		return nil, err
	}
	if !found {
		return nil, checkBackfill(pipeline, nil, false)
	}
	return backfillChanges(prog.Tables(), stored), nil
}

// holds reports whether the program holds a source: a backfill reads only
// the sources it names.
func (prog *program) holds(source string) bool {
	return prog != nil && prog.backfill != nil && !slices.Contains(prog.backfill.Reads, source)
}

// backfillOf returns the backfill mark of a definition, or nil.
func backfillOf(pipeline Pipeline) *plan.Backfill {
	planned, ok := pipeline.(planPipeline)
	if !ok {
		return nil
	}
	logical, err := planned.Plan()
	if err != nil || logical == nil {
		return nil
	}
	return logical.Backfill
}
