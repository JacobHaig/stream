package plan

import (
	"slices"
	"strings"

	"github.com/uhstray-io/stream/lineage"
	"github.com/uhstray-io/stream/row"
)

// mergeRules is the bound form of the merge rules of an AUTO CDC table
// (ON UPDATE SET and IGNORE NULL UPDATES, ADR-0037).
type mergeRules struct {
	// merge gives the row after an update: the event (source) with each
	// stored column that has a rule set to the rule's value over the row
	// before (target) and the event. Both are event rows.
	merge func(target, source row.Row) row.Row
	// from is, per stored column, where a rule takes its value from (for
	// lineage); a column with no rule has the zero colFrom.
	from []colFrom
}

// boundRule is one rule ready to run: the place of its column in the
// event row, and its value over the rule row (see bindMergeRules).
type boundRule struct {
	place  int
	value  func(row.Row) row.Value
	cast   func(row.Value) row.Value // nil when the value has the column's type
	coerce bool                      // COALESCE(source.c, target.c), the IGNORE NULL UPDATES rule
	target int                       // for coerce: the column's place in the rule row
}

// bindMergeRules binds and checks the merge rules of an AUTO CDC table
// whose events have the columns of events and whose stored columns are the
// event columns at stored. It returns nil when the table has no rule.
//
// A rule is bound against the rule row: the event's columns as source.c,
// then the stored columns as target.c. A rule must name a stored column
// that is not a key, at most once; it must say source or target for every
// column it reads; it must be a function of its inputs, so that a replay
// gives the same rows; and its type must be the column's.
func bindMergeRules(cdc *CDC, events rel, stored []int) (*mergeRules, error) {
	if len(cdc.OnUpdate) == 0 && !cdc.IgnoreNullUpdates {
		return nil, nil
	}
	width := events.width()
	ruleRel := rel{cols: make([]relCol, 0, width+len(stored))}
	for _, column := range events.cols {
		column.table, column.floor = MergeSource, nil
		ruleRel.cols = append(ruleRel.cols, column)
	}
	storedRel := rel{}
	for _, place := range stored {
		column := events.cols[place]
		column.table, column.floor = MergeTarget, nil
		ruleRel.cols = append(ruleRel.cols, column)
		storedRel.cols = append(storedRel.cols, column)
	}
	isKey := map[string]bool{}
	for _, key := range cdc.Keys {
		isKey[key] = true
	}
	rules := &mergeRules{from: make([]colFrom, len(stored))}
	var bound []boundRule
	ruled := make([]bool, len(stored))
	for _, rule := range cdc.OnUpdate {
		prefix := "ON UPDATE SET " + quoteIdent(rule.Column)
		index, err := storedRel.lookup(Col{Name: rule.Column})
		if err != nil {
			if _, inEvent := events.lookup(Col{Name: rule.Column}); inEvent == nil {
				err = bindErr("column %s is not stored in the table (see COLUMNS); a rule can only set a stored column", quoteIdent(rule.Column))
			}
			return nil, at(prefixed("ON UPDATE SET", err), rule.Pos)
		}
		if isKey[rule.Column] {
			return nil, at(bindErr("%s: %s is a key column; a rule cannot change a key", prefix, quoteIdent(rule.Column)), rule.Pos)
		}
		if ruled[index] {
			return nil, at(bindErr("%s: the column has two rules", prefix), rule.Pos)
		}
		ruled[index] = true
		var unqualified error
		walkExpr(rule.Value, func(part Expr) {
			if column, ok := part.(Col); ok && unqualified == nil && column.Table != MergeSource && column.Table != MergeTarget {
				unqualified = at(bindErr("%s: column %s: say which row it is from, %s.%s (the row before the event) or %s.%s (the event)",
					prefix, column, MergeTarget, quoteIdent(column.Name), MergeSource, quoteIdent(column.Name)), column.Pos)
			}
		})
		if unqualified != nil {
			return nil, unqualified
		}
		value, err := bindExpr(rule.Value, ruleRel)
		if err != nil {
			return nil, prefixed(prefix, err)
		}
		if value.volatile {
			return nil, at(bindErr("%s: %s is not a function of its inputs, so a replay could give other rows; a rule must give the same value for the same rows", prefix, rule.Value), firstPos(rule.Value))
		}
		column := storedRel.cols[index]
		cast, err := ruleCast(value, column, rule.Value)
		if err != nil {
			return nil, at(prefixed(prefix, err), firstPos(rule.Value))
		}
		bound = append(bound, boundRule{place: stored[index], value: value.eval, cast: cast})
		rules.from[index] = ruleFrom(rule.Value, ruleRel, width, stored, stored[index])
	}
	if cdc.IgnoreNullUpdates {
		for index, place := range stored {
			if !ruled[index] && !isKey[events.cols[place].name] {
				bound = append(bound, boundRule{place: place, coerce: true, target: width + index})
			}
		}
	}
	slices.SortFunc(bound, func(left, right boundRule) int { return left.place - right.place })
	rules.merge = func(target, source row.Row) row.Row {
		fixed := source
		if source.Len() > width {
			fixed = row.Project(source, span(0, width))
		}
		both := row.Concat(fixed, width, row.Project(target, stored))
		values := source.Values(nil, source.Len())
		for _, rule := range bound {
			if rule.coerce {
				if values[rule.place].IsNull() {
					values[rule.place] = both.Get(rule.target)
				}
				continue
			}
			value := rule.value(both)
			if rule.cast != nil {
				value = rule.cast(value)
			}
			values[rule.place] = value
		}
		return row.Make(values...)
	}
	return rules, nil
}

// ruleCast checks that a rule's value fits its column and returns the
// conversion it needs: none when the types are the same, and a range
// checked one into the column's DECIMAL type from another DECIMAL or a
// BIGINT. Any other pair is an error.
func ruleCast(value bexpr, column relCol, expression Expr) (func(row.Value) row.Value, error) {
	if value.kind == row.KindNull {
		return nil, nil
	}
	if column.kind == row.KindDecimal && (value.kind == row.KindDecimal || value.kind == row.KindInt) {
		if value.kind == row.KindDecimal && value.decimal == column.decimal {
			return nil, nil
		}
		target, text := column.decimal, str(expression)
		return func(result row.Value) row.Value {
			if result.IsNull() {
				return result
			}
			return castValueTo(result, row.KindDecimal, target, text)
		}, nil
	}
	if value.kind != column.kind {
		return nil, bindErr("the rule is %s and the column is %s; add a CAST", value.typ(), column.typ())
	}
	return nil, nil
}

// ruleFrom returns where a column with a rule takes its value from: its
// own event column, which the first event of a row stores as it is, and
// the event columns the rule reads, a stored column (target.c) counting
// as the event column it is stored from.
func ruleFrom(expression Expr, ruleRel rel, width int, stored []int, own int) colFrom {
	cols := append(exprCols(expression, ruleRel), own)
	for index, col := range cols {
		if col >= width {
			cols[index] = stored[col-width]
		}
	}
	slices.Sort(cols)
	cols = slices.Compact(cols)
	text := str(expression)
	from := colFrom{}
	for _, col := range cols {
		from.deps = append(from.deps, colDep{input: 0, col: col, how: lineage.Transform, text: text})
	}
	return from
}

// orderFreeRules reports whether the merge rules of an SCD type 1 table
// give a row that does not depend on the order of its events, so that
// the table can keep one row per key (dataflow.SCD1FoldStage, ADR-0048)
// and not every event. That holds when there is no delete rule (a late
// delete in the middle of a row needs the events after it), no IGNORE
// NULL UPDATES (the newest value that is not NULL needs the order), and
// every rule is one of: target.c (keep), GREATEST(target.c, source.c) and
// LEAST(target.c, source.c), in either order, for the rule's own column
// c. A column with no rule takes the newest event's value, which needs
// only the newest event.
func orderFreeRules(cdc *CDC) bool {
	if !hasMergeRules(cdc) || cdc.IgnoreNullUpdates || cdc.DeleteWhen != nil {
		return false
	}
	own := func(expression Expr, table, column string) bool {
		reference, ok := expression.(Col)
		return ok && reference.Table == table && strings.EqualFold(reference.Name, column)
	}
	for _, rule := range cdc.OnUpdate {
		if own(rule.Value, MergeTarget, rule.Column) {
			continue
		}
		call, ok := rule.Value.(Call)
		if !ok || len(call.Args) != 2 || !strings.EqualFold(call.Name, "greatest") && !strings.EqualFold(call.Name, "least") {
			return false
		}
		first, second := call.Args[0], call.Args[1]
		if !(own(first, MergeTarget, rule.Column) && own(second, MergeSource, rule.Column)) &&
			!(own(first, MergeSource, rule.Column) && own(second, MergeTarget, rule.Column)) {
			return false
		}
	}
	return true
}

// mergeText returns the merge rules of a table as SQL, for its definition:
// "IGNORE NULL UPDATES ON UPDATE SET a = ..., b = ...". It is "" when the
// table has none. The rules are in the order they are written.
func mergeText(cdc *CDC) string {
	var parts []string
	if cdc.IgnoreNullUpdates {
		parts = append(parts, "IGNORE NULL UPDATES")
	}
	if len(cdc.OnUpdate) > 0 {
		rules := make([]string, len(cdc.OnUpdate))
		for index, rule := range cdc.OnUpdate {
			rules[index] = rule.String()
		}
		parts = append(parts, "ON UPDATE SET "+strings.Join(rules, ", "))
	}
	return strings.Join(parts, " ")
}
