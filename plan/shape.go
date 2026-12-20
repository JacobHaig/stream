package plan

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"slices"
	"strings"
)

// Shape is a table's definition taken apart, so that a plan can tell a
// change that keeps every stored row from one that does not (ADR-0035).
// Each part is a digest of normalized text, as the fingerprint is.
//
// A change that keeps the Rows part, the Sources part and every one of the
// Columns, and only adds columns or changes Checks, leaves the rows of the
// old columns as they were, given the same input rows.
type Shape struct {
	// Rows is the part that decides which rows the table has: its kind,
	// its query without its output list (the input, joins, filters and
	// grouping), its watermark, time to live, gates, CDC and contract,
	// and the expectations that can drop or stop a row.
	Rows string `json:"rows"`
	// Columns are the entries of the output list, one digest each and
	// sorted: an expression with its name, or a star as it is written.
	// A query that is not a SELECT list over its input (a DISTINCT, a
	// union, a filter over a grouping) has none: all of it is in Rows.
	Columns []string `json:"columns,omitempty"`
	// Checks are the expectations that only report a row (the warn
	// policy; in SQL, no ON VIOLATION clause): they never change which
	// rows the table holds.
	Checks string `json:"checks,omitempty"`
	// Sources are the sources the table reads, as the fingerprint
	// describes them.
	Sources string `json:"sources,omitempty"`
}

// KeepsRows reports whether a table of this shape holds what a table of
// the shape before held, on the columns that one had, when it reads the
// same rows: the Rows and Sources parts are the same, and every column of
// before is still there. Added columns and changed checks keep rows.
func (shape *Shape) KeepsRows(before *Shape) bool {
	if shape == nil || before == nil || shape.Rows != before.Rows || shape.Sources != before.Sources {
		return false
	}
	for _, column := range before.Columns {
		if _, found := slices.BinarySearch(shape.Columns, column); !found {
			return false
		}
	}
	return true
}

// OnlyChecks reports whether the shape differs from before in its checks
// alone.
func (shape *Shape) OnlyChecks(before *Shape) bool {
	return shape.KeepsRows(before) && slices.Equal(shape.Columns, before.Columns) && shape.Checks != before.Checks
}

// shape takes the definition of a table apart (see Shape).
func (compiling *compiler) shape(state *tableState) *Shape {
	table := state.def
	rows, columns := splitQuery(table.Query)
	reportOnly := func(expectation Expectation) bool { return expectation.Policy == Warn }
	rowsText := definitionOf(table, rows, func(expectation Expectation) bool { return !reportOnly(expectation) })
	var checks strings.Builder
	for _, expectation := range table.Expectations {
		if reportOnly(expectation) {
			fmt.Fprintf(&checks, "EXPECT %s: %s\n", quoteIdent(expectation.Name), str(expectation.Cond))
		}
	}
	mask := func(text string) string { return text }
	if compiling.p.Mask != nil {
		mask = compiling.p.Mask
	}
	shape := &Shape{Rows: digest(mask(rowsText)), Sources: digest(compiling.sourceText(state))}
	if checks.Len() > 0 {
		shape.Checks = digest(mask(checks.String()))
	}
	for _, column := range columns {
		shape.Columns = append(shape.Columns, digest(mask(column)))
	}
	slices.Sort(shape.Columns)
	return shape
}

// sourceText describes the sources a table reads, as its fingerprint
// does.
func (compiling *compiler) sourceText(state *tableState) string {
	var text strings.Builder
	reads := slices.Clone(state.reads)
	slices.Sort(reads)
	for _, name := range reads {
		if known := compiling.tables[name]; known != nil && known.info != nil {
			continue
		}
		fmt.Fprintf(&text, "source %s", name)
		if described := compiling.sources[name]; described != nil {
			if stringer, ok := described.src.(fmt.Stringer); ok {
				fmt.Fprintf(&text, " %s", stringer.String())
			}
			// The watermark of another pipeline's table decides which rows
			// the source lets through (ADR-0041), so a change to it does
			// not keep rows.
			if described.mark != nil {
				fmt.Fprintf(&text, " watermark %s", described.mark.part.column)
			}
		}
		text.WriteString("\n")
	}
	return text.String()
}

// splitQuery splits a query into the text of what decides its rows and the
// entries of its output list. A plain scan is SELECT * over itself. A
// grouping's keys decide its rows, so they are in both parts. A filter over
// one of these keeps its output list: its condition can name only the
// columns that list had, whose entries a change that keeps rows keeps.
func splitQuery(query Node) (rows string, columns []string) {
	switch node := deref(query).(type) {
	case Filter:
		if rows, columns = splitQuery(node.Input); columns == nil {
			return nodeString(query), nil
		}
		return rows + " WHERE " + str(node.Cond), columns
	case Scan:
		return "SELECT FROM " + nodeString(node), []string{"*"}
	case Project:
		for _, item := range node.Items {
			columns = append(columns, item.String())
		}
		return "SELECT FROM " + nodeString(node.Input), columns
	case Aggregate:
		var keys []string
		for _, key := range node.Keys {
			keys = append(keys, str(key.Expr))
			columns = append(columns, key.String())
		}
		for _, aggregate := range node.Aggs {
			columns = append(columns, aggregate.String())
		}
		return "SELECT FROM " + nodeString(node.Input) + " GROUP BY " + strings.Join(keys, ", "), columns
	}
	return nodeString(query), nil
}

func digest(text string) string {
	sum := sha256.Sum256([]byte(text))
	return hex.EncodeToString(sum[:12])
}
