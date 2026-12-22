package plan

import (
	"fmt"
	"maps"
	"slices"
	"sort"
	"strings"
)

// Format returns a canonical, indented text of a logical plan tree: one
// operator per line with its expressions. Equal plans give equal text, so
// tests use it to compare what the two front ends build. Sources print as
// their String method if they have one, else as their name.
func Format(n Node) string {
	var b strings.Builder
	formatNode(&b, n, 0)
	return b.String()
}

// FormatPipeline returns the canonical text of every table of a pipeline,
// sorted by name.
func FormatPipeline(p *Pipeline) string {
	tables := append([]*Table{}, p.Tables...)
	sort.Slice(tables, func(i, j int) bool { return tables[i].Name < tables[j].Name })
	var b strings.Builder
	for _, t := range tables {
		b.WriteString(FormatTable(t))
	}
	return b.String()
}

// FormatTable returns the canonical text of one table definition.
func FormatTable(t *Table) string {
	var b strings.Builder
	fmt.Fprintf(&b, "table %s %s\n", t.Name, kindText(t.Kind))
	for _, e := range t.Expectations {
		fmt.Fprintf(&b, "  expect %s %s on violation %s\n", e.Name, formatExpr(e.Cond), policyText(e.Policy))
	}
	for _, gate := range t.Gates {
		fmt.Fprintf(&b, "  gate %s %s %s\n", gate.Name, formatExpr(gate.Cond), GradingText(gate.Grading))
	}
	if t.Watermark != nil {
		if t.Watermark.Lag > 0 {
			fmt.Fprintf(&b, "  watermark for %s delay %d\n", t.Watermark.Column, t.Watermark.Lag)
		} else {
			fmt.Fprintf(&b, "  watermark for %s delay %s\n", t.Watermark.Column, t.Watermark.Delay)
		}
	}
	if c := t.CDC; c != nil {
		fmt.Fprintf(&b, "  keys (%s) sequence by %s", strings.Join(c.Keys, ", "), formatExpr(c.Sequence))
		if c.DeleteWhen != nil {
			fmt.Fprintf(&b, " delete when %s", c.DeleteWhen)
		}
		if len(c.Columns) > 0 {
			fmt.Fprintf(&b, " columns (%s)", strings.Join(c.Columns, ", "))
		}
		if len(c.Except) > 0 {
			fmt.Fprintf(&b, " columns * except (%s)", strings.Join(c.Except, ", "))
		}
		if c.IgnoreNullUpdates {
			b.WriteString(" ignore null updates")
		}
		for index, rule := range c.OnUpdate {
			if index == 0 {
				b.WriteString(" on update set ")
			} else {
				b.WriteString(", ")
			}
			fmt.Fprintf(&b, "%s = %s", rule.Column, formatExpr(rule.Value))
		}
		b.WriteString("\n")
	}
	if t.Comment != "" {
		fmt.Fprintf(&b, "  comment %q\n", t.Comment)
	}
	if t.Location != "" {
		fmt.Fprintf(&b, "  location %s\n", t.Location)
	}
	for _, k := range slices.Sorted(maps.Keys(t.Properties)) {
		fmt.Fprintf(&b, "  property %s = %s\n", k, t.Properties[k])
	}
	formatNode(&b, t.Query, 1)
	return b.String()
}

func kindText(k TableKind) string {
	switch k {
	case StreamingTable:
		return "STREAMING TABLE"
	case MaterializedView:
		return "MATERIALIZED VIEW"
	case AutoCDC:
		return "AUTO CDC SCD1"
	case AutoCDCHistory:
		return "AUTO CDC SCD2"
	}
	return fmt.Sprintf("kind(%d)", int(k))
}

func policyText(p Policy) string {
	switch p {
	case Drop:
		return "DROP ROW"
	case Fail:
		return "FAIL UPDATE"
	case Quarantine:
		return "QUARANTINE"
	}
	return "WARN"
}

func formatExpr(e Expr) string {
	if e == nil {
		return "<nil>"
	}
	return e.String()
}

func items(its []Item) string {
	parts := make([]string, len(its))
	for i, it := range its {
		parts[i] = it.String()
	}
	return strings.Join(parts, ", ")
}

func formatNode(b *strings.Builder, n Node, depth int) {
	pad := strings.Repeat("  ", depth)
	switch n := n.(type) {
	case nil:
		b.WriteString(pad + "<nil>\n")
	case Scan:
		alias := ""
		if n.Alias != "" {
			alias = " AS " + n.Alias
		}
		if n.Source != nil {
			fmt.Fprintf(b, "%sscan source %s%s\n", pad, sourceText(n.Source), alias)
		} else {
			fmt.Fprintf(b, "%sscan %s%s\n", pad, n.Table, alias)
		}
	case Filter:
		fmt.Fprintf(b, "%sfilter %s\n", pad, formatExpr(n.Cond))
		formatNode(b, n.Input, depth+1)
	case Project:
		alias := ""
		if n.Alias != "" {
			alias = " AS " + n.Alias
		}
		fmt.Fprintf(b, "%sproject %s%s\n", pad, items(n.Items), alias)
		formatNode(b, n.Input, depth+1)
	case Aggregate:
		aggs := make([]string, len(n.Aggs))
		for i, a := range n.Aggs {
			aggs[i] = a.String()
		}
		fmt.Fprintf(b, "%saggregate keys (%s) aggs (%s)\n", pad, items(n.Keys), strings.Join(aggs, ", "))
		formatNode(b, n.Input, depth+1)
	case Join:
		lookup := ""
		if n.Lookup {
			lookup = " LOOKUP"
		}
		fmt.Fprintf(b, "%sjoin %s%s on %s\n", pad, n.Kind, lookup, formatExpr(n.On))
		if n.PassIf != nil {
			fmt.Fprintf(b, "%s  or keep left if %s\n", pad, formatExpr(n.PassIf))
		}
		formatNode(b, n.Left, depth+1)
		formatNode(b, n.Right, depth+1)
	case Union:
		byName := ""
		if n.ByName {
			byName = " by name"
			if len(n.Columns) > 0 {
				byName += " (" + strings.Join(n.Columns, ", ") + ")"
			}
		}
		fmt.Fprintf(b, "%sunion all%s\n", pad, byName)
		for _, in := range n.Inputs {
			formatNode(b, in, depth+1)
		}
	case Distinct:
		fmt.Fprintf(b, "%sdistinct\n", pad)
		formatNode(b, n.Input, depth+1)
	case OffsetWindow:
		fmt.Fprintf(b, "%s%s\n", pad, n.text())
		formatNode(b, n.Input, depth+1)
	case Scalar:
		fmt.Fprintf(b, "%sscalar AS %s\n", pad, n.Name)
		formatNode(b, n.Input, depth+1)
	case RowNumber:
		fmt.Fprintf(b, "%s%s AS %s limit %d\n", pad, n.text(), n.Name, n.Limit)
		formatNode(b, n.Input, depth+1)
	default:
		fmt.Fprintf(b, "%s%T\n", pad, n)
	}
}

func sourceText(s Source) string {
	if st, ok := s.(fmt.Stringer); ok {
		return s.Name() + " = " + st.String()
	}
	return s.Name()
}
