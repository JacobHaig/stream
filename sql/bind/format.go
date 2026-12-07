package bind

import (
	"fmt"
	"sort"
	"strings"

	"github.com/uhstray-io/stream/plan"
)

// Format returns a canonical, indented text of a logical plan tree: one
// operator per line with its expressions. Equal plans give equal text, so
// tests use it to compare what the two front ends build. Sources print as
// their String method if they have one, else as their name.
func Format(n plan.Node) string {
	var b strings.Builder
	formatNode(&b, n, 0)
	return b.String()
}

// FormatPipeline returns the canonical text of every table of a pipeline,
// sorted by name.
func FormatPipeline(p *plan.Pipeline) string {
	tables := append([]*plan.Table{}, p.Tables...)
	sort.Slice(tables, func(i, j int) bool { return tables[i].Name < tables[j].Name })
	var b strings.Builder
	for _, t := range tables {
		b.WriteString(FormatTable(t))
	}
	return b.String()
}

// FormatTable returns the canonical text of one table definition.
func FormatTable(t *plan.Table) string {
	var b strings.Builder
	fmt.Fprintf(&b, "table %s %s\n", t.Name, kindText(t.Kind))
	for _, e := range t.Expectations {
		fmt.Fprintf(&b, "  expect %s %s on violation %s\n", e.Name, str(e.Cond), policyText(e.Policy))
	}
	if c := t.CDC; c != nil {
		fmt.Fprintf(&b, "  keys (%s) sequence by %s", strings.Join(c.Keys, ", "), str(c.Sequence))
		if c.DeleteWhen != nil {
			fmt.Fprintf(&b, " delete when %s", c.DeleteWhen)
		}
		if len(c.Columns) > 0 {
			fmt.Fprintf(&b, " columns (%s)", strings.Join(c.Columns, ", "))
		}
		if len(c.Except) > 0 {
			fmt.Fprintf(&b, " columns * except (%s)", strings.Join(c.Except, ", "))
		}
		b.WriteString("\n")
	}
	if t.Comment != "" {
		fmt.Fprintf(&b, "  comment %q\n", t.Comment)
	}
	if t.Location != "" {
		fmt.Fprintf(&b, "  location %s\n", t.Location)
	}
	for _, k := range sortedKeys(t.Properties) {
		fmt.Fprintf(&b, "  property %s = %s\n", k, t.Properties[k])
	}
	formatNode(&b, t.Query, 1)
	return b.String()
}

func kindText(k plan.TableKind) string {
	switch k {
	case plan.StreamingTable:
		return "STREAMING TABLE"
	case plan.MaterializedView:
		return "MATERIALIZED VIEW"
	case plan.AutoCDC:
		return "AUTO CDC SCD1"
	case plan.AutoCDCHistory:
		return "AUTO CDC SCD2"
	}
	return fmt.Sprintf("kind(%d)", int(k))
}

func policyText(p plan.Policy) string {
	switch p {
	case plan.Drop:
		return "DROP ROW"
	case plan.Fail:
		return "FAIL UPDATE"
	}
	return "WARN"
}

func str(e plan.Expr) string {
	if e == nil {
		return "<nil>"
	}
	return e.String()
}

func items(its []plan.Item) string {
	parts := make([]string, len(its))
	for i, it := range its {
		parts[i] = it.String()
	}
	return strings.Join(parts, ", ")
}

func formatNode(b *strings.Builder, n plan.Node, depth int) {
	pad := strings.Repeat("  ", depth)
	switch n := n.(type) {
	case nil:
		b.WriteString(pad + "<nil>\n")
	case plan.Scan:
		alias := ""
		if n.Alias != "" {
			alias = " AS " + n.Alias
		}
		if n.Source != nil {
			fmt.Fprintf(b, "%sscan source %s%s\n", pad, sourceText(n.Source), alias)
		} else {
			fmt.Fprintf(b, "%sscan %s%s\n", pad, n.Table, alias)
		}
	case plan.Filter:
		fmt.Fprintf(b, "%sfilter %s\n", pad, str(n.Cond))
		formatNode(b, n.Input, depth+1)
	case plan.Project:
		alias := ""
		if n.Alias != "" {
			alias = " AS " + n.Alias
		}
		fmt.Fprintf(b, "%sproject %s%s\n", pad, items(n.Items), alias)
		formatNode(b, n.Input, depth+1)
	case plan.Aggregate:
		aggs := make([]string, len(n.Aggs))
		for i, a := range n.Aggs {
			aggs[i] = a.String()
		}
		fmt.Fprintf(b, "%saggregate keys (%s) aggs (%s)\n", pad, items(n.Keys), strings.Join(aggs, ", "))
		formatNode(b, n.Input, depth+1)
	case plan.Join:
		lookup := ""
		if n.Lookup {
			lookup = " LOOKUP"
		}
		fmt.Fprintf(b, "%sjoin %s%s on %s\n", pad, n.Kind, lookup, str(n.On))
		formatNode(b, n.Left, depth+1)
		formatNode(b, n.Right, depth+1)
	case plan.Union:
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
	case plan.Distinct:
		fmt.Fprintf(b, "%sdistinct\n", pad)
		formatNode(b, n.Input, depth+1)
	default:
		fmt.Fprintf(b, "%s%T\n", pad, n)
	}
}

func sourceText(s plan.Source) string {
	if st, ok := s.(fmt.Stringer); ok {
		return s.Name() + " = " + st.String()
	}
	return s.Name()
}
