package plan

import (
	"strconv"
	"strings"
)

// nodeString returns the canonical text of a logical plan: SQL-like, with
// every name quoted the same way and * kept symbolic. Equal plans have
// equal text; it is the query part of a table's fingerprint.
func nodeString(n Node) string {
	var b strings.Builder
	writeNode(&b, n)
	return b.String()
}

func writeNode(b *strings.Builder, n Node) {
	switch n := n.(type) {
	case nil:
		b.WriteString("<nil>")
	case Scan:
		switch {
		case n.Source != nil:
			b.WriteString("STREAM(" + quoteIdent(n.Source.Name()) + ")")
		default:
			b.WriteString(quoteIdent(n.Table))
		}
		if n.Alias != "" {
			b.WriteString(" AS " + quoteIdent(n.Alias))
		}
	case *Scan:
		writeNode(b, *n)
	case Filter:
		b.WriteString("(SELECT * FROM ")
		writeNode(b, n.Input)
		b.WriteString(" WHERE " + str(n.Cond) + ")")
	case *Filter:
		writeNode(b, *n)
	case Project:
		b.WriteString("(SELECT ")
		for i, it := range n.Items {
			if i > 0 {
				b.WriteString(", ")
			}
			b.WriteString(it.String())
		}
		b.WriteString(" FROM ")
		writeNode(b, n.Input)
		b.WriteString(")")
		if n.Alias != "" {
			b.WriteString(" AS " + quoteIdent(n.Alias))
		}
	case *Project:
		writeNode(b, *n)
	case Aggregate:
		b.WriteString("(SELECT ")
		var parts, keys []string
		for _, k := range n.Keys {
			parts = append(parts, k.String())
			keys = append(keys, str(k.Expr))
		}
		for _, a := range n.Aggs {
			parts = append(parts, a.String())
		}
		b.WriteString(strings.Join(parts, ", "))
		b.WriteString(" FROM ")
		writeNode(b, n.Input)
		if len(keys) > 0 {
			b.WriteString(" GROUP BY " + strings.Join(keys, ", "))
		}
		b.WriteString(")")
	case *Aggregate:
		writeNode(b, *n)
	case Join:
		b.WriteString("(")
		writeNode(b, n.Left)
		b.WriteString(" " + n.Kind.String())
		if n.Lookup {
			b.WriteString(" LOOKUP")
		}
		b.WriteString(" JOIN ")
		writeNode(b, n.Right)
		if n.On != nil {
			b.WriteString(" ON " + str(n.On))
		}
		if n.PassIf != nil {
			b.WriteString(" OR KEEP LEFT IF " + str(n.PassIf))
		}
		b.WriteString(")")
	case *Join:
		writeNode(b, *n)
	case Union:
		b.WriteString("(")
		sep := " UNION ALL "
		if n.ByName {
			sep = " UNION ALL BY NAME "
		}
		for i, in := range n.Inputs {
			if i > 0 {
				b.WriteString(sep)
			}
			writeNode(b, in)
		}
		if len(n.Columns) > 0 {
			b.WriteString(" COLUMNS (" + identList(n.Columns) + ")")
		}
		b.WriteString(")")
	case *Union:
		writeNode(b, *n)
	case Distinct:
		b.WriteString("(SELECT DISTINCT * FROM ")
		writeNode(b, n.Input)
		b.WriteString(")")
	case *Distinct:
		writeNode(b, *n)
	case OffsetWindow:
		b.WriteString("(SELECT *, " + n.text() + " FROM ")
		writeNode(b, n.Input)
		b.WriteString(")")
	case *OffsetWindow:
		writeNode(b, *n)
	case Scalar:
		b.WriteString("SCALAR(")
		writeNode(b, n.Input)
		b.WriteString(") AS " + quoteIdent(n.Name))
	case *Scalar:
		writeNode(b, *n)
	case RowNumber:
		b.WriteString("(SELECT *, " + n.text() + " AS " + quoteIdent(n.Name) + " FROM ")
		writeNode(b, n.Input)
		if n.Limit > 0 {
			b.WriteString(" QUALIFY " + quoteIdent(n.Name) + " <= " + strconv.Itoa(n.Limit))
		}
		b.WriteString(")")
	case *RowNumber:
		writeNode(b, *n)
	default:
		b.WriteString("<unknown node>")
	}
}
