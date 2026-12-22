package plan

import (
	"fmt"
	"strings"

	"github.com/uhstray-io/stream/internal/dataflow"
	"github.com/uhstray-io/stream/row"
)

// outName returns the default output name of an expression item.
func outName(it Item) string {
	if it.Name != "" {
		return it.Name
	}
	switch c := it.Expr.(type) {
	case Col:
		return c.Name
	case *Col:
		return c.Name
	}
	return str(it.Expr)
}

// expandStar returns the input positions a star item selects.
func expandStar(it Item, r rel) ([]int, error) {
	if it.Table != "" {
		found := false
		var tables []string
		for _, c := range r.cols {
			if c.table == it.Table {
				found = true
				break
			}
			if c.table != "" && !contains(tables, c.table) {
				tables = append(tables, c.table)
			}
		}
		if !found {
			msg := "table " + quoteIdent(it.Table) + " is not in the input of " + it.String()
			if s := closest(it.Table, tables); s != "" {
				msg += "; did you mean " + quoteIdent(s) + "?"
			}
			return nil, bindErr("%s", msg)
		}
	}
	except := map[string]bool{}
	for _, name := range it.Except {
		if _, err := r.lookup(Col{Table: it.Table, Name: name}); err != nil {
			return nil, prefixed(it.String(), err)
		}
		except[name] = true
	}
	var pos []int
	for i, c := range r.cols {
		if (it.Table == "" || c.table == it.Table) && !except[c.name] {
			pos = append(pos, i)
		}
	}
	return pos, nil
}

func contains(ss []string, s string) bool {
	for _, x := range ss {
		if x == s {
			return true
		}
	}
	return false
}

// projectOp computes the SELECT list of p over in.
func projectOp(p Project, in *op) (*op, error) {
	if len(p.Items) == 2 && p.Items[0].Star {
		if generator, ok := p.Items[1].Expr.(windowGenerator); ok {
			return slidingWindowOp(generator.Call, in)
		}
	}
	for index, item := range p.Items {
		if _, _, generates := generatorOf(item); generates {
			return generateOp(p, in, index)
		}
	}
	var (
		cols   []relCol
		exprs  []bexpr
		from   []colFrom // where each output column comes from, for lineage
		reads  []int     // input positions read
		star   bool
		simple = true // every output is an input column
	)
	for _, it := range p.Items {
		if it.Star {
			star = true
			if err := starItems(it, in.rel, &cols, &exprs, &from, &reads, &simple); err != nil {
				return nil, err
			}
			continue
		}
		if len(it.Replace) > 0 || len(it.Rename) > 0 {
			return nil, bindErr("%s: REPLACE and RENAME need a star item", it)
		}
		if it.Expr == nil {
			return nil, bindErr("SELECT item %d has no expression", len(cols)+1)
		}
		b, err := bindExpr(it.Expr, in.rel)
		if err != nil {
			return nil, err
		}
		c := relCol{name: outName(it), kind: b.kind, decimal: b.decimal, nested: b.nested, floor: floorOf(it.Expr, b, in.rel)}
		if b.col >= 0 && !b.konst {
			c.table = in.rel.cols[b.col].table
		} else {
			simple = false
		}
		cols = append(cols, c)
		exprs = append(exprs, b)
		from = append(from, exprFrom(b, it.Expr, in.rel, 0))
		reads = append(reads, exprCols(it.Expr, in.rel)...)
	}
	if len(cols) == 0 && !(star && in.rel.live) {
		return nil, bindErr("SELECT list is empty")
	}
	if p.Alias != "" {
		for i := range cols {
			cols[i].table = p.Alias
		}
	}
	live := star && in.rel.live
	wIn, wOut := in.rel.width(), len(cols)

	// SELECT * over the whole input: no node, the rows do not change.
	if simple && wOut == wIn && live == in.rel.live {
		identity := true
		for i, e := range exprs {
			if e.col != i || cols[i].name != in.rel.cols[i].name {
				identity = false
				break
			}
		}
		if identity {
			o := *in
			o.rel.cols = cols
			return &o, nil
		}
	}

	o := &op{rel: rel{cols: cols, live: live, retracts: in.rel.retracts}.withEmpty(in.rel), inputs: []*op{in}, provenance: from}
	o.schema = o.rel.schema()
	items := make([]string, len(p.Items))
	for i, it := range p.Items {
		items[i] = it.String()
	}
	detail := strings.Join(items, ", ")
	o.explain = newExplain("project", detail, o.schema, in)
	o.needIn = func([]bool) [][]bool {
		if star {
			return [][]bool{nil}
		}
		return [][]bool{needOf(wIn, reads)}
	}
	schema := fixed(o.schema)
	if live {
		schema = liveSchema(o.schema, cols, wIn)
	}
	pos := make([]int, len(exprs))
	for i, e := range exprs {
		pos[i] = e.col
	}
	evals := make([]func(row.Row) row.Value, len(exprs))
	for i, e := range exprs {
		evals[i] = e.eval
	}
	volatile := false
	for _, e := range exprs {
		volatile = volatile || e.volatile
	}
	// project makes the row function; each call gives a copy with its own
	// scratch builder, so that copies can run at the same time.
	project := func() func(row.Row) row.Row {
		var f func(row.Row) row.Row
		if simple {
			f = func(r row.Row) row.Row { return row.Project(r, pos) }
		} else {
			var b row.Builder
			f = func(r row.Row) row.Row {
				for i, ev := range evals {
					b.Set(i, ev(r))
				}
				return b.Row()
			}
		}
		if live {
			inner := f
			f = func(r row.Row) row.Row {
				out := inner(r)
				if n := r.Len(); n > wIn {
					out = row.Concat(out, wOut, row.Project(r, span(wIn, n)))
				}
				return out
			}
		}
		return f
	}
	// A projection of plain columns over an op that can fold one in (a
	// join) becomes that op's own output: the op writes these rows
	// straight from its inputs, and the row it would have built for this
	// projection to throw away is never built. The explain tree keeps
	// both operators, pointing at the one node that now runs them.
	if simple && !live && in.fuse != nil && in.fuse(pos) {
		fused := *in
		fused.rel, fused.schema, fused.explain, fused.fuse = o.rel, o.schema, o.explain, nil
		// The fused op now has this projection's columns, so its
		// provenance is the one the projection picked out of its own.
		picked := make([]colFrom, len(pos))
		for i, taken := range pos {
			picked[i] = in.columnFrom(taken)
		}
		fused.provenance = picked
		in.schema = o.schema
		below := in.needIn
		fused.needIn = func(need []bool) [][]bool {
			want := needOf(wIn, pos)
			if need != nil {
				want = make([]bool, wIn)
				for i, p := range pos {
					if need[i] {
						want[p] = true
					}
				}
			}
			return below(want)
		}
		add := in.add
		fused.add = func(graph *gctx, ids []dataflow.NodeID) dataflow.NodeID {
			node := add(graph, ids)
			o.explain.NodeID = in.explain.NodeID
			return node
		}
		return &fused, nil
	}
	stage := &rowStage[row.Row]{fork: project, volatile: volatile, text: detail, feed: in}
	if lower := in.mapper; lower != nil && mergeStages {
		// A projection over a projection: one node computes the lower
		// row and then this one from it, the same expressions over the
		// same rows as two nodes. Its schema is this projection's
		// schema of the lower one's.
		stage = lower.then(o, in, stage, func(first, second func(row.Row) row.Row) func(row.Row) row.Row {
			return func(value row.Row) row.Row { return second(first(value)) }
		})
		below, above := in.mapper.schema, schema
		schema = func(inputs []*row.Schema) *row.Schema {
			return above([]*row.Schema{below(inputs)})
		}
	}
	stage.schema = schema
	o.mapper = stage
	o.add = func(g *gctx, ids []dataflow.NodeID) dataflow.NodeID {
		mapper := dataflow.NewMap(ids[0], stage.fork())
		if !stage.volatile {
			// A volatile expression (such as now()) is left on one
			// goroutine: it gives no repeatable result anyway.
			mapper.Parallel(stage.fork)
		}
		node := rowNode(mapper, []*op{stage.feed}, schema, stage.text)
		if !simple {
			// Builder.Row always builds a new row. Project can return its input.
			node.FreshRows()
		}
		return stage.node(g, o.explain, node)
	}
	return o, nil
}

// starItems appends the outputs of a star item: the selected input columns,
// renamed and replaced as the item says.
func starItems(it Item, in rel, cols *[]relCol, exprs *[]bexpr, from *[]colFrom, reads *[]int, simple *bool) error {
	pos, err := expandStar(it, in)
	if err != nil {
		return err
	}
	first := len(*cols)
	for _, i := range pos {
		*cols = append(*cols, in.cols[i])
		*exprs = append(*exprs, bexpr{kind: in.cols[i].kind, decimal: in.cols[i].decimal, nested: in.cols[i].nested, col: i, eval: func(r row.Row) row.Value { return r.Get(i) }})
		*from = append(*from, identityFrom(0, i))
		*reads = append(*reads, i)
	}
	find := func(name string) int {
		for j := first; j < len(*cols); j++ {
			if (*cols)[j].name == name {
				return j
			}
		}
		return -1
	}
	for _, rn := range it.Rename {
		j := find(rn.From)
		if j < 0 {
			var names []string
			for _, c := range (*cols)[first:] {
				names = append(names, c.name)
			}
			msg := fmt.Sprintf("%s: column %s is not in the star", it, quoteIdent(rn.From))
			if s := closest(rn.From, names); s != "" {
				msg += "; did you mean " + quoteIdent(s) + "?"
			}
			return bindErr("%s", msg)
		}
		if rn.To == "" {
			return bindErr("%s: RENAME of %s has no new name", it, quoteIdent(rn.From))
		}
		(*cols)[j].name = rn.To
	}
	for _, r := range it.Replace {
		if r.Name == "" || r.Expr == nil || r.Star {
			return bindErr("%s: every REPLACE item needs an expression and a name", it)
		}
		b, err := bindExpr(r.Expr, in)
		if err != nil {
			return err
		}
		c := relCol{name: r.Name, kind: b.kind, decimal: b.decimal, nested: b.nested, floor: floorOf(r.Expr, b, in)}
		if b.col >= 0 && !b.konst {
			c.table = in.cols[b.col].table
		} else {
			*simple = false
		}
		*reads = append(*reads, exprCols(r.Expr, in)...)
		replaced := exprFrom(b, r.Expr, in, 0)
		if j := find(r.Name); j >= 0 {
			(*cols)[j], (*exprs)[j], (*from)[j] = c, b, replaced
		} else {
			*cols = append(*cols, c)
			*exprs = append(*exprs, b)
			*from = append(*from, replaced)
		}
	}
	return nil
}
