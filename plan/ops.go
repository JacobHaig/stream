package plan

import (
	"fmt"
	"slices"
	"strings"

	"github.com/uhstray-io/stream/internal/dataflow"
	"github.com/uhstray-io/stream/lineage"
	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/zset"
)

// op is a bound, compiled plan node. Compilation is pure; add builds the
// node into a graph, once per Program.NewGraph, so every graph gets fresh
// operator state. Compiled expressions are shared between graphs: they hold
// no mutable state.
type op struct {
	rel     rel
	schema  *row.Schema // output schema at compile time
	explain *Explain
	inputs  []*op
	// needIn turns the columns the parent needs (nil: all) into the
	// columns each input must provide. nil means every input needs all.
	needIn func(need []bool) [][]bool
	add    func(g *gctx, in []dataflow.NodeID) dataflow.NodeID
	// fuse, when it is not nil, folds a projection of plain output
	// columns into the op's own rows: pick[i] is the op's column that
	// becomes column i. The row the op would have built for the
	// projection to throw away is then never built. It reports whether
	// it took the projection; the caller keeps its own node when not.
	fuse func(pick []int) bool
	// filter and mapper, when one is set, are the per-row work of a
	// filter or a projection, kept so that an op of the same kind
	// directly above can run it in its own node: two filters in a row
	// become one filter node, two projections one map node. See
	// rowStage.
	filter *rowStage[bool]
	mapper *rowStage[row.Row]
	// provenance[i] is where output column i comes from, for lineage. nil
	// means the op does not change its rows: column i is column i of
	// input 0. See lineage.go.
	provenance []colFrom
	// indirect are the input columns that decided which rows reach the
	// output without being in them: a filter condition, a join key.
	indirect []colDep
	// reads, for a scan, is the table or source the op reads; nil for
	// every other op. A scan is where a lineage walk stops.
	reads *lineage.Ref
	// keeps is set on an op that keeps state: what bounds it, if anything.
	// See boundState.
	keeps *stateNote
}

// gctx is the state of one graph build.
type gctx struct {
	g       *dataflow.Graph
	sources map[string]dataflow.NodeID
	tables  map[string]dataflow.NodeID
	record  bool // set Explain.NodeID (first build only)
	// marks are the watermarks of the tables that declare one, in this
	// graph; see watermark.
	marks map[string]*dataflow.Watermark
}

func (g *gctx) node(e *Explain, n dataflow.Node) dataflow.NodeID {
	id := g.g.Add(n)
	if g.record && e != nil {
		e.NodeID = int(id)
	}
	return id
}

// build adds o and its inputs to g.
func (o *op) build(g *gctx) dataflow.NodeID {
	ins := make([]dataflow.NodeID, len(o.inputs))
	for i, in := range o.inputs {
		ins[i] = in.build(g)
	}
	return o.add(g, ins)
}

// narrow runs projection pushdown: it tells every op which of its output
// columns are read above it.
func (o *op) narrow(need []bool) {
	var ins [][]bool
	if o.needIn != nil {
		ins = o.needIn(need)
	}
	for i, in := range o.inputs {
		var n []bool
		if i < len(ins) {
			n = ins[i]
		}
		in.narrow(n)
	}
}

// schemaText formats a schema for Explain.
func schemaText(s *row.Schema) string {
	parts := make([]string, s.Len())
	for i := range s.Len() {
		c := s.Column(i)
		typeText := sqlType(c.Kind)
		if c.Kind.Nested() {
			typeText = c.Type().SQL()
		}
		parts[i] = quoteIdent(c.Name) + " " + typeText
	}
	return strings.Join(parts, ", ")
}

func newExplain(o string, detail string, s *row.Schema, children ...*op) *Explain {
	e := &Explain{Op: o, Detail: detail, Schema: schemaText(s), Columns: s, NodeID: -1}
	for _, c := range children {
		e.Children = append(e.Children, c.explain)
	}
	return e
}

// fixed returns a schema function for a node whose schema never changes.
func fixed(s *row.Schema) func([]*row.Schema) *row.Schema {
	return func([]*row.Schema) *row.Schema { return s }
}

// passThrough returns the schema of the first input (filter, distinct,
// semi join): the output columns are the input columns.
func passThrough(in []*row.Schema) *row.Schema { return in[0] }

// rowNode wraps a node over row.Row for dynamic edges.
func rowNode(inner dataflow.Node, ins []*op, schema func([]*row.Schema) *row.Schema, detail string) *dataflow.RowNode {
	bound := make([]*row.Schema, len(ins))
	for i, in := range ins {
		bound[i] = in.schema
	}
	return dataflow.NewRowNode(inner, bound, schema, detail)
}

// span returns the positions from..to-1.
func span(from, to int) []int {
	p := make([]int, 0, max(to-from, 0))
	for i := from; i < to; i++ {
		p = append(p, i)
	}
	return p
}

// truncator returns a function that cuts the columns a live input gained at
// run time off a row, so that it has at most width values.
func truncator(width int) func(row.Row) row.Row {
	pos := span(0, width)
	return func(r row.Row) row.Row {
		if r.Len() > width {
			return row.Project(r, pos)
		}
		return r
	}
}

// absent is a position past the end of every row: row.Project puts NULL
// there.
const absent = 1 << 30

// narrowOp returns an op that sets the columns of in that are not in keep
// to NULL, so that state built on the rows (join indexes) holds less. The
// schema does not change.
func narrowOp(in *op, keep []bool, combine bool) *op {
	pos := make([]int, len(keep))
	var names []string
	for i, k := range keep {
		if k {
			pos[i] = i
			names = append(names, quoteIdent(in.rel.cols[i].name))
		} else {
			pos[i] = absent
		}
	}
	detail := "keep " + strings.Join(names, ", ")
	if len(names) == 0 {
		detail = "keep no columns"
	}
	o := &op{rel: in.rel, schema: in.schema, inputs: []*op{in}}
	o.rel.live = false
	o.explain = newExplain("narrow", detail, in.schema, in)
	o.add = func(g *gctx, ids []dataflow.NodeID) dataflow.NodeID {
		if combine {
			node := dataflow.NewExpand(ids[0], func(batch zset.Batch[row.Row]) zset.Batch[row.Row] { return narrowChanges(batch, pos) })
			return g.node(o.explain, rowNode(node, o.inputs, fixed(o.schema), detail))
		}
		narrow := func(r row.Row) row.Row { return row.Project(r, pos) }
		m := dataflow.NewMap(ids[0], narrow).Parallel(func() func(row.Row) row.Row { return narrow })
		return g.node(o.explain, rowNode(m, o.inputs, fixed(o.schema), detail))
	}
	return o
}

// needAll reports whether need asks for every column.
func needAll(need []bool) bool {
	for _, n := range need {
		if !n {
			return false
		}
	}
	return true
}

// needWith returns need plus the given positions (nil stays nil: all).
func needWith(need []bool, cols ...[]int) []bool {
	if need == nil {
		return nil
	}
	out := append([]bool(nil), need...)
	for _, cs := range cols {
		for _, c := range cs {
			out[c] = true
		}
	}
	return out
}

// needOf returns a need of the given width with only cols set.
func needOf(width int, cols ...[]int) []bool {
	out := make([]bool, width)
	for _, cs := range cols {
		for _, c := range cs {
			out[c] = true
		}
	}
	return out
}

// exprCols returns the input positions e reads. e was bound against r, so
// lookups cannot fail.
func exprCols(e Expr, r rel) []int {
	cols, _ := columnsOf(e, r)
	return cols
}

// filterOp returns an op that keeps the rows of in for which cond is TRUE.
// It returns in when cond is the constant TRUE.
func filterOp(in *op, cond Expr) (*op, error) {
	b, err := bindExpr(cond, in.rel)
	if err != nil {
		return nil, err
	}
	if b.kind != row.KindBool && b.kind != row.KindNull {
		return nil, bindErr("WHERE %s: the condition is %s, want boolean", cond, sqlType(b.kind))
	}
	if b.konst && isTrue(b.val) {
		return in, nil
	}
	cols := exprCols(cond, in.rel)
	o := &op{rel: in.rel, schema: in.schema, inputs: []*op{in}}
	text := str(cond)
	// The condition's columns are not in the output, but they decided
	// which rows are: an indirect dependency of every output column.
	o.indirect = condDeps(cond, in.rel, 0, lineage.Filter)
	o.explain = newExplain("filter", text, in.schema, in)
	o.explain.checks = conjunctChecks(cond, in.rel)
	o.needIn = func(need []bool) [][]bool { return [][]bool{needWith(need, cols)} }
	pred := b.pred()
	stage := &rowStage[bool]{
		fork:     func() func(row.Row) bool { return pred },
		volatile: b.volatile,
		text:     text,
		feed:     in,
	}
	if lower := in.filter; lower != nil && mergeStages {
		// A filter over a filter: one node tests the lower condition and
		// then, for the rows it keeps, this one. That is the order and
		// the set of rows each condition met in two nodes, so the same
		// rows pass. The preview asks the topmost operator of a node
		// which condition kept a row out, so this one answers for both.
		stage = lower.then(o, in, stage, func(first, second func(row.Row) bool) func(row.Row) bool {
			return func(value row.Row) bool { return first(value) && second(value) }
		})
		o.explain.checks = append(slices.Clone(in.explain.checks), o.explain.checks...)
		stage.text = lower.text + " AND " + text
	}
	o.filter = stage
	o.add = func(g *gctx, ids []dataflow.NodeID) dataflow.NodeID {
		filter := dataflow.NewFilter(ids[0], stage.fork())
		if !stage.volatile {
			// A bound predicate keeps no scratch state: the parts share it.
			filter.Parallel(stage.fork)
		}
		return stage.node(g, o.explain, rowNode(filter, []*op{stage.feed}, passThrough, stage.text))
	}
	return o, nil
}

// mergeStages turns on the rewrites of chains of filters and projections:
// merging them (rowStage) and applying a WHERE below a projection
// (filterOverProject). Only a test turns it off, to run a plan as it is
// written beside the plan that runs.
var mergeStages = true

// rowStage is the per-row work of a filter (Out is bool: keep the row) or
// a projection (Out is row.Row: the row it becomes), as the op that does it
// would run it in a node of its own.
//
// An op of the same kind directly above takes it over with then: the two
// become one node, which runs the lower stage on each row and then the
// upper one on the result, the same functions on the same rows as two
// nodes would. That saves a batch, and its copy of every change, at each
// step of the chain. Only stateless nodes are merged, so no operator state
// changes; but the graph has fewer nodes, and the IDs of the nodes after
// them move.
type rowStage[Out any] struct {
	// fork returns a copy of the stage's function. A copy may keep
	// scratch state, so parts of a batch that run at the same time each
	// get their own.
	fork func() func(row.Row) Out
	// volatile is set when some expression in the stage gives no
	// repeatable result (now()): the node then runs on one goroutine.
	volatile bool
	// text describes the node.
	text string
	// feed is the op whose node is the input of the stage's node: the
	// input of the lowest op of the chain.
	feed *op
	// merged are the explain operators of the ops merged into this one,
	// lowest first. They point at the node that now runs them.
	merged []*Explain
	// schema, for a projection, gives the schema of the node's output for
	// the schema of its input.
	schema func([]*row.Schema) *row.Schema
}

// then merges lower, the stage of op below, into upper, the stage of op
// above, directly over it, and returns the merged stage: combine gets the
// lower function and the upper one, and returns the function of one node
// that runs both. The op below builds no node of its own any more;
// above.inputs holds a copy of it that passes its input's node through, so
// that the plan tree, and with it lineage, narrowing and the explain tree,
// stays as it was.
func (lower *rowStage[Out]) then(above, below *op, upper *rowStage[Out], combine func(first, second func(row.Row) Out) func(row.Row) Out) *rowStage[Out] {
	merged := &rowStage[Out]{
		fork: func() func(row.Row) Out {
			return combine(lower.fork(), upper.fork())
		},
		volatile: lower.volatile || upper.volatile,
		text:     upper.text,
		feed:     lower.feed,
		merged:   append(slices.Clone(lower.merged), below.explain),
	}
	passed := *below
	passed.add = func(_ *gctx, ids []dataflow.NodeID) dataflow.NodeID { return ids[0] }
	above.inputs = []*op{&passed}
	return merged
}

// node adds the node that runs the stage, for operator explain and the ops
// merged into it.
func (stage *rowStage[Out]) node(graph *gctx, explain *Explain, runs dataflow.Node) dataflow.NodeID {
	nodeID := graph.node(explain, runs)
	if graph.record {
		for _, merged := range stage.merged {
			merged.NodeID = int(nodeID)
		}
	}
	return nodeID
}

// conjuncts splits e at its top-level ANDs.
func conjuncts(e Expr) []Expr {
	if e == nil {
		return nil
	}
	if b, ok := e.(Binary); ok && b.Op == OpAnd {
		return append(conjuncts(b.L), conjuncts(b.R)...)
	}
	return []Expr{e}
}

// liveSchema returns the schema function of a live node: the bound output
// columns, then the columns the input gained after its first inWidth.
func liveSchema(bound *row.Schema, cols []relCol, inWidth int) func([]*row.Schema) *row.Schema {
	return func(in []*row.Schema) *row.Schema {
		s := in[0]
		if s.Len() <= inWidth {
			return bound
		}
		return schemaOf(cols, s.Columns()[inWidth:])
	}
}

// unionOp concatenates inputs of the same width, widening kinds as needed.
func unionOp(ins []*op) (*op, error) {
	if len(ins) == 0 {
		return nil, bindErr("UNION ALL has no inputs")
	}
	w := ins[0].rel.width()
	cols := append([]relCol(nil), ins[0].rel.cols...)
	var retracts string
	for i, in := range ins {
		if in.rel.width() != w {
			return nil, bindErr("UNION ALL: input %d has %d columns, input 1 has %d; every input must have the same number of columns",
				i+1, in.rel.width(), w)
		}
		if retracts == "" {
			retracts = in.rel.retracts
		}
		for j, c := range in.rel.cols {
			common, ok := commonType(cols[j].typ(), c.typ())
			if !ok {
				return nil, bindErr("UNION ALL: column %d (%s) is %s in input 1 and %s in input %d; CAST one of them",
					j+1, quoteIdent(cols[j].name), cols[j].typ(), c.typ(), i+1)
			}
			cols[j].kind, cols[j].decimal, cols[j].nested = common.kind, common.decimal, common.nested
		}
	}
	for j := range cols {
		cols[j].table = ""
		// A column is bounded only where every input bounds it.
		for _, input := range ins[1:] {
			cols[j].floor = lowerOf(cols[j].floor, input.rel.cols[j].floor)
		}
	}
	o := &op{rel: rel{cols: cols, retracts: retracts}, inputs: ins}
	for _, in := range ins {
		o.rel = o.rel.withEmpty(in.rel)
	}
	o.schema = o.rel.schema()
	// Every input contributes its own column in the same place.
	o.provenance = make([]colFrom, len(cols))
	for position := range cols {
		for index := range ins {
			o.provenance[position].deps = append(o.provenance[position].deps,
				colDep{input: index, col: position, how: lineage.Identity})
		}
	}
	o.explain = newExplain("union", fmt.Sprintf("%d inputs", len(ins)), o.schema, ins...)
	o.needIn = func(need []bool) [][]bool {
		out := make([][]bool, len(ins))
		for i := range out {
			out[i] = need
		}
		return out
	}
	o.add = func(g *gctx, ids []dataflow.NodeID) dataflow.NodeID {
		ids = append([]dataflow.NodeID(nil), ids...)
		for i, in := range ins {
			f := conform(in.rel, cols)
			if f == nil {
				continue
			}
			m := dataflow.NewMap(ids[i], f).Parallel(func() func(row.Row) row.Row { return conform(in.rel, cols) })
			ids[i] = g.node(nil, rowNode(m, []*op{in}, fixed(o.schema), "conform input"))
		}
		u := dataflow.NewUnion[row.Row](ids...)
		return g.node(o.explain, rowNode(u, ins, fixed(o.schema), ""))
	}
	return o, nil
}

// conform returns a function that truncates and casts rows of r to cols, or
// nil when rows of r already fit.
func conform(r rel, cols []relCol) func(row.Row) row.Row {
	var casts []int
	for j, c := range r.cols {
		if c.typ() != cols[j].typ() && c.kind != row.KindNull {
			casts = append(casts, j)
		}
	}
	w := len(cols)
	if len(casts) == 0 && !r.live {
		return nil
	}
	trunc := truncator(w)
	if len(casts) == 0 {
		return trunc
	}
	var b row.Builder
	return func(x row.Row) row.Row {
		x = trunc(x)
		for j := range x.Len() {
			b.Set(j, x.Get(j))
		}
		for _, j := range casts {
			b.Set(j, castValueTo(x.Get(j), cols[j].kind, cols[j].decimal, quoteIdent(cols[j].name)))
		}
		return b.Row()
	}
}

// distinctOp removes duplicate rows. A time to live applies when no
// watermark bounds the rows.
func distinctOp(in *op, ttl *stateTTL) *op {
	o := &op{rel: in.rel, schema: in.schema, inputs: []*op{in}, keeps: &stateNote{bound: floorsText(in.rel.cols)}}
	if o.keeps.bound != "" {
		ttl = nil
	}
	if ttl != nil {
		o.keeps.ttl = ttl.text()
	}
	o.explain = newExplain("distinct", "", in.schema, in)
	o.add = func(g *gctx, ids []dataflow.NodeID) dataflow.NodeID {
		d := dataflow.NewDistinct(ids[0], func(r row.Row) row.Row { return r })
		if test := expiryTest(g, keyBounds(in.rel.cols)); test != nil {
			d.ExpireWith(test)
		}
		if ttl != nil {
			d.ExpireAfter(ttl.in(g))
		}
		return g.node(o.explain, rowNode(d, o.inputs, passThrough, ""))
	}
	return o
}

// unionByNameOp concatenates inputs matching columns by name. stored, when
// set, is the target's stored schema: its columns come first, in its order.
func unionByNameOp(ins []*op, columns []string, stored *row.Schema) (*op, error) {
	if len(ins) == 0 {
		return nil, bindErr("UNION ALL BY NAME has no inputs")
	}
	var cols []relCol
	index := map[string]int{}
	add := func(name string, k row.Kind, decimal decimalType, nested string) {
		index[name] = len(cols)
		cols = append(cols, relCol{name: name, kind: k, decimal: decimal, nested: nested})
	}
	for _, name := range columns {
		if _, dup := index[name]; dup {
			return nil, bindErr("UNION ALL BY NAME: column %s is listed twice", quoteIdent(name))
		}
		add(name, row.KindNull, decimalType{}, "")
	}
	if stored != nil {
		for j := range stored.Len() {
			column := stored.Column(j)
			add(column.Name, column.Kind, decimalType{precision: column.Precision, scale: column.Scale}, column.Nested)
		}
	}
	fixedCols := len(columns) > 0
	var retracts string
	live := false
	for i, in := range ins {
		if retracts == "" {
			retracts = in.rel.retracts
		}
		live = live || in.rel.live
		seen := map[string]bool{}
		for _, c := range in.rel.cols {
			if seen[c.name] {
				return nil, bindErr("UNION ALL BY NAME: input %d has two columns named %s; give one an alias", i+1, quoteIdent(c.name))
			}
			seen[c.name] = true
			j, ok := index[c.name]
			if !ok {
				if fixedCols {
					msg := fmt.Sprintf("UNION ALL BY NAME: input %d has column %s, which is not in the column list (%s)",
						i+1, quoteIdent(c.name), identList(columns))
					if s := closest(c.name, columns); s != "" {
						msg += "; did you mean " + quoteIdent(s) + "?"
					}
					return nil, bindErr("%s", msg)
				}
				add(c.name, c.kind, c.decimal, c.nested)
				continue
			}
			k, ok := commonKind(cols[j].kind, c.kind)
			if cols[j].kind == row.KindNull {
				k, ok = c.kind, true
			}
			// The inputs are matched by name when they run, and cast by kind
			// alone, so a decimal must have one type in every input.
			if (k == row.KindDecimal || k.Nested()) && cols[j].kind != row.KindNull && cols[j].typ() != c.typ() {
				ok = false
			}
			if !ok {
				return nil, bindErr("UNION ALL BY NAME: column %s is %s in one input and %s in input %d; CAST one of them",
					quoteIdent(c.name), cols[j].typ(), c.typ(), i+1)
			}
			cols[j].kind = k
			if k == row.KindDecimal {
				cols[j].decimal = c.decimal
			}
			if k.Nested() {
				cols[j].nested = c.nested
			}
		}
	}
	fixedOut := fixedCols || !live
	o := &op{rel: rel{cols: cols, retracts: retracts, live: !fixedOut}, inputs: ins}
	for _, in := range ins {
		o.rel = o.rel.withEmpty(in.rel)
	}
	o.schema = o.rel.schema()
	// Columns are matched by name, so an input contributes to the output
	// column its own column of that name, wherever it sits.
	o.provenance = make([]colFrom, len(cols))
	for position, column := range cols {
		for index, input := range ins {
			for inputPosition, inputColumn := range input.rel.cols {
				if inputColumn.name == column.name {
					o.provenance[position].deps = append(o.provenance[position].deps,
						colDep{input: index, col: inputPosition, how: lineage.Identity})
					break
				}
			}
		}
	}
	detail := "BY NAME"
	if fixedCols {
		detail += " COLUMNS (" + identList(columns) + ")"
	}
	o.explain = newExplain("union", detail, o.schema, ins...)
	// Every input is read whole: columns are matched by name at run time.
	o.add = func(g *gctx, ids []dataflow.NodeID) dataflow.NodeID {
		bound := make([]*row.Schema, len(ins))
		for i, in := range ins {
			bound[i] = in.schema
		}
		return g.node(o.explain, dataflow.NewRowUnionByName(ids, bound, o.schema, fixedOut, castValue))
	}
	return o, nil
}
