package plan

import (
	"slices"

	"github.com/uhstray-io/stream/lineage"
)

// Column lineage is derived while a pipeline is compiled, from the same
// bound operators that the engine runs. Nothing is inferred from text and
// nothing needs data, so a project that has never run has its lineage.
//
// Each compiled operator says two things. Its provenance says where each of
// its output columns comes from, as input columns of its own inputs. Its
// indirect dependencies are the input columns that decided which rows reach
// the output, such as a filter condition or a join key, whose values are
// not in the output at all.
//
// Those two are local: one operator, its own inputs. The lineage of a table
// is the composition of them down to the scans, which is what tableLineage
// walks. The result names the tables and sources the table reads directly,
// one hop. Walking further, across pipelines, is lineage.Graph's job.

// colDep is one input column an operator reads: for one of its output
// columns, or for the rows it keeps.
type colDep struct {
	// input is which of the operator's inputs the column belongs to.
	input int
	// col is the column's position in that input.
	col int
	how lineage.Derivation
	// text is the expression that reads it, when there is one.
	text string
}

// colFrom is where one output column of an operator comes from.
type colFrom struct {
	// origin is set when the column has no input column of its own.
	origin lineage.Origin
	deps   []colDep
}

// identityFrom returns the provenance of a column copied from column col of
// the operator's input number index.
func identityFrom(index, col int) colFrom {
	return colFrom{deps: []colDep{{input: index, col: col, how: lineage.Identity}}}
}

// exprFrom returns where an output column computed by expression comes
// from. A plain column reference is an identity; anything else is a
// transform of every column it reads; an expression that reads none is a
// declared constant, or a generated value when it is not constant (now(),
// say).
func exprFrom(bound bexpr, expression Expr, input rel, index int) colFrom {
	if bound.col >= 0 && !bound.konst {
		return identityFrom(index, bound.col)
	}
	cols := exprCols(expression, input)
	if len(cols) == 0 {
		if bound.konst {
			return colFrom{origin: lineage.Constant}
		}
		return colFrom{origin: lineage.Generated}
	}
	text := str(expression)
	from := colFrom{}
	for _, col := range cols {
		from.deps = append(from.deps, colDep{input: index, col: col, how: lineage.Transform, text: text})
	}
	return from
}

// aggFrom returns where an aggregate output column comes from: every column
// its arguments read, aggregated. An aggregate over no column at all, such
// as count(*), is generated: the engine counts rows, not values.
func aggFrom(agg Agg, input rel, index int) colFrom {
	var cols []int
	for _, argument := range agg.Args {
		cols = append(cols, exprCols(argument, input)...)
	}
	slices.Sort(cols)
	cols = slices.Compact(cols)
	if len(cols) == 0 {
		return colFrom{origin: lineage.Generated}
	}
	text := agg.String()
	from := colFrom{}
	for _, col := range cols {
		from.deps = append(from.deps, colDep{input: index, col: col, how: lineage.Aggregation, text: text})
	}
	return from
}

// condDeps returns the indirect dependencies of a condition or key
// expression: every column it reads, with how it shaped the output.
func condDeps(expression Expr, input rel, index int, how lineage.Derivation) []colDep {
	cols := exprCols(expression, input)
	if len(cols) == 0 {
		return nil
	}
	text := str(expression)
	deps := make([]colDep, 0, len(cols))
	for _, col := range cols {
		deps = append(deps, colDep{input: index, col: col, how: how, text: text})
	}
	return deps
}

// columnFrom returns where output column col comes from. An operator with
// no provenance of its own does not change its rows: every output column is
// the input column in the same place, so a filter, a narrow and a plain
// table node need to set nothing.
func (operator *op) columnFrom(col int) colFrom {
	if col < len(operator.provenance) {
		return operator.provenance[col]
	}
	if len(operator.inputs) == 0 {
		return colFrom{}
	}
	return identityFrom(0, col)
}

// tableLineage returns the static lineage of a compiled table: its columns,
// where each of them comes from, and the operators of its bound plan.
func tableLineage(schema string, info *TableInfo, root *op) *lineage.Table {
	out := &lineage.Table{Schema: schema, Name: info.Name, Kind: info.Kind.String(),
		Location: info.Location, DefinitionFingerprint: info.Fingerprint}
	out.Nodes = planNodes(root)

	// The indirect dependencies of every operator below the root reach
	// every output column: a row that a filter dropped is in none of them.
	indirect := lineage.SortEdges(indirectEdges(root))

	width := len(root.rel.cols)
	if info.Schema != nil {
		width = min(width, info.Schema.Len())
	}
	for col := range width {
		column := lineage.Column{Name: root.rel.cols[col].name, Type: sqlType(root.rel.cols[col].kind)}
		if info.Schema != nil {
			column.Name = info.Schema.Column(col).Name
			column.Type = sqlType(info.Schema.Column(col).Kind)
		}
		from := root.columnFrom(col)
		column.Origin = originOf(root, col)
		var edges []lineage.Edge
		for _, dep := range from.deps {
			collectEdges(root.inputs[dep.input], dep.col, dep.how, dep.text, &edges)
		}
		column.Edges = lineage.SortEdges(append(edges, indirect...))
		out.Columns = append(out.Columns, column)
	}
	if root.rel.live {
		// A live star passes through columns that appear only when data
		// arrives, so the plan cannot name them. One stand-in column says
		// which inputs they come from.
		column := lineage.Column{Name: lineage.LiveColumn, Origin: lineage.Live}
		var edges []lineage.Edge
		for _, ref := range liveInputs(root) {
			edges = append(edges, lineage.Edge{From: ref, Column: lineage.LiveColumn, Derivation: lineage.Identity})
		}
		column.Edges = lineage.SortEdges(append(edges, indirect...))
		out.Columns = append(out.Columns, column)
	}
	out.Inputs = out.TableEdges()
	return out
}

// collectEdges walks down from column col of o, through every operator, to
// the scans that feed it, and appends one edge per input column it reaches.
func collectEdges(operator *op, col int, how lineage.Derivation, text string, edges *[]lineage.Edge) {
	if operator.reads != nil {
		if col >= len(operator.rel.cols) {
			return
		}
		*edges = append(*edges, lineage.Edge{From: *operator.reads, Column: operator.rel.cols[col].name,
			Derivation: how, Expression: text})
		return
	}
	from := operator.columnFrom(col)
	for _, dep := range from.deps {
		if dep.input >= len(operator.inputs) {
			continue
		}
		next := text
		if next == "" {
			next = dep.text
		}
		collectEdges(operator.inputs[dep.input], dep.col, strongerOf(how, dep.how), next, edges)
	}
}

// originOf returns what fills column col of operator when it has no input
// column of its own. An operator that passes its rows through passes the
// origin through with them, so a constant written in a projection is still
// a constant at the table above it.
func originOf(operator *op, col int) lineage.Origin {
	if operator.reads != nil {
		return ""
	}
	from := operator.columnFrom(col)
	if from.origin != "" {
		return from.origin
	}
	for _, dep := range from.deps {
		if dep.input >= len(operator.inputs) {
			continue
		}
		if origin := originOf(operator.inputs[dep.input], dep.col); origin != "" {
			return origin
		}
	}
	return ""
}

// strongerOf returns the derivation of a column that passes through two
// direct edges, one above the other. An indirect derivation never composes:
// it is already about the rows, so it keeps its own kind all the way down.
func strongerOf(outer, inner lineage.Derivation) lineage.Derivation {
	return lineage.Combine(outer, inner)
}

// indirectEdges returns the edges of every indirect dependency in the tree
// below o, resolved to the scans they read.
func indirectEdges(root *op) []lineage.Edge {
	var edges []lineage.Edge
	var walk func(*op)
	walk = func(current *op) {
		for _, dep := range current.indirect {
			if dep.input < len(current.inputs) {
				collectEdges(current.inputs[dep.input], dep.col, dep.how, dep.text, &edges)
			}
		}
		for _, input := range current.inputs {
			walk(input)
		}
	}
	walk(root)
	return edges
}

// liveInputs returns the scans whose run-time columns reach o's output: the
// live path down the plan.
func liveInputs(root *op) []lineage.Ref {
	var refs []lineage.Ref
	var walk func(*op)
	walk = func(current *op) {
		if !current.rel.live {
			return
		}
		if current.reads != nil {
			refs = append(refs, *current.reads)
			return
		}
		for _, input := range current.inputs {
			walk(input)
		}
	}
	walk(root)
	return lineage.SortRefs(refs)
}

// planNodes flattens the bound plan into the operators of the lineage
// graph, root first, with the edges between them.
func planNodes(root *op) []lineage.Node {
	var nodes []lineage.Node
	index := map[*op]int{}
	var add func(*op) int
	add = func(current *op) int {
		if seen, known := index[current]; known {
			return seen
		}
		here := len(nodes)
		index[current] = here
		nodes = append(nodes, lineage.Node{})
		node := lineage.Node{Operator: "node", Columns: columnNames(current.rel)}
		if current.explain != nil {
			node.Operator, node.Detail = current.explain.Op, current.explain.Detail
		}
		if current.reads != nil {
			reads := *current.reads
			node.Reads = &reads
		}
		for _, input := range current.inputs {
			node.Inputs = append(node.Inputs, add(input))
		}
		nodes[here] = node
		return here
	}
	add(root)
	return nodes
}

func columnNames(relation rel) []string {
	names := make([]string, len(relation.cols))
	for index, column := range relation.cols {
		names[index] = column.name
	}
	return names
}

// expectationDeps returns the indirect dependencies of a table's
// expectations: the columns a rule reads decided whether a row was kept,
// dropped or failed the epoch.
func expectationDeps(expectations []Expectation, input rel) []colDep {
	var deps []colDep
	for _, expectation := range expectations {
		deps = append(deps, condDeps(expectation.Cond, input, 0, lineage.Conditional)...)
	}
	return deps
}
