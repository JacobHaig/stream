package plan

import (
	"strings"

	"github.com/uhstray-io/stream/internal/dataflow"
	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/zset"
)

// A generator in a select list turns each input row into one output row per
// element of an array, or per entry of a map (ADR-0044):
//
//	explode(xs)            col
//	explode(m)             key, value
//	posexplode(xs)         pos, col
//	posexplode(m)          pos, key, value
//
// The _outer forms also give one row of NULLs for a NULL or empty input.
// It is a flat map with no state: each output row has the weight of its
// input row, so an update of the input retracts all of its old rows.

// generator says what a generator function gives.
type generator struct {
	outer    bool // a row of NULLs for a NULL or empty input
	position bool // a pos column first
}

var generators = map[string]generator{
	"explode":          {},
	"explode_outer":    {outer: true},
	"posexplode":       {position: true},
	"posexplode_outer": {outer: true, position: true},
}

// generatorOf returns the generator an item calls, if it calls one at its
// top.
func generatorOf(item Item) (Call, generator, bool) {
	if item.Star {
		return Call{}, generator{}, false
	}
	call, ok := item.Expr.(Call)
	if !ok {
		return Call{}, generator{}, false
	}
	found, ok := generators[canonicalFunc(call.Name)]
	return call, found, ok
}

// generateOp computes a select list with a generator in item gen.
func generateOp(project Project, input *op, gen int) (*op, error) {
	call, kind, _ := generatorOf(project.Items[gen])
	name := canonicalFunc(call.Name)
	for index, item := range project.Items {
		if _, _, other := generatorOf(item); other && index != gen {
			return nil, at(bindErr("%s: a select list may have only one generator, but it also has %s", item.Expr, call), firstPos(item.Expr))
		}
	}
	if len(call.Args) != 1 {
		return nil, at(bindErr("%s: %s takes 1 argument, got %d", call, name, len(call.Args)), call.Pos)
	}
	source, err := bindExpr(call.Args[0], input.rel)
	if err != nil {
		return nil, err
	}
	if source.kind != row.KindArray && source.kind != row.KindMap {
		return nil, at(bindErr("%s: %s needs an ARRAY or a MAP, but %s is %s", call, name, call.Args[0], source.typ()), call.Pos)
	}
	// The generated columns, and their types.
	parts := source.typ().rowType()
	var made []relCol
	if kind.position {
		made = append(made, relCol{name: "pos", kind: row.KindInt})
	}
	elem := typeOf(*parts.Elem)
	if source.kind == row.KindMap {
		made = append(made, relCol{name: "key", kind: row.KindString})
		made = append(made, relCol{name: "value", kind: elem.kind, decimal: elem.decimal, nested: elem.nested})
	} else {
		made = append(made, relCol{name: "col", kind: elem.kind, decimal: elem.decimal, nested: elem.nested})
	}
	item := project.Items[gen]
	if len(item.Generated) > 0 && len(item.Generated) != len(made) {
		return nil, at(bindErr("%s: %s gives %d columns, but LATERAL VIEW names %d", call, name, len(made), len(item.Generated)), call.Pos)
	}
	for index := range made {
		made[index].table = item.Table
		if len(item.Generated) > 0 {
			made[index].name = item.Generated[index]
		}
	}
	if alias := item.Name; alias != "" {
		if len(made) > 1 {
			names := make([]string, len(made))
			for index, column := range made {
				names[index] = column.name
			}
			return nil, at(bindErr("%s: %s gives %d columns (%s), and an alias names only one; rename them in an outer SELECT",
				call, name, len(made), strings.Join(names, ", ")), call.Pos)
		}
		made[0].name = alias
	}

	var (
		cols  []relCol
		exprs []bexpr // nil eval at the generated columns
		from  []colFrom
		reads = exprCols(call.Args[0], input.rel)
		star  bool
	)
	first := 0 // the position of the first generated column
	for index, item := range project.Items {
		if index == gen {
			first = len(cols)
			cols = append(cols, made...)
			for range made {
				exprs = append(exprs, bexpr{col: -1})
				from = append(from, exprFrom(source, call.Args[0], input.rel, 0))
			}
			continue
		}
		if item.Star {
			star = true
			simple := true
			if err := starItems(item, input.rel, &cols, &exprs, &from, &reads, &simple); err != nil {
				return nil, err
			}
			continue
		}
		if item.Expr == nil {
			return nil, bindErr("SELECT item %d has no expression", index+1)
		}
		bound, err := bindExpr(item.Expr, input.rel)
		if err != nil {
			return nil, err
		}
		column := relCol{name: outName(item), kind: bound.kind, decimal: bound.decimal, nested: bound.nested, floor: floorOf(item.Expr, bound, input.rel)}
		if bound.col >= 0 && !bound.konst {
			column.table = input.rel.cols[bound.col].table
		}
		cols = append(cols, column)
		exprs = append(exprs, bound)
		from = append(from, exprFrom(bound, item.Expr, input.rel, 0))
		reads = append(reads, exprCols(item.Expr, input.rel)...)
	}
	if project.Alias != "" {
		for index := range cols {
			cols[index].table = project.Alias
		}
	}
	live := star && input.rel.live
	widthIn, widthOut := input.rel.width(), len(cols)
	out := &op{rel: rel{cols: cols, live: live, retracts: input.rel.retracts}.withEmpty(input.rel), inputs: []*op{input}, provenance: from}
	out.schema = out.rel.schema()
	items := make([]string, len(project.Items))
	for index, item := range project.Items {
		items[index] = item.String()
	}
	detail := strings.Join(items, ", ")
	out.explain = newExplain("project", detail, out.schema, input)
	out.needIn = func([]bool) [][]bool {
		if star {
			return [][]bool{nil}
		}
		return [][]bool{needOf(widthIn, reads)}
	}
	schema := fixed(out.schema)
	if live {
		schema = liveSchema(out.schema, cols, widthIn)
	}

	evals := make([]func(row.Row) row.Value, len(exprs))
	for index, bound := range exprs {
		evals[index] = bound.eval
	}
	elements, readers := source.eval, source.arrayReaders
	isMap := source.kind == row.KindMap
	rows := func(batch zset.Batch[row.Row]) zset.Batch[row.Row] {
		var builder row.Builder
		var out zset.Batch[row.Row]
		var direct []row.Value
		if readers != nil {
			direct = make([]row.Value, len(readers))
			count := len(readers)
			if kind.outer {
				count = max(count, 1)
			}
			out = make(zset.Batch[row.Row], 0, len(batch)*count)
		}
		fixed := make([]row.Value, widthOut)
		for _, change := range batch {
			input := change.Row
			var value row.Value
			count := len(readers)
			if readers != nil {
				direct = readElements(direct[:0], readers, input)
			} else {
				value = elements(input)
				if !value.IsNull() {
					count = value.Len()
				}
			}
			if count == 0 && !kind.outer {
				continue
			}
			for index, evaluate := range evals {
				if evaluate != nil {
					fixed[index] = evaluate(input)
				}
			}
			// Keep references to the parent fields only for this input.
			// The output batch holds contiguous, independently owned rows.
			fixed = fixed[:widthOut]
			if live {
				for column := widthIn; column < input.Len(); column++ {
					fixed = append(fixed, input.Get(column))
				}
			}
			for index := range max(count, 1) {
				for position, field := range fixed {
					builder.Set(position, field)
				}
				// Generated slots are NULL until filled, including
				// the single outer row for an empty collection.
				if count > 0 {
					position := first
					if kind.position {
						builder.Set(position, row.Int(int64(index)))
						position++
					}
					if isMap {
						key, entry := value.EntryAt(index)
						builder.Set(position, key)
						builder.Set(position+1, entry)
					} else if readers != nil {
						builder.Set(position, direct[index])
					} else {
						builder.Set(position, value.Element(index))
					}
				}
				result := builder.Row()
				out = append(out, zset.Change[row.Row]{Row: result, Weight: change.Weight})
			}
		}
		return out
	}
	out.add = func(graph *gctx, ids []dataflow.NodeID) dataflow.NodeID {
		return graph.node(out.explain, rowNode(dataflow.NewExpand(ids[0], rows), out.inputs, schema, detail))
	}
	return out, nil
}
