package plan

import (
	"strconv"
	"strings"

	"github.com/uhstray-io/stream/internal/dataflow"
	"github.com/uhstray-io/stream/lineage"
	"github.com/uhstray-io/stream/row"
)

// SortKey is one key of an order: Expr, ascending or descending, with
// NULL first or last.
type SortKey struct {
	Expr Expr
	Desc bool
	// NullsLast puts NULL after every other value. SQL's default is NULLS
	// FIRST for an ascending key and NULLS LAST for a descending one; a
	// front end sets the field for both.
	NullsLast bool
}

// String returns the key as SQL: "t DESC", with NULLS FIRST or NULLS LAST
// only where it is not the default.
func (key SortKey) String() string {
	text := str(key.Expr)
	if key.Desc {
		text += " DESC"
	}
	switch {
	case key.NullsLast && !key.Desc:
		text += " NULLS LAST"
	case !key.NullsLast && key.Desc:
		text += " NULLS FIRST"
	}
	return text
}

// RowNumber numbers the rows of each partition in an order, as
// row_number() OVER (PARTITION BY Partition ORDER BY Order) does, and
// keeps the rows numbered 1 to Limit. Its output is the input columns,
// then the number in the column Name.
//
// Rows that tie on Order are numbered in the order of their values,
// column by column, so the numbers do not depend on the order in which
// rows arrive. Rows with NULL in the partition keys are one partition.
//
// Insert-only inputs keep at most Limit copies per partition. Retracting
// inputs retain every live row with its weight for later promotions.
type RowNumber struct {
	Input     Node
	Partition []Expr
	Order     []SortKey
	Name      string
	Limit     int
	Pos       Pos // where row_number() is written (zero when unknown)
}

func (RowNumber) node() {}

// text returns the window as SQL: row_number() OVER (...).
func (number RowNumber) text() string {
	var builder strings.Builder
	builder.WriteString("row_number() OVER (")
	if len(number.Partition) > 0 {
		parts := make([]string, len(number.Partition))
		for index, partition := range number.Partition {
			parts[index] = str(partition)
		}
		builder.WriteString("PARTITION BY " + strings.Join(parts, ", "))
	}
	if len(number.Order) > 0 {
		if len(number.Partition) > 0 {
			builder.WriteString(" ")
		}
		keys := make([]string, len(number.Order))
		for index, key := range number.Order {
			keys[index] = key.String()
		}
		builder.WriteString("ORDER BY " + strings.Join(keys, ", "))
	}
	builder.WriteString(")")
	return builder.String()
}

// rowNumberOp compiles a RowNumber over child: the first Limit rows of
// each partition. A time to live applies when no watermark bounds the
// partition keys.
func rowNumberOp(number RowNumber, child *op, ttl *stateTTL) (*op, error) {
	switch {
	case number.Limit <= 0:
		return nil, at(bindErr("%s needs a positive limit, such as %s <= 3", number.text(), quoteIdent(number.Name)), number.Pos)
	case len(number.Order) == 0:
		return nil, at(bindErr("%s needs ORDER BY: it decides which row of a partition is first", number.text()), number.Pos)
	case number.Name == "":
		return nil, at(bindErr("%s needs a name for its column", number.text()), number.Pos)
	}
	width := child.rel.width()
	partition := make([]bexpr, len(number.Partition))
	var indirect []colDep
	for index, expression := range number.Partition {
		bound, err := bindExpr(expression, child.rel)
		if err != nil {
			return nil, at(err, number.Pos)
		}
		partition[index] = bound
		indirect = append(indirect, condDeps(expression, child.rel, 0, lineage.GroupBy)...)
	}
	order := make([]bexpr, len(number.Order))
	for index, key := range number.Order {
		bound, err := bindExpr(key.Expr, child.rel)
		if err != nil {
			return nil, at(err, number.Pos)
		}
		order[index] = bound
		indirect = append(indirect, condDeps(key.Expr, child.rel, 0, lineage.Sort)...)
	}
	// A partition key that is a plain column keeps its floor: every
	// change of a partition, the retraction of its old first row too,
	// comes from a row of that partition. The other columns of a
	// retraction can be older than any watermark.
	cols := clearFloors(child.rel.cols)
	keyCols := make([]relCol, len(partition))
	for index, bound := range partition {
		keyCols[index] = relCol{name: bound.text, kind: bound.kind, floor: floorOf(number.Partition[index], bound, child.rel)}
		if bound.col >= 0 {
			cols[bound.col].floor = child.rel.cols[bound.col].floor
		}
	}
	cols = append(cols, relCol{name: number.Name, kind: row.KindInt})
	predicate := " = 1"
	if number.Limit > 1 {
		predicate = " <= " + strconv.Itoa(number.Limit)
	}
	out := rel{cols: cols, retracts: "row_number()" + predicate + " replaces ranked rows when an earlier row arrives"}.withEmpty(child.rel)
	operator := &op{rel: out, schema: out.schema(), inputs: []*op{child}, indirect: indirect,
		keeps: &stateNote{bound: floorsText(keyCols)}}
	if operator.keeps.bound != "" {
		ttl = nil
	}
	if ttl != nil {
		operator.keeps.ttl = ttl.text()
	}
	operator.provenance = make([]colFrom, width+1)
	for position := range width {
		operator.provenance[position] = identityFrom(0, position)
	}
	operator.provenance[width] = colFrom{origin: lineage.Generated}
	detail := number.text() + predicate
	operator.explain = newExplain("row number", detail, operator.schema, child)
	// Ties are broken on every column, so the parent's need does not
	// narrow the input: a column set to NULL below would change which of
	// two tied rows is first.
	operator.needIn = func([]bool) [][]bool { return nil }
	onlyInserts := child.rel.retracts == ""
	live, inSchema := child.rel.live, child.schema
	descending := make([]bool, len(number.Order))
	nullsLast := make([]bool, len(number.Order))
	for index, key := range number.Order {
		descending[index], nullsLast[index] = key.Desc, key.NullsLast
	}
	operator.add = func(graph *gctx, ids []dataflow.NodeID) dataflow.NodeID {
		input := ids[0]
		if live {
			cut := truncator(width)
			trim := dataflow.NewMap(input, cut).Parallel(func() func(row.Row) row.Row { return truncator(width) })
			input = graph.node(nil, rowNode(trim, operator.inputs, fixed(inSchema), "keep the bound columns"))
		}
		key, compare := partitionKey(partition), sortOrder(order, descending, nullsLast)
		var top *dataflow.DistinctNode[row.Row, row.Row]
		var ranked *dataflow.TopNNode
		if number.Limit == 1 {
			top = dataflow.NewTopOne(input, key, compare)
		} else {
			ranked = dataflow.NewTopN(input, key, compare, number.Limit, width)
			top = ranked.DistinctNode
		}
		if onlyInserts {
			top.OnlyInserts()
		}
		if test := expiryTest(graph, keyBounds(keyCols)); test != nil {
			top.ExpireWith(test)
		}
		if ttl != nil {
			top.ExpireAfter(ttl.in(graph))
		}
		if ranked != nil {
			return graph.node(operator.explain, dataflow.NewRowNode(ranked, []*row.Schema{inSchema}, fixed(operator.schema), detail))
		}
		first := graph.node(operator.explain, dataflow.NewRowNode(top, []*row.Schema{inSchema}, fixed(inSchema), detail))
		one := row.Make(row.Int(1))
		numbered := func(value row.Row) row.Row { return row.Concat(value, width, one) }
		number := dataflow.NewMap(first, numbered).Parallel(func() func(row.Row) row.Row { return numbered })
		return graph.node(nil, dataflow.NewRowNode(number, []*row.Schema{inSchema}, fixed(operator.schema), "number "+quoteIdent(numberName(operator.schema))))
	}
	return operator, nil
}

// numberName returns the name of the last column of schema.
func numberName(schema *row.Schema) string { return schema.Column(schema.Len() - 1).Name }

// partitionKey returns the key of a row's partition. Each key is a row of
// its own, because the node keeps it.
func partitionKey(keys []bexpr) func(row.Row) row.Row {
	positions := make([]int, len(keys))
	plain := true
	for index, key := range keys {
		positions[index] = key.col
		plain = plain && key.col >= 0
	}
	if plain {
		return func(value row.Row) row.Row { return row.Project(value, positions) }
	}
	return func(value row.Row) row.Row {
		values := make([]row.Value, len(keys))
		for index, key := range keys {
			values[index] = key.eval(value)
		}
		return row.Make(values...)
	}
}

// sortOrder returns the order of a RowNumber: by the keys, then, for rows
// that tie on every key, by their values column by column (NULL first),
// and last by their encoding, so that two different rows never tie.
func sortOrder(keys []bexpr, descending, nullsLast []bool) func(first, second row.Row) int {
	return func(first, second row.Row) int {
		for index, key := range keys {
			left, right := key.eval(first), key.eval(second)
			if left.IsNull() || right.IsNull() {
				if left.IsNull() == right.IsNull() {
					continue
				}
				if left.IsNull() == nullsLast[index] {
					return 1
				}
				return -1
			}
			order := row.Compare(left, right)
			if descending[index] {
				order = -order
			}
			if order != 0 {
				return order
			}
		}
		return compareRows(first, second)
	}
}

// compareRows orders two rows by their values, column by column (NULL
// first, as row.Compare does), then a shorter row first, then by their
// encoding, which tells apart values that compare equal, such as 1 and
// 1.0.
func compareRows(first, second row.Row) int {
	for index := range min(first.Len(), second.Len()) {
		if order := row.Compare(first.Get(index), second.Get(index)); order != 0 {
			return order
		}
	}
	if first.Len() != second.Len() {
		return first.Len() - second.Len()
	}
	return strings.Compare(first.Encoding(), second.Encoding())
}
