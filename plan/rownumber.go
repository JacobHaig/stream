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

// Ranking selects how a partition is numbered.
type Ranking uint8

const (
	NumberRows Ranking = iota // one number per copy
	Rank                      // peers share the position of their first copy
	DenseRank                 // one number per distinct order key
)

func (ranking Ranking) String() string {
	switch ranking {
	case NumberRows:
		return "row_number"
	case Rank:
		return "rank"
	case DenseRank:
		return "dense_rank"
	default:
		return "unknown"
	}
}

// RowNumber keeps ranks 1 to Limit and appends the rank as column Name.
// Equal ORDER BY keys sort by all input values for NumberRows. Rank and
// DenseRank include every peer at the cutoff. Insert-only inputs retain
// only the prefix. Retracting inputs need every live candidate.
type RowNumber struct {
	Input     Node
	Ranking   Ranking
	Partition []Expr
	Order     []SortKey
	Name      string
	Limit     int
	Pos       Pos // where the function is written (zero when unknown)
}

func (RowNumber) node() {}

// text returns the window as SQL: row_number() OVER (...).
func (number RowNumber) text() string {
	return number.Ranking.String() + "()" + windowText(number.Partition, number.Order)
}

func windowText(partitions []Expr, order []SortKey) string {
	var builder strings.Builder
	builder.WriteString(" OVER (")
	if len(partitions) > 0 {
		parts := make([]string, len(partitions))
		for index, partition := range partitions {
			parts[index] = str(partition)
		}
		builder.WriteString("PARTITION BY " + strings.Join(parts, ", "))
	}
	if len(order) > 0 {
		if len(partitions) > 0 {
			builder.WriteString(" ")
		}
		keys := make([]string, len(order))
		for index, key := range order {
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
	case number.Ranking > DenseRank:
		return nil, at(bindErr("unknown ranking function %d", number.Ranking), number.Pos)
	case number.Limit <= 0:
		return nil, at(bindErr("%s needs a positive limit, such as %s <= 3", number.text(), quoteIdent(number.Name)), number.Pos)
	case len(number.Order) == 0:
		return nil, at(bindErr("%s needs ORDER BY: it decides which row of a partition is first", number.text()), number.Pos)
	case number.Name == "":
		return nil, at(bindErr("%s needs a name for its column", number.text()), number.Pos)
	}
	predicate := number.predicate()
	spec := orderedWindow{partition: number.Partition, order: number.Order, pos: number.Pos, label: number.label(), detail: number.text() + predicate,
		reason: number.Ranking.String() + "()" + predicate + " replaces ranked rows when an earlier row arrives",
		cols:   []relCol{{name: number.Name, kind: row.KindInt}}, sources: []colFrom{{origin: lineage.Generated}}, ranking: number.Ranking, limit: number.Limit}
	return spec.compile(child, ttl)
}

// orderedWindow shares partitioning, tie order, watermark and TTL rules
// across ranking and offset functions.
type orderedWindow struct {
	partition             []Expr
	order                 []SortKey
	pos                   Pos
	label, detail, reason string
	cols                  []relCol
	sources               []colFrom
	ranking               Ranking
	limit                 int
	offsets               []dataflow.Offset
}

func (spec orderedWindow) compile(child *op, ttl *stateTTL) (*op, error) {
	width := child.rel.width()
	partition := make([]bexpr, len(spec.partition))
	var indirect []colDep
	for index, expression := range spec.partition {
		bound, err := bindExpr(expression, child.rel)
		if err != nil {
			return nil, at(err, spec.pos)
		}
		if len(spec.offsets) > 0 && bound.volatile {
			return nil, at(bindErr("lag and lead need deterministic partition and order keys"), spec.pos)
		}
		partition[index] = bound
		indirect = append(indirect, condDeps(expression, child.rel, 0, lineage.GroupBy)...)
	}
	order := make([]bexpr, len(spec.order))
	for index, key := range spec.order {
		bound, err := bindExpr(key.Expr, child.rel)
		if err != nil {
			return nil, at(err, spec.pos)
		}
		if len(spec.offsets) > 0 && bound.volatile {
			return nil, at(bindErr("lag and lead need deterministic partition and order keys"), spec.pos)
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
		keyCols[index] = relCol{name: bound.text, kind: bound.kind, floor: floorOf(spec.partition[index], bound, child.rel)}
		if bound.col >= 0 {
			cols[bound.col].floor = child.rel.cols[bound.col].floor
		}
	}
	cols = append(cols, spec.cols...)
	out := rel{cols: cols, retracts: spec.reason}.withEmpty(child.rel)
	operator := &op{rel: out, schema: out.schema(), inputs: []*op{child}, indirect: indirect,
		keeps: &stateNote{bound: floorsText(keyCols)}}
	if operator.keeps.bound != "" {
		ttl = nil
	}
	if ttl != nil {
		operator.keeps.ttl = ttl.text()
	}
	operator.provenance = make([]colFrom, width+len(spec.cols))
	for position := range width {
		operator.provenance[position] = identityFrom(0, position)
	}
	copy(operator.provenance[width:], spec.sources)
	detail := spec.detail
	operator.explain = newExplain(spec.label, detail, operator.schema, child)
	// Ties are broken on every column, so the parent's need does not
	// narrow the input: a column set to NULL below would change which of
	// two tied rows is first.
	operator.needIn = func([]bool) [][]bool { return nil }
	onlyInserts := child.rel.retracts == ""
	live, inSchema := child.rel.live, child.schema
	descending := make([]bool, len(spec.order))
	nullsLast := make([]bool, len(spec.order))
	for index, key := range spec.order {
		descending[index], nullsLast[index] = key.Desc, key.NullsLast
	}
	operator.add = func(graph *gctx, ids []dataflow.NodeID) dataflow.NodeID {
		input := ids[0]
		if live {
			cut := truncator(width)
			trim := dataflow.NewMap(input, cut).Parallel(func() func(row.Row) row.Row { return truncator(width) })
			input = graph.node(nil, rowNode(trim, operator.inputs, fixed(inSchema), "keep the bound columns"))
		}
		key, compareKeys := partitionKey(partition), sortOrder(order, descending, nullsLast)
		compare := func(first, second row.Row) int {
			if result := compareKeys(first, second); result != 0 {
				return result
			}
			return compareRows(first, second)
		}
		var top *dataflow.DistinctNode[row.Row, row.Row]
		var neighbours *dataflow.OffsetNode
		var ranked *dataflow.TopNNode
		if len(spec.offsets) > 0 {
			neighbours = dataflow.NewOffset(input, key, compare, width, spec.offsets)
			top = neighbours.DistinctNode
		} else if spec.limit == 1 && spec.ranking == NumberRows {
			top = dataflow.NewTopOne(input, key, compare)
		} else {
			ranked = dataflow.NewTopN(input, key, compare, spec.limit, width)
			if spec.ranking != NumberRows {
				ranked.WithTies(func(first, second row.Row) bool { return compareKeys(first, second) == 0 }, spec.ranking == DenseRank)
			}
			top = ranked.DistinctNode
		}
		if onlyInserts && neighbours == nil {
			top.OnlyInserts()
		}
		if test := expiryTest(graph, keyBounds(keyCols)); test != nil {
			top.ExpireWith(test)
		}
		if ttl != nil {
			top.ExpireAfter(ttl.in(graph))
		}
		if neighbours != nil {
			return graph.node(operator.explain, dataflow.NewRowNode(neighbours, []*row.Schema{inSchema}, fixed(operator.schema), detail))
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

func (number RowNumber) label() string {
	return strings.ReplaceAll(number.Ranking.String(), "_", " ")
}

func (number RowNumber) predicate() string {
	if number.Limit == 1 {
		return " = 1"
	}
	return " <= " + strconv.Itoa(number.Limit)
}

// sortOrder compares only the ORDER BY keys, so zero means SQL peers.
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
		return 0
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
