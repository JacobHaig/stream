package plan

import (
	"math"
	"strconv"
	"strings"

	"github.com/uhstray-io/stream/internal/dataflow"
	"github.com/uhstray-io/stream/lineage"
	"github.com/uhstray-io/stream/row"
)

// OffsetWindow evaluates lag and lead together so identical copies have
// consistent positions across all the expressions in the select list.
type OffsetWindow struct {
	Input     Node
	Partition []Expr
	Order     []SortKey
	Columns   []OffsetColumn
	Pos       Pos
}

func (OffsetWindow) node() {}

// ConstantOffset folds a SQL window offset without reading any input.
func ConstantOffset(expression Expr) (int64, bool) {
	bound, err := bindExpr(expression, rel{})
	if err != nil || !bound.konst || bound.val.Kind() != row.KindInt || bound.val.Int() == math.MinInt64 {
		return 0, false
	}
	return bound.val.Int(), true
}

// OffsetColumn describes one lag or lead call in an OffsetWindow.
type OffsetColumn struct {
	Name           string
	Lead           bool
	Offset         int64
	Value, Default Expr
}

func (window OffsetWindow) text() string {
	parts := make([]string, len(window.Columns))
	for index, column := range window.Columns {
		name := "lag"
		if column.Lead {
			name = "lead"
		}
		parts[index] = name + "(" + str(column.Value) + ", " + strconv.FormatInt(column.Offset, 10) + ", " + str(column.Default) + ")" + windowText(window.Partition, window.Order) + " AS " + quoteIdent(column.Name)
	}
	return strings.Join(parts, ", ")
}

func offsetOp(window OffsetWindow, child *op, ttl *stateTTL) (*op, error) {
	if len(window.Order) == 0 || len(window.Columns) == 0 {
		return nil, at(bindErr("lag and lead need an expression and ORDER BY"), window.Pos)
	}
	spec := orderedWindow{partition: window.Partition, order: window.Order, pos: window.Pos, label: "offset window", detail: window.text(), reason: "lag or lead can change when a neighbour changes"}
	for _, column := range window.Columns {
		value, err := bindExpr(column.Value, child.rel)
		if err != nil {
			return nil, at(err, window.Pos)
		}
		fallback, err := bindExpr(column.Default, child.rel)
		if err != nil {
			return nil, at(err, window.Pos)
		}
		if value.volatile || fallback.volatile {
			return nil, at(bindErr("lag and lead need deterministic values and defaults"), window.Pos)
		}
		target, compatible := commonType(value.typ(), fallback.typ())
		if !compatible {
			return nil, at(bindErr("incompatible value and default for %s: %s and %s", column.Name, value.typ(), fallback.typ()), window.Pos)
		}
		distance := column.Offset
		if distance == math.MinInt64 {
			return nil, at(bindErr("window offset is out of range"), window.Pos)
		}
		if !column.Lead {
			distance = -distance
		}
		spec.offsets = append(spec.offsets, dataflow.Offset{Distance: distance, Value: widenTo(value, target), Default: widenTo(fallback, target)})
		spec.cols = append(spec.cols, relCol{name: column.Name, kind: target.kind, decimal: target.decimal, nested: target.nested})
		from := colFrom{}
		for _, expression := range []Expr{column.Value, column.Default} {
			for _, position := range exprCols(expression, child.rel) {
				from.deps = append(from.deps, colDep{input: 0, col: position, how: lineage.Transform, text: spec.detail})
			}
		}
		if len(from.deps) == 0 {
			from.origin = lineage.Generated
		}
		spec.sources = append(spec.sources, from)
	}
	return spec.compile(child, ttl)
}
