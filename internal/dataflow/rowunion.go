package dataflow

import (
	"context"
	"fmt"

	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/zset"
)

// RowUnionByName is the union of dynamic inputs whose columns are matched
// by name, not position (UNION ALL BY NAME). Each output column takes the
// input column of the same name, or NULL when the input has none; values
// are converted to the output column's kind.
//
// Unless the node is fixed, a column that an input gains at run time and
// that the output does not have yet is appended to the output, in the order
// in which the node first sees them: within one epoch, first input first,
// then each input's column order. That order is not part of a snapshot; it
// is recorded by the stored schema of the target table, which the compiler
// reads back (plan.TableSchema) so that a new graph keeps the positions.
type RowUnionByName struct {
	nodeBase
	stateless
	last  []*row.Schema
	out   *row.Schema
	fixed bool
	cast  func(row.Value, row.Kind) row.Value
	maps  []nameMap

	tracks bool // it carries origins; see TrackOrigins
}

type nameMap struct {
	in, out *row.Schema
	pos     []int  // per output column: the input position, or past the end
	casts   []bool // per output column: the value needs a conversion
	any     bool   // some column needs a conversion
}

// NewRowUnionByName returns a by-name union of inputs. bound holds the input
// schemas at compile time and out the output schema. cast converts a value
// to a kind (NULL when it cannot).
func NewRowUnionByName(inputs []NodeID, bound []*row.Schema, out *row.Schema, fixed bool, cast func(row.Value, row.Kind) row.Value) *RowUnionByName {
	return &RowUnionByName{
		nodeBase: newBase("union_by_name", inputs...),
		last:     append([]*row.Schema(nil), bound...),
		out:      out,
		fixed:    fixed,
		cast:     cast,
		maps:     make([]nameMap, len(inputs)),
	}
}

// OutputSchema returns the current output schema.
func (n *RowUnionByName) OutputSchema() *row.Schema { return n.out }

// Detail implements Describer.
func (n *RowUnionByName) Detail() string { return "BY NAME" }

// Step implements Node.
func (n *RowUnionByName) Step(_ context.Context, inputs []any) (any, error) {
	batches := make([]RowBatch, len(inputs))
	for i, v := range inputs {
		b, err := rowBatchOf(v)
		if err != nil {
			return nil, err
		}
		if b.Schema != nil && b.Schema.Len() >= n.last[i].Len() {
			n.last[i] = b.Schema
		}
		batches[i] = b
	}
	if !n.fixed {
		if err := n.grow(); err != nil {
			return nil, err
		}
	}
	var out zset.Batch[row.Row]
	var from []Origin
	var b row.Builder
	for i, in := range batches {
		if n.tracks {
			if err := checkOrigins(in); err != nil {
				return nil, err
			}
			from = addOrigins(from, len(out), in.Origins, len(in.Rows))
		}
		if len(in.Rows) == 0 {
			continue
		}
		m := n.mapping(i)
		for _, c := range in.Rows {
			r := c.Row
			if !m.any {
				r = row.Project(r, m.pos)
			} else {
				for j, p := range m.pos {
					v := r.Get(p)
					if m.casts[j] {
						v = n.cast(v, n.out.Column(j).Kind)
					}
					b.Set(j, v)
				}
				r = b.Row()
			}
			out = append(out, zset.Change[row.Row]{Row: r, Weight: c.Weight})
		}
	}
	return RowBatch{Schema: n.out, Rows: out, Origins: from}, nil
}

// grow appends the input columns the output does not have.
func (n *RowUnionByName) grow() error {
	var add []row.Column
	for _, s := range n.last {
		for j := range s.Len() {
			c := s.Column(j)
			if _, ok := n.out.Index(c.Name); ok || hasColumn(add, c.Name) {
				continue
			}
			add = append(add, c)
		}
	}
	if len(add) == 0 {
		return nil
	}
	cols := n.out.Columns()
	for _, c := range add {
		c.ID = len(cols) + 1
		c.Nullable = true
		cols = append(cols, c)
	}
	s, err := row.NewSchema(cols...)
	if err != nil {
		return fmt.Errorf("union by name: %w", err)
	}
	n.out = s
	return nil
}

func hasColumn(cols []row.Column, name string) bool {
	for _, c := range cols {
		if c.Name == name {
			return true
		}
	}
	return false
}

// mapping returns the column mapping of input i for its current schema.
func (n *RowUnionByName) mapping(i int) *nameMap {
	m := &n.maps[i]
	in := n.last[i]
	if m.in == in && m.out == n.out {
		return m
	}
	m.in, m.out, m.any = in, n.out, false
	m.pos = make([]int, n.out.Len())
	m.casts = make([]bool, n.out.Len())
	for j := range n.out.Len() {
		oc := n.out.Column(j)
		p, ok := in.Index(oc.Name)
		if !ok {
			m.pos[j] = 1 << 30
			continue
		}
		m.pos[j] = p
		if k := in.Column(p).Kind; k != oc.Kind && k != row.KindNull && oc.Kind != row.KindNull {
			m.casts[j] = true
			m.any = true
		}
	}
	return m
}
