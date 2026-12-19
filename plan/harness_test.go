package plan

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/uhstray-io/stream/internal/dataflow"
	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/zset"
)

// memSource is a source whose batches the test passes to run directly.
type memSource struct {
	name       string
	schema     *row.Schema
	retracting bool
}

func (s *memSource) Name() string                                { return s.name }
func (s *memSource) Schema(context.Context) (*row.Schema, error) { return s.schema, nil }
func (s *memSource) Latest(context.Context, []byte) ([]byte, error) {
	return nil, nil
}
func (s *memSource) Read(context.Context, []byte, []byte) (Batch, error) {
	return Batch{}, nil
}
func (s *memSource) AppendOnly() bool { return !s.retracting }

func schema(spec string) *row.Schema {
	var cols []row.Column
	for i, f := range strings.Split(spec, ",") {
		name, kind, _ := strings.Cut(strings.TrimSpace(f), " ")
		column := row.Column{ID: i + 1, Name: name, Nullable: true}
		// decimal(p;s): a comma would split the spec.
		if digits, isDecimal := strings.CutPrefix(kind, "decimal("); isDecimal {
			if _, err := fmt.Sscanf(digits, "%d;%d)", &column.Precision, &column.Scale); err != nil {
				panic(err)
			}
			kind = "decimal"
		}
		k, err := row.ParseKind(kind)
		if err != nil {
			panic(err)
		}
		column.Kind = k
		cols = append(cols, column)
	}
	return row.MustSchema(cols...)
}

// runner runs a compiled program epoch by epoch and integrates every
// table.
type runner struct {
	t       testing.TB
	prog    *Program
	g       *dataflow.Graph
	sources map[string]dataflow.NodeID
	tables  map[string]dataflow.NodeID
	state   map[string]map[row.Row]int64
	schemas map[string]*row.Schema
	last    *dataflow.Result
}

func compileT(t testing.TB, p *Pipeline) *Program {
	t.Helper()
	prog, err := Compile(context.Background(), p)
	if err != nil {
		t.Fatalf("Compile: %v", err)
	}
	return prog
}

func newRunner(t testing.TB, prog *Program) *runner {
	r := &runner{t: t, prog: prog, g: prog.NewGraph(), sources: map[string]dataflow.NodeID{},
		tables: map[string]dataflow.NodeID{}, state: map[string]map[row.Row]int64{}, schemas: map[string]*row.Schema{}}
	for _, n := range r.g.Nodes() {
		switch n := n.(type) {
		case dataflow.Source:
			r.sources[n.Name()] = n.(dataflow.Node).ID()
		case dataflow.Table:
			r.tables[n.Name()] = n.(dataflow.Node).ID()
			r.state[n.Name()] = map[row.Row]int64{}
		}
	}
	return r
}

// step runs one epoch with the given batches, keyed by source name.
func (r *runner) step(in map[string]Batch) error {
	r.t.Helper()
	m := map[dataflow.NodeID]any{}
	for name, b := range in {
		id, ok := r.sources[name]
		if !ok {
			r.t.Fatalf("no source %s", name)
		}
		m[id] = b
	}
	res, err := r.g.Exec(context.Background(), m)
	if err != nil {
		return err
	}
	r.last = res
	for name, id := range r.tables {
		out := res.Output(id)
		if out == nil {
			continue
		}
		b, ok := out.(Batch)
		if !ok {
			r.t.Fatalf("table %s output is %T", name, out)
		}
		if b.Schema != nil {
			r.schemas[name] = b.Schema
		}
		st := r.state[name]
		for _, c := range b.Rows {
			st[c.Row] += c.Weight
			if st[c.Row] == 0 {
				delete(st, c.Row)
			}
		}
	}
	return nil
}

func (r *runner) mustStep(in map[string]Batch) {
	r.t.Helper()
	if err := r.step(in); err != nil {
		r.t.Fatalf("step: %v", err)
	}
}

// rows returns the contents of a table as sorted text.
func (r *runner) rows(table string) []string {
	return bagText(r.state[table])
}

func bagText(m map[row.Row]int64) []string {
	var out []string
	for x, w := range m {
		s := x.String()
		if w != 1 {
			s += fmt.Sprintf(" x%d", w)
		}
		out = append(out, s)
	}
	slices.Sort(out)
	return out
}

func ins(s *row.Schema, rows ...row.Row) Batch {
	b := Batch{Schema: s}
	for _, x := range rows {
		b.Rows = append(b.Rows, zset.Change[row.Row]{Row: x, Weight: 1})
	}
	return b
}

func del(s *row.Schema, rows ...row.Row) Batch {
	b := Batch{Schema: s}
	for _, x := range rows {
		b.Rows = append(b.Rows, zset.Change[row.Row]{Row: x, Weight: -1})
	}
	return b
}

func R(vals ...any) row.Row {
	vs := make([]row.Value, len(vals))
	for i, v := range vals {
		x, err := ValueOf(v)
		if err != nil {
			panic(err)
		}
		vs[i] = x
	}
	return row.Make(vs...)
}

func mv(name string, q Node) *Table { return &Table{Name: name, Kind: MaterializedView, Query: q} }

func pipe(tables ...*Table) *Pipeline { return &Pipeline{Name: "p", Parallelism: 1, Tables: tables} }
