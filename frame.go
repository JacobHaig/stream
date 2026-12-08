package stream

import (
	"errors"
	"fmt"
	"strings"

	"github.com/uhstray-io/stream/internal/sql/bind"
	"github.com/uhstray-io/stream/plan"
)

// DataFrame is a query over rows with no declared type: a source, a table
// of the pipeline, or operators over them. Columns are named by strings and
// the schema comes from the data. Every method returns a new DataFrame and
// leaves the receiver unchanged, so a DataFrame can be reused.
//
// A mistake (a bad SQL fragment, a bad argument) is kept in the DataFrame
// and reported, with the table it belongs to, when the pipeline is built.
// Column names are checked then too, against the schemas of the sources.
type DataFrame struct {
	p    *Pipeline
	node plan.Node
	err  error
}

func (d *DataFrame) with(n plan.Node, err error) *DataFrame {
	return &DataFrame{p: d.p, node: n, err: errors.Join(d.err, err)}
}

func (d *DataFrame) fail(err error) *DataFrame { return d.with(d.node, err) }

// Plan returns the logical plan of the query, or the errors found while it
// was built.
func (d *DataFrame) Plan() (plan.Node, error) { return d.node, d.err }

// Err returns the errors found while the query was built, if any.
func (d *DataFrame) Err() error { return d.err }

// Select keeps the given columns, in order. A string is a column name, "*"
// is all columns (and follows columns the input gains later), and "t.*" is
// all columns of table t. An Expr adds a computed column; name it with As.
//
//	views.Select("user_id", "page", "day")
//	views.Select("*", Col("n").Mul(2).As("twice"))
func (d *DataFrame) Select(cols ...any) *DataFrame {
	if len(cols) == 0 {
		return d.fail(errors.New("Select: no columns"))
	}
	if len(cols) == 1 && cols[0] == "*" {
		return d
	}
	p := plan.Project{Input: d.node}
	var errs []error
	for _, c := range cols {
		it, err := selectItem(c)
		if err != nil {
			errs = append(errs, fmt.Errorf("Select(%v): %w", c, err))
		}
		p.Items = append(p.Items, it)
	}
	return d.with(p, errors.Join(errs...))
}

func selectItem(c any) (plan.Item, error) {
	switch c := c.(type) {
	case string:
		if c == "*" {
			return plan.Item{Star: true}, nil
		}
		if t, ok := strings.CutSuffix(c, ".*"); ok && t != "" {
			return plan.Item{Star: true, Table: t}, nil
		}
		e, err := columnArg(c)
		return plan.Item{Expr: e}, err
	case Expr:
		e, err := c.Plan()
		it := plan.Item{Expr: e, Name: c.name}
		if col, ok := e.(plan.Col); ok && col.Name == c.name {
			it.Name = ""
		}
		return it, err
	case Agg:
		return plan.Item{}, errors.New("an aggregate needs GroupBy(...).Agg, or SelectExpr(\"count(*) AS n\")")
	}
	return plan.Item{}, fmt.Errorf("%T is not a column; use a column name or an Expr", c)
}

// SelectExpr is Select with SQL select items: "lower(page) AS page", "day",
// "* EXCEPT (op)". Aggregates without a GROUP BY ("count(*) AS n") give a
// one-row aggregate over the whole input.
func (d *DataFrame) SelectExpr(items ...string) *DataFrame {
	if len(items) == 0 {
		return d.fail(errors.New("SelectExpr: no items"))
	}
	n, err := bind.SelectList(d.p.bindConfig(), "SelectExpr", d.node, items)
	if err != nil {
		return d.fail(err)
	}
	return d.with(n, nil)
}

// Where keeps the rows for which cond is TRUE. cond is an Expr, or SQL text
// such as "user_id IS NOT NULL".
func (d *DataFrame) Where(cond any) *DataFrame {
	e, err := d.p.condition("Where", cond)
	if err != nil {
		return d.fail(err)
	}
	return d.with(plan.Filter{Input: d.node, Cond: e}, nil)
}

// Filter is Where.
func (d *DataFrame) Filter(cond any) *DataFrame { return d.Where(cond) }

// WithColumn adds the column name computed by e (an Expr or SQL text), or
// replaces the column of that name in place. A new column is appended
// after the input's columns.
func (d *DataFrame) WithColumn(name string, e any) *DataFrame {
	x, err := d.p.condition("WithColumn("+name+")", e)
	if err != nil {
		return d.fail(err)
	}
	return d.with(plan.Project{Input: d.node, Items: []plan.Item{
		{Star: true, Replace: []plan.Item{{Expr: x, Name: name}}},
	}}, nil)
}

// Drop removes columns. Columns the input gains later are kept.
func (d *DataFrame) Drop(cols ...string) *DataFrame {
	if len(cols) == 0 {
		return d
	}
	return d.with(plan.Project{Input: d.node, Items: []plan.Item{{Star: true, Except: cols}}}, nil)
}

// Rename renames column from to to, in place.
func (d *DataFrame) Rename(from, to string) *DataFrame {
	if from == "" || to == "" {
		return d.fail(errors.New("Rename: empty column name"))
	}
	return d.with(plan.Project{Input: d.node, Items: []plan.Item{
		{Star: true, Rename: []plan.Rename{{From: from, To: to}}},
	}}, nil)
}

// Alias names this input for qualified column references (alias.col) in a
// join.
func (d *DataFrame) Alias(name string) *DataFrame {
	return d.with(bind.Alias(d.node, name), nil)
}

// Distinct removes duplicate rows.
func (d *DataFrame) Distinct() *DataFrame { return d.with(plan.Distinct{Input: d.node}, nil) }

// Union appends the rows of others (UNION ALL). The inputs need the same
// number of columns; names come from d.
func (d *DataFrame) Union(others ...*DataFrame) *DataFrame {
	u := plan.Union{Inputs: []plan.Node{d.node}}
	var err error
	for _, o := range others {
		if o.p != d.p {
			err = errors.Join(err, errors.New("Union: the inputs belong to different pipelines"))
		}
		u.Inputs = append(u.Inputs, o.node)
		err = errors.Join(err, o.err)
	}
	return d.with(u, err)
}

// JoinOption chooses the kind of a join. The default is an inner join.
type JoinOption uint8

// The join options.
const (
	Inner JoinOption = iota + 1 // rows with a match on both sides (the default)
	Left                        // every left row; right columns are NULL without a match
	Right                       // every right row
	Full                        // every row of both sides
	Semi                        // left rows that have a match (left columns only)
	Anti                        // left rows that have no match (left columns only)
	// Lookup makes the join stream-static: each new left row is joined with
	// the right side as it is at that time, and later right changes do not
	// change past output.
	Lookup
)

// Join joins d with other on a condition: an Expr or SQL text, which must
// contain at least one equality between the two sides.
//
//	views.Join(users, Col("user_id").Eq(Col("id")))
//	views.Join(users, "user_id = id", stream.Left)
func (d *DataFrame) Join(other *DataFrame, on any, opts ...JoinOption) *DataFrame {
	cond, err := d.p.condition("Join", on)
	if err != nil {
		return d.fail(err)
	}
	j := plan.Join{Left: d.node, Right: other.node, Kind: plan.InnerJoin, On: cond}
	for _, o := range opts {
		switch o {
		case Inner:
			j.Kind = plan.InnerJoin
		case Left:
			j.Kind = plan.LeftJoin
		case Right:
			j.Kind = plan.RightJoin
		case Full:
			j.Kind = plan.FullJoin
		case Semi:
			j.Kind = plan.SemiJoin
		case Anti:
			j.Kind = plan.AntiJoin
		case Lookup:
			j.Lookup = true
		default:
			err = errors.Join(err, fmt.Errorf("Join: unknown option %d", o))
		}
	}
	if other.p != d.p {
		err = errors.Join(err, errors.New("Join: the inputs belong to different pipelines"))
	}
	return d.with(j, errors.Join(err, other.err))
}

// GroupBy groups rows by columns (names or Exprs) for Agg.
//
//	views.GroupBy("day").Agg(stream.Count().As("views"))
func (d *DataFrame) GroupBy(cols ...any) *Grouped {
	g := &Grouped{d: d}
	var errs []error
	for _, c := range cols {
		e, err := columnArg(c)
		if err != nil {
			errs = append(errs, fmt.Errorf("GroupBy(%v): %w", c, err))
			continue
		}
		it := plan.Item{Expr: e}
		if x, ok := c.(Expr); ok && x.name != "" {
			if col, ok := e.(plan.Col); !ok || col.Name != x.name {
				it.Name = x.name
			}
		}
		g.keys = append(g.keys, it)
	}
	g.err = errors.Join(errs...)
	return g
}

// Grouped is a DataFrame grouped by keys; call Agg.
type Grouped struct {
	d    *DataFrame
	keys []plan.Item
	err  error
}

// Agg computes aggregates per group. The output columns are the group keys,
// then the aggregates.
func (g *Grouped) Agg(aggs ...Agg) *DataFrame {
	a := plan.Aggregate{Input: g.d.node, Keys: g.keys}
	errs := []error{g.err}
	for _, x := range aggs {
		errs = append(errs, x.err)
		a.Aggs = append(a.Aggs, x.a)
	}
	if len(aggs) == 0 && len(g.keys) == 0 {
		errs = append(errs, errors.New("Agg: no keys and no aggregates"))
	}
	return g.d.with(a, errors.Join(errs...))
}

// Count is Agg(Count().As("count")).
func (g *Grouped) Count() *DataFrame { return g.Agg(Count().As("count")) }
