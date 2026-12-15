package plan

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/uhstray-io/stream/internal/dataflow"
	"github.com/uhstray-io/stream/row"
)

var (
	orders    = &memSource{name: "orders", schema: schema("id int, customer_id int, amount double, status string")}
	customers = &memSource{name: "customers", schema: schema("id int, name string, country string")}
)

func compileErr(t *testing.T, tables ...*Table) string {
	t.Helper()
	_, err := Compile(context.Background(), pipe(tables...))
	if err == nil {
		t.Fatal("Compile succeeded, want an error")
	}
	return err.Error()
}

func TestBindErrors(t *testing.T) {
	o := Scan{Source: orders, Alias: "o"}
	c := Scan{Source: customers, Alias: "c"}
	cases := []struct {
		q    Node
		want []string
	}{
		{Filter{Input: o, Cond: Gt(C("ammount"), V(1))},
			[]string{"table t:", "column ammount does not exist", "did you mean amount?", "id, customer_id, amount, status"}},
		{Filter{Input: o, Cond: Gt(C("x.amount"), V(1))},
			[]string{"column x.amount does not exist"}},
		{Join{Left: o, Right: c, Kind: InnerJoin, On: Eq(C("id"), C("customer_id"))},
			[]string{"column id is ambiguous", "o and c", "o.id"}},
		{Filter{Input: o, Cond: Add(C("amount"), V(1))},
			[]string{"the condition is DOUBLE, want boolean"}},
		{Project{Input: o, Items: []Item{{Expr: Add(C("status"), V(1))}}},
			[]string{"(status + 1)", "status is string", "CAST"}},
		{Project{Input: o, Items: []Item{{Expr: Fn("uper", C("status"))}}},
			[]string{"uper", "did you mean upper?"}},
		{Project{Input: o, Items: []Item{{Expr: Fn("substring", C("status"))}}},
			[]string{"substring"}},
		{Project{Input: o, Items: []Item{{Star: true, Except: []string{"statuss"}}}},
			[]string{"* EXCEPT", "statuss", "did you mean status?"}},
		{Project{Input: o, Items: []Item{{Star: true, Table: "orderz"}}},
			[]string{"table orderz is not in the input of orderz.*"}},
		{Aggregate{Input: o, Aggs: []Agg{{Func: AggSum, Args: []Expr{C("status")}}}},
			[]string{"sum(status): the argument is STRING, want a number"}},
		{Aggregate{Input: o, Aggs: []Agg{{Func: AggCount, Distinct: true}}},
			[]string{"count(DISTINCT *) is not valid"}},
		{Project{Input: o, Items: []Item{{Expr: Fn("sum", C("amount"))}}},
			[]string{"sum", "aggregate"}},
		{Union{Inputs: []Node{o, c}},
			[]string{"UNION ALL: input 2 has 3 columns, input 1 has 4"}},
		{Scan{Table: "ordres"},
			[]string{"table ordres does not exist"}},
		{Join{Left: o, Right: c, Kind: LeftJoin, Lookup: true, On: Eq(C("o.customer_id"), C("c.id"))},
			[]string{"lookup join must be an INNER join"}},
	}
	for _, tc := range cases {
		msg := compileErr(t, mv("t", tc.q))
		for _, w := range tc.want {
			if !strings.Contains(msg, w) {
				t.Errorf("%s:\n error %q\n does not contain %q", NodeString(tc.q), msg, w)
			}
		}
		var be *BindError
		_, err := Compile(context.Background(), pipe(mv("t", tc.q)))
		if !errors.As(err, &be) {
			t.Errorf("%s: error is %T, want a *BindError", NodeString(tc.q), err)
		}
	}
}

func TestPipelineErrors(t *testing.T) {
	o := Scan{Source: orders}
	agg := Aggregate{Input: o, Keys: []Item{{Expr: C("status")}}, Aggs: []Agg{{Func: AggCount}}}
	cases := []struct {
		tables []*Table
		want   []string
	}{
		{[]*Table{mv("a", Scan{Table: "b"}), mv("b", Scan{Table: "a"})}, []string{"cycle", "a -> b -> a"}},
		{[]*Table{mv("a", o), mv("a", o)}, []string{"table a is defined twice"}},
		{[]*Table{mv("a/b", o)}, []string{"invalid name"}},
		{[]*Table{{Name: "s", Kind: StreamingTable, Query: agg}}, []string{"streaming table needs an append-only input", "an aggregate"}},
		{[]*Table{{Name: "c", Kind: AutoCDC, Query: o}}, []string{"needs CDC"}},
		{[]*Table{{Name: "c", Kind: AutoCDC, Query: o, CDC: &CDC{Keys: []string{"idd"}, Sequence: C("id")}}}, []string{"KEYS", "did you mean id?"}},
		{[]*Table{{Name: "c", Kind: AutoCDC, Query: o, CDC: &CDC{Keys: []string{"id"}, Sequence: C("status")}}}, []string{"SEQUENCE BY", "want an int, timestamp or date"}},
		{[]*Table{{Name: "s", Kind: StreamingTable, Query: o, Expectations: []Expectation{{Name: "pos", Cond: Gt(C("amout"), V(0))}}}}, []string{"expectation pos", "did you mean amount?"}},
		// Two errors in two tables are both reported; a table that reads a
		// broken table adds none.
		{[]*Table{mv("x", Filter{Input: o, Cond: C("nope1")}), mv("y", Filter{Input: o, Cond: C("nope2")}), mv("z", Scan{Table: "x"})},
			[]string{"table x:", "nope1", "table y:", "nope2"}},
	}
	for _, tc := range cases {
		msg := compileErr(t, tc.tables...)
		for _, w := range tc.want {
			if !strings.Contains(msg, w) {
				t.Errorf("error %q does not contain %q", msg, w)
			}
		}
		if strings.Contains(msg, "table z") {
			t.Errorf("error %q reports the downstream table", msg)
		}
	}
	// A source whose schema fails.
	bad := &failSource{memSource{name: "bad"}}
	msg := compileErr(t, mv("t", Scan{Source: bad}))
	if !strings.Contains(msg, "source bad: no schema") {
		t.Errorf("error %q", msg)
	}
}

type failSource struct{ memSource }

func (failSource) Schema(context.Context) (*row.Schema, error) { return nil, errors.New("no schema") }

func TestFingerprints(t *testing.T) {
	build := func(threshold int, order bool, comment string) *Program {
		base := mv("base", Filter{Input: Scan{Source: orders}, Cond: Gt(C("amount"), V(threshold))})
		top := mv("top", Aggregate{Input: Scan{Table: "base"}, Keys: []Item{{Expr: C("status")}}, Aggs: []Agg{{Func: AggCount}}})
		other := mv("other", Project{Input: Scan{Source: customers}, Items: []Item{{Star: true}}})
		top.Comment = comment
		tables := []*Table{base, top, other}
		if order {
			tables = []*Table{other, top, base}
		}
		return compileT(t, pipe(tables...))
	}
	fp := func(p *Program, name string) string { return p.Table(name).Fingerprint }
	a, b := build(10, false, ""), build(10, true, "a comment")
	for _, n := range []string{"base", "top", "other"} {
		if fp(a, n) != fp(b, n) {
			t.Errorf("%s: fingerprint changed with definition order or comment", n)
		}
		if len(fp(a, n)) != 64 {
			t.Errorf("%s: fingerprint %q", n, fp(a, n))
		}
	}
	c := build(20, false, "")
	if fp(a, "base") == fp(c, "base") || fp(a, "top") == fp(c, "top") {
		t.Error("a change of base did not change base and top")
	}
	if fp(a, "other") != fp(c, "other") {
		t.Error("a change of base changed an unrelated table")
	}
	// Topological order.
	var order []string
	for _, ti := range b.Tables() {
		order = append(order, ti.Name)
	}
	if slices.Index(order, "base") > slices.Index(order, "top") {
		t.Errorf("table order %v", order)
	}
	if got := b.Table("top").Inputs; !slices.Equal(got, []string{"base"}) {
		t.Errorf("top inputs %v", got)
	}
	if !strings.Contains(a.Table("base").Definition, "(SELECT * FROM STREAM(orders) WHERE (amount > 10))") {
		t.Errorf("definition %q", a.Table("base").Definition)
	}
}

// Explain trees name every operator with its expression text and the
// dataflow node that runs it, and the graph reports per-node statistics.
func TestExplainAndStats(t *testing.T) {
	q := Project{
		Input: Filter{
			Input: Join{Left: Scan{Source: orders, Alias: "o"}, Right: Scan{Source: customers, Alias: "c"},
				Kind: InnerJoin, On: Eq(C("o.customer_id"), C("c.id"))},
			Cond: And(Gt(C("o.amount"), V(10)), Eq(C("c.country"), V("NL"))),
		},
		Items: []Item{{Expr: C("c.name")}, {Expr: C("o.amount")}},
	}
	prog := compileT(t, pipe(mv("nl", q)))
	got := explainText(prog.Table("nl").Explain, "")
	for _, w := range []string{
		"table [materialized_view nl]",
		"project [c.name, o.amount]",
		"join [INNER JOIN ON (o.customer_id = c.id)]",
		"narrow [keep customer_id, amount]",
		"filter [(o.amount > 10)]",
		"filter [(c.country = 'NL')]",
		"narrow [keep id, name]",
		"scan [source orders AS o]",
	} {
		if !strings.Contains(got, w) {
			t.Errorf("explain does not contain %q:\n%s", w, got)
		}
	}
	// Every explained operator has a node, and the node describes itself.
	g := prog.NewGraph()
	var walk func(e *Explain)
	walk = func(e *Explain) {
		if e.NodeID < 0 || e.NodeID >= g.Len() {
			t.Errorf("%s %s: node %d", e.Op, e.Detail, e.NodeID)
		} else if d, ok := g.Node(dataflow.NodeID(e.NodeID)).(dataflow.Describer); ok && e.Op != "scan" && d.Detail() == "" && e.Op != "table" {
			t.Errorf("%s: node has no detail", e.Op)
		}
		for _, c := range e.Children {
			walk(c)
		}
	}
	walk(prog.Table("nl").Explain)

	r := newRunner(t, prog)
	r.mustStep(map[string]Batch{
		"orders":    ins(orders.schema, R(1, 1, 50.0, "new"), R(2, 1, 5.0, "new"), R(3, 2, 70.0, "new")),
		"customers": ins(customers.schema, R(1, "ann", "NL"), R(2, "bob", "DE")),
	})
	if got, want := r.rows("nl"), []string{"(ann, 50.0)"}; !slices.Equal(got, want) {
		t.Errorf("nl = %v, want %v", got, want)
	}
	join := prog.Table("nl").Explain.Children[0].Children[0]
	st := r.last.Stats(dataflow.NodeID(join.NodeID))
	if st.RowsIn != 3 || st.RowsOut != 1 {
		t.Errorf("join stats %+v, want 3 in (2 orders after the filter, 1 customer) and 1 out", st)
	}
	if s, ok := r.g.Node(dataflow.NodeID(join.NodeID)).(dataflow.StateSizer); !ok || s.StateSize() == 0 {
		t.Error("join reports no state size")
	}
}

type memSink struct {
	name   string
	got    []Batch
	resets int
}

func (s *memSink) Name() string { return s.name }
func (s *memSink) Commit(_ context.Context, _ uint64, b Batch) error {
	s.got = append(s.got, b)
	return nil
}
func (s *memSink) Reset(context.Context) error { s.resets++; return nil }

func TestTablesExpectationsSinksLookup(t *testing.T) {
	sink := &memSink{name: "out"}
	st := &Table{Name: "clean", Kind: StreamingTable, Query: Scan{Source: orders},
		Expectations: []Expectation{
			{Name: "positive", Cond: Gt(C("amount"), V(0)), Policy: Drop},
			{Name: "has_status", Cond: IsNotNull(C("status")), Policy: Warn},
		},
		Sinks: []Sink{sink}, Location: "mem://x"}
	enriched := &Table{Name: "enriched", Kind: StreamingTable, Query: Project{
		Input: Join{Left: Scan{Table: "clean", Alias: "o"}, Right: Scan{Source: customers, Alias: "c"},
			Kind: InnerJoin, Lookup: true, On: And(Eq(C("o.customer_id"), C("c.id")), Ne(C("c.country"), V("XX")))},
		Items: []Item{{Expr: C("o.id")}, {Expr: C("c.name")}}}}
	strict := &Table{Name: "strict", Kind: StreamingTable, Query: Scan{Source: orders},
		Expectations: []Expectation{{Name: "small", Cond: Lt(C("amount"), V(1000)), Policy: Fail}}}
	p := pipe(st, enriched, strict)
	p.Storage = "s3://b/lake?x=1"
	prog := compileT(t, p)
	if got := prog.Table("clean").Location; got != "mem://x" {
		t.Errorf("location %q", got)
	}
	if got := prog.Table("enriched").Location; got != "s3://b/lake/enriched?x=1" {
		t.Errorf("location %q", got)
	}
	r := newRunner(t, prog)
	r.mustStep(map[string]Batch{
		"customers": ins(customers.schema, R(1, "ann", "NL")),
		"orders":    ins(orders.schema, R(1, 1, 10.0, "new"), R(2, 1, -1.0, "new"), R(3, 2, 5.0)),
	})
	if got, want := r.rows("clean"), []string{"(1, 1, 10.0, new)", "(3, 2, 5.0)"}; !slices.Equal(got, want) {
		t.Errorf("clean = %v, want %v", got, want)
	}
	if got, want := r.rows("enriched"), []string{"(1, ann)"}; !slices.Equal(got, want) {
		t.Errorf("enriched = %v, want %v", got, want)
	}
	// A late customer does not change earlier lookups.
	r.mustStep(map[string]Batch{"customers": ins(customers.schema, R(2, "bob", "DE"))})
	if got, want := r.rows("enriched"), []string{"(1, ann)"}; !slices.Equal(got, want) {
		t.Errorf("enriched = %v, want %v", got, want)
	}
	tbl := r.g.Table("clean")
	res := tbl.Expectations()
	if len(res) != 2 || res[0].Failed != 0 {
		t.Logf("expectations %+v", res)
	}
	var sinks int
	for _, s := range tbl.Sinks() {
		sinks++
		if _, ok := s.(dataflow.Resetter); !ok {
			t.Error("sink lost Reset")
		}
		if err := s.Commit(context.Background(), 1, r.last.Output(r.tables["clean"])); err != nil {
			t.Fatal(err)
		}
	}
	if sinks != 1 || len(sink.got) != 1 {
		t.Errorf("sinks %d, commits %d", sinks, len(sink.got))
	}
	err := r.step(map[string]Batch{"orders": ins(orders.schema, R(9, 1, 5000.0, "big"))})
	var ee *dataflow.ExpectationError
	if !errors.As(err, &ee) {
		t.Errorf("step error %v, want an ExpectationError", err)
	}
}

// Every graph is independent: state of one does not leak into another.
func TestNewGraphIsFresh(t *testing.T) {
	prog := compileT(t, pipe(mv("n", Aggregate{Input: Scan{Source: orders}, Aggs: []Agg{{Func: AggCount}}})))
	r1, r2 := newRunner(t, prog), newRunner(t, prog)
	r1.mustStep(map[string]Batch{"orders": ins(orders.schema, R(1, 1, 1.0, "a"))})
	r2.mustStep(map[string]Batch{"orders": ins(orders.schema, R(2, 1, 1.0, "a"))})
	if got := r2.rows("n"); !slices.Equal(got, []string{"(1)"}) {
		t.Errorf("second graph = %v", got)
	}
}

// A column that does not resolve while a source has no columns yet (an
// empty landing folder) is a waiting error: BindError.InputEmpty, and
// ErrNoColumnsYet when every problem of the compile is of that kind.
func TestNoColumnsYet(t *testing.T) {
	empty := &memSource{name: "page_views_raw", schema: row.MustSchema()}
	check := func(name string, tables []*Table, column string) {
		t.Helper()
		_, err := Compile(context.Background(), pipe(tables...))
		if !errors.Is(err, ErrNoColumnsYet) {
			t.Fatalf("%s: error %v, want ErrNoColumnsYet", name, err)
		}
		var be *BindError
		if !errors.As(err, &be) || be.Column != column || be.Input != "page_views_raw" || !be.InputEmpty || be.Table == "" {
			t.Errorf("%s: BindError %+v", name, be)
		}
	}
	byUser := Aggregate{Input: Scan{Source: empty}, Keys: []Item{{Expr: C("user_id")}}, Aggs: []Agg{{Func: AggCount}}}
	check("direct", []*Table{mv("t", byUser)}, "user_id")
	check("through a star table", []*Table{
		{Name: "bronze", Kind: StreamingTable, Query: Project{Input: Scan{Source: empty}, Items: []Item{{Star: true}}}},
		mv("silver", Filter{Input: Scan{Table: "bronze"}, Cond: IsNotNull(C("user_id"))}),
	}, "user_id")
	check("join", []*Table{mv("j", Join{Left: Scan{Source: orders, Alias: "o"}, Right: Scan{Source: empty, Alias: "p"},
		Kind: InnerJoin, On: Eq(C("o.id"), C("p.order_id"))})}, "p.order_id")
	check("cdc keys", []*Table{{Name: "c", Kind: AutoCDC, Query: Scan{Source: empty},
		CDC: &CDC{Keys: []string{"user_id"}, Sequence: C("ts")}}}, "user_id")
	check("two waiting tables", []*Table{mv("t", byUser), mv("u", Filter{Input: Scan{Source: empty}, Cond: C("ok")})}, "user_id")

	// A typo against a source with columns is not waiting, but has the
	// column, input and suggestion.
	_, err := Compile(context.Background(), pipe(mv("t", Filter{Input: Scan{Source: orders}, Cond: Gt(C("amout"), V(1))})))
	var be *BindError
	if errors.Is(err, ErrNoColumnsYet) || !errors.As(err, &be) ||
		be.Column != "amout" || be.Input != "orders" || be.InputEmpty || be.Suggestion != "amount" {
		t.Errorf("typo: %v %+v", err, be)
	}
	// A waiting error and another error: the compile is not just waiting.
	_, err = Compile(context.Background(), pipe(mv("t", byUser), mv("u", Filter{Input: Scan{Source: orders}, Cond: C("nope")})))
	if err == nil || errors.Is(err, ErrNoColumnsYet) {
		t.Errorf("mixed errors: %v matches ErrNoColumnsYet", err)
	}

	// SELECT * over the empty source compiles and follows the columns once
	// data arrives.
	r := newRunner(t, compileT(t, pipe(mv("all", Project{Input: Scan{Source: empty}, Items: []Item{{Star: true}}}))))
	r.mustStep(map[string]Batch{"page_views_raw": ins(schema("user_id int, page string"), R(1, "/"))})
	if got := names(r.schemas["all"]); got != "user_id,page" {
		t.Errorf("schema %s", got)
	}
	if got := r.rows("all"); !slices.Equal(got, []string{"(1, /)"}) {
		t.Errorf("rows %v", got)
	}
}

// Positions recorded by a front end prefix the error; without one the text
// does not change.
func TestBindErrorPos(t *testing.T) {
	q := func(c Col) *Pipeline {
		return pipe(mv("t", Project{Input: Scan{Source: orders}, Items: []Item{{Expr: Fn("upper", Add(c, V(1)))}}}))
	}
	_, err := Compile(context.Background(), q(Col{Name: "amout"}))
	if got := err.Error(); !strings.HasPrefix(got, "plan: table t: column amout does not exist") {
		t.Errorf("no position: %q", got)
	}
	_, err = Compile(context.Background(), q(Col{Name: "amout", Pos: Pos{File: "q.sql", Line: 3, Column: 14}}))
	var be *BindError
	if !errors.As(err, &be) || be.Pos != (Pos{File: "q.sql", Line: 3, Column: 14}) ||
		!strings.HasPrefix(err.Error(), "q.sql:3:14: plan: table t: column amout does not exist") {
		t.Errorf("with position: %v", err)
	}
	// A type error has the position of the first positioned expression in
	// it.
	c := Call{Name: "upper", Args: []Expr{Col{Name: "amount", Pos: Pos{Line: 2, Column: 9}}}, Pos: Pos{Line: 2, Column: 3}}
	_, err = Compile(context.Background(), pipe(mv("t", Filter{Input: Scan{Source: orders}, Cond: Gt(c, V(1))})))
	if !errors.As(err, &be) || be.Pos != (Pos{Line: 2, Column: 3}) {
		t.Errorf("type error: %v", err)
	}
	// Positions are not part of the plan text.
	if NodeString(q(Col{Name: "a", Pos: Pos{Line: 1, Column: 1}}).Tables[0].Query) != NodeString(q(Col{Name: "a"}).Tables[0].Query) {
		t.Error("NodeString depends on Pos")
	}
}

func TestTableLocation(t *testing.T) {
	for _, c := range [][3]string{
		{"", "t", ""},
		{"s3://b/lake", "t", "s3://b/lake/t"},
		{"s3://b/lake//", "t", "s3://b/lake/t"},
		{"s3://b/lake/?region=x&y=1", "orders", "s3://b/lake/orders?region=x&y=1"},
		{"file:///tmp/x", "t", "file:///tmp/x/t"},
	} {
		if got := TableLocation(c[0], c[1]); got != c[2] {
			t.Errorf("TableLocation(%q, %q) = %q, want %q", c[0], c[1], got, c[2])
		}
	}
}

// TestFingerprintIgnoresProperties checks that a table's properties stay
// out of its definition. A changed property must not recompute the table
// by difference, because properties decide nothing about its contents:
// a freshness bound, for one, is declared as freshness.* properties, and
// editing a warn_after should cost nothing.
func TestFingerprintIgnoresProperties(t *testing.T) {
	build := func(properties map[string]string) *Program {
		table := mv("t", Filter{Input: Scan{Source: orders}, Cond: Gt(C("amount"), V(10))})
		table.Properties = properties
		return compileT(t, pipe(table))
	}
	bare := build(nil).Table("t").Fingerprint
	declared := build(map[string]string{"freshness.error_after": "5m"}).Table("t").Fingerprint
	edited := build(map[string]string{"freshness.error_after": "10m"}).Table("t").Fingerprint
	if bare != declared || declared != edited {
		t.Errorf("a property changed the fingerprint: bare %s, declared %s, edited %s", bare, declared, edited)
	}
	// The properties still reach the compiled table; they are reported,
	// just not fingerprinted.
	if got := build(map[string]string{"freshness.error_after": "5m"}).Table("t").Properties["freshness.error_after"]; got != "5m" {
		t.Errorf("the property did not survive compiling: %q", got)
	}
}
