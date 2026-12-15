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

func names(s *row.Schema) string { return strings.Join(s.Names(), ",") }

func TestLiveStar(t *testing.T) {
	src := &memSource{name: "users", schema: schema("id int, name string")}
	scan := Scan{Source: src}
	p := pipe(
		mv("star", Project{Input: scan, Items: []Item{{Star: true}}}),
		mv("except", Project{Input: scan, Items: []Item{{Star: true, Except: []string{"name"}}, {Expr: Fn("upper", C("name")), Name: "up"}}}),
		mv("explicit", Project{Input: scan, Items: []Item{{Expr: C("id")}, {Expr: C("name")}}}),
		mv("filtered", Filter{Input: scan, Cond: Gt(C("id"), V(0))}),
		mv("of_star", Project{Input: Scan{Table: "star"}, Items: []Item{{Star: true}, {Expr: Mul(C("id"), V(10)), Name: "id10"}}}),
		mv("counts", Aggregate{Input: scan, Keys: []Item{{Expr: C("name")}}, Aggs: []Agg{{Func: AggCount, Name: "n"}}}),
		mv("self_join", Join{Left: Scan{Source: src, Alias: "l"}, Right: Scan{Table: "star", Alias: "r"}, Kind: InnerJoin, On: Eq(C("l.id"), C("r.id"))}),
		mv("distinct", Distinct{Input: scan}),
	)
	prog := compileT(t, p)
	r := newRunner(t, prog)
	s1 := src.schema
	r.mustStep(map[string]Batch{"users": ins(s1, R(1, "ann"), R(2, "bob"))})

	// The source gains a column.
	s2 := schema("id int, name string, email string")
	r.mustStep(map[string]Batch{"users": ins(s2, R(3, "cy", "cy@x"))})

	wantSchema := map[string]string{
		"star":      "id,name,email",
		"except":    "id,up,email",
		"explicit":  "id,name",
		"filtered":  "id,name,email",
		"of_star":   "id,name,id10,email",
		"counts":    "name,n",
		"self_join": "id,name,id_2,name_2",
		"distinct":  "id,name,email",
	}
	for table, want := range wantSchema {
		if got := names(r.schemas[table]); got != want {
			t.Errorf("%s: schema %s, want %s", table, got, want)
		}
		if got := names(prog.Table(table).Schema); strings.Contains(got, "email") {
			t.Errorf("%s: compile-time schema %s has the new column", table, got)
		}
	}
	wantRows := map[string][]string{
		"star":      {"(1, ann)", "(2, bob)", "(3, cy, cy@x)"},
		"except":    {"(1, ANN)", "(2, BOB)", "(3, CY, cy@x)"},
		"explicit":  {"(1, ann)", "(2, bob)", "(3, cy)"},
		"of_star":   {"(1, ann, 10)", "(2, bob, 20)", "(3, cy, 30, cy@x)"},
		"self_join": {"(1, ann, 1, ann)", "(2, bob, 2, bob)", "(3, cy, 3, cy)"},
	}
	for table, want := range wantRows {
		if got := r.rows(table); !slices.Equal(got, want) {
			t.Errorf("%s = %v, want %v", table, got, want)
		}
	}

	// Rows read before the change keep their identity: retracting one with
	// the new schema removes it.
	r.mustStep(map[string]Batch{"users": del(s2, R(1, "ann"))})
	if got, want := r.rows("star"), []string{"(2, bob)", "(3, cy, cy@x)"}; !slices.Equal(got, want) {
		t.Errorf("after retraction: star = %v, want %v", got, want)
	}
	if got, want := r.rows("except"), []string{"(2, BOB)", "(3, CY, cy@x)"}; !slices.Equal(got, want) {
		t.Errorf("after retraction: except = %v, want %v", got, want)
	}

}

// A column that the input gains and whose name is already an output name
// gets a suffix.
func TestLiveStarNameClash(t *testing.T) {
	src := &memSource{name: "s", schema: schema("a int")}
	p := pipe(mv("t", Project{Input: Scan{Source: src}, Items: []Item{{Star: true}, {Expr: Add(C("a"), V(1)), Name: "b"}}}))
	r := newRunner(t, compileT(t, p))
	r.mustStep(map[string]Batch{"s": ins(schema("a int, b string"), R(1, "x"))})
	if got, want := names(r.schemas["t"]), "a,b,b_2"; got != want {
		t.Errorf("schema %s, want %s", got, want)
	}
	if got, want := r.rows("t"), []string{"(1, 2, x)"}; !slices.Equal(got, want) {
		t.Errorf("rows %v, want %v", got, want)
	}
}

func TestLiveCDC(t *testing.T) {
	src := &memSource{name: "events", schema: schema("id int, seq int, v string")}
	scan := Scan{Source: src}
	cdc := func(name string, kind TableKind, d CDC) *Table {
		d.Keys, d.Sequence = []string{"id"}, C("seq")
		return &Table{Name: name, Kind: kind, Query: scan, CDC: &d}
	}
	p := pipe(
		cdc("all", AutoCDC, CDC{}),
		cdc("except", AutoCDC, CDC{Except: []string{"seq"}}),
		cdc("cols", AutoCDC, CDC{Columns: []string{"v", "id"}}),
		cdc("hist", AutoCDCHistory, CDC{Except: []string{"seq"}}),
	)
	r := newRunner(t, compileT(t, p))
	r.mustStep(map[string]Batch{"events": ins(src.schema, R(1, 1, "a"), R(2, 1, "b"))})
	s2 := schema("id int, seq int, v string, note string")
	r.mustStep(map[string]Batch{"events": ins(s2, R(1, 2, "a2", "late"))})
	want := map[string][]string{
		"all":    {"(1, 2, a2, late)", "(2, 1, b)"},
		"except": {"(1, a2, late)", "(2, b)"},
		"cols":   {"(a2, 1)", "(b, 2)"},
		"hist":   {"(1, a, 1, 2)", "(1, a2, 2)", "(2, b, 1)"},
	}
	wantSchema := map[string]string{
		"all":    "id,seq,v,note",
		"except": "id,v,note",
		"cols":   "v,id",
		"hist":   "id,v,__START_AT,__END_AT",
	}
	for table, w := range want {
		if got := r.rows(table); !slices.Equal(got, w) {
			t.Errorf("%s = %v, want %v", table, got, w)
		}
		if got := names(r.schemas[table]); got != wantSchema[table] {
			t.Errorf("%s: schema %s, want %s", table, got, wantSchema[table])
		}
	}
}

// A source that changes a compiled column (here: widens id to double)
// fails the epoch with ErrSchemaChanged: the pipeline must be compiled
// again. Appending columns is not a change.
func TestSchemaChangeOfBoundColumn(t *testing.T) {
	src := &memSource{name: "s", schema: schema("id int, v string")}
	r := newRunner(t, compileT(t, pipe(mv("t", Scan{Source: src}))))
	r.mustStep(map[string]Batch{"s": ins(schema("id int, v string, w int"), R(1, "a", 2))})
	err := r.step(map[string]Batch{"s": ins(schema("id double, v string"), R(1.5, "a"))})
	if !errors.Is(err, dataflow.ErrSchemaChanged) {
		t.Fatalf("step error %v, want ErrSchemaChanged", err)
	}
}

// * REPLACE replaces in place or appends (WithColumn); * RENAME renames in
// place; both stay live.
func TestStarReplaceRename(t *testing.T) {
	src := &memSource{name: "s", schema: schema("id int, page string")}
	q := Project{Input: Scan{Source: src}, Items: []Item{{Star: true,
		Replace: []Item{{Expr: Fn("lower", C("page")), Name: "page"}, {Expr: Add(C("id"), V(1)), Name: "next"}},
		Rename:  []Rename{{From: "id", To: "user_id"}}}}}
	if got, want := (Item{Star: true, Replace: q.Items[0].Replace, Rename: q.Items[0].Rename}).String(),
		"* REPLACE (lower(page) AS page, (id + 1) AS next) RENAME (id AS user_id)"; got != want {
		t.Errorf("String() = %s, want %s", got, want)
	}
	r := newRunner(t, compileT(t, pipe(mv("t", q))))
	r.mustStep(map[string]Batch{"s": ins(src.schema, R(1, "HOME"))})
	r.mustStep(map[string]Batch{"s": ins(schema("id int, page string, ref string"), R(2, "About", "x"))})
	if got, want := names(r.schemas["t"]), "user_id,page,next,ref"; got != want {
		t.Errorf("schema %s, want %s", got, want)
	}
	if got, want := r.rows("t"), []string{"(1, home, 2)", "(2, about, 3, x)"}; !slices.Equal(got, want) {
		t.Errorf("rows %v, want %v", got, want)
	}
	_, err := Compile(context.Background(), pipe(mv("t", Project{Input: Scan{Source: src},
		Items: []Item{{Star: true, Rename: []Rename{{From: "pag", To: "p"}}}}})))
	if err == nil || !strings.Contains(err.Error(), "did you mean page?") {
		t.Errorf("rename of a missing column: %v", err)
	}
}

// UNION ALL BY NAME matches columns by name; without a column list it
// follows columns that its inputs gain at run time.
func TestUnionByNameLive(t *testing.T) {
	s1 := &memSource{name: "s1", schema: schema("id int, a string")}
	s2 := &memSource{name: "s2", schema: schema("b string, id int")}
	p := pipe(
		mv("u", Union{ByName: true, Inputs: []Node{Scan{Source: s1}, Scan{Source: s2}}}),
		mv("fixed", Union{ByName: true, Columns: []string{"id", "a", "c"}, Inputs: []Node{Scan{Source: s1}, Project{Input: Scan{Source: s2}, Items: []Item{{Expr: C("id")}}}}}),
	)
	prog := compileT(t, p)
	if got := nodeString(p.Tables[1].Query); got != "(STREAM(s1) UNION ALL BY NAME (SELECT id FROM STREAM(s2)) COLUMNS (id, a, c))" {
		t.Errorf("nodeString = %s", got)
	}
	r := newRunner(t, prog)
	r.mustStep(map[string]Batch{"s1": ins(s1.schema, R(1, "x")), "s2": ins(s2.schema, R("y", 2))})
	// s2 gains c, then s1 gains c too: one column.
	r.mustStep(map[string]Batch{"s2": ins(schema("b string, id int, c int"), R("z", 3, 30))})
	r.mustStep(map[string]Batch{"s1": ins(schema("id int, a string, c int"), R(4, "w", 40))})
	if got, want := names(r.schemas["u"]), "id,a,b,c"; got != want {
		t.Errorf("u schema %s, want %s", got, want)
	}
	if got, want := r.rows("u"), []string{"(1, x)", "(2, NULL, y)", "(3, NULL, z, 30)", "(4, w, NULL, 40)"}; !slices.Equal(got, want) {
		t.Errorf("u = %v, want %v", got, want)
	}
	if got, want := names(r.schemas["fixed"]), "id,a,c"; got != want {
		t.Errorf("fixed schema %s, want %s", got, want)
	}
	if got, want := r.rows("fixed"), []string{"(1, x)", "(2)", "(3)", "(4, w, 40)"}; !slices.Equal(got, want) {
		t.Errorf("fixed = %v, want %v", got, want)
	}
	_, err := Compile(context.Background(), pipe(mv("t", Union{ByName: true, Columns: []string{"id", "b2"}, Inputs: []Node{Scan{Source: s2}}})))
	if err == nil || !strings.Contains(err.Error(), "input 1 has column b, which is not in the column list (id, b2); did you mean b2?") {
		t.Errorf("error %v", err)
	}
}

// The order of columns a BY NAME union gains at run time is the order of
// arrival. A recompile with the stored schema (TableSchema) keeps those
// positions, whatever order the source schemas list them in, so rows keep
// their identity.
func TestUnionByNameStableAcrossRecompile(t *testing.T) {
	base1, base2 := schema("id int, a string"), schema("id int")
	for _, cFirst := range []bool{true, false} {
		s1 := &memSource{name: "s1", schema: base1}
		s2 := &memSource{name: "s2", schema: base2}
		p := pipe(mv("u", Union{ByName: true, Inputs: []Node{Scan{Source: s1}, Scan{Source: s2}}}))
		r := newRunner(t, compileT(t, p))
		s1b, s2c := schema("id int, a string, b string"), schema("id int, c int")
		first := map[string]Batch{"s2": ins(s2c, R(2, 20))}
		second := map[string]Batch{"s1": ins(s1b, R(1, "x", "y"))}
		if !cFirst {
			first, second = second, first
		}
		r.mustStep(first)
		r.mustStep(second)
		stored := r.schemas["u"]
		want := "id,a,c,b"
		if !cFirst {
			want = "id,a,b,c"
		}
		if got := names(stored); got != want {
			t.Fatalf("c first %v: running schema %s, want %s", cFirst, got, want)
		}

		// Recompile against the evolved sources, with and without the
		// stored schema.
		evolved := SourceSchema(func(_ context.Context, s Source) (*row.Schema, error) {
			if s.Name() == "s1" {
				return s1b, nil
			}
			return s2c, nil
		})
		hinted, err := Compile(context.Background(), p, evolved, TableSchema(func(string) *row.Schema { return stored }))
		if err != nil {
			t.Fatal(err)
		}
		if got := names(hinted.Table("u").Schema); got != want {
			t.Errorf("c first %v: recompiled schema %s, want the stored %s", cFirst, got, want)
		}
		// The same input rows give the same output rows as before.
		r2 := newRunner(t, hinted)
		r2.mustStep(map[string]Batch{"s1": ins(s1b, R(1, "x", "y")), "s2": ins(s2c, R(2, 20))})
		if got, want := r2.rows("u"), r.rows("u"); !slices.Equal(got, want) {
			t.Errorf("c first %v: recompiled rows %v, want %v", cFirst, got, want)
		}
		// Without the stored schema the order is the fixed rule.
		plain, err := Compile(context.Background(), p, evolved)
		if err != nil {
			t.Fatal(err)
		}
		if got := names(plain.Table("u").Schema); got != "id,a,b,c" {
			t.Errorf("unhinted schema %s", got)
		}
	}
}
