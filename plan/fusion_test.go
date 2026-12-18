package plan

import (
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"

	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/zset"
)

// The rewrites of chains of filters and projections (rowStage,
// filterOverProject) must not change a single output change: the same
// rows, with the same weights, in the same order, under the same schema,
// and the same failures. These tests run each query twice, as the
// compiler plans it and as it is written (mergeStages off), and compare
// what the nodes that feed the tables give, epoch by epoch.

// chainQueries are the shapes the editor's compact SQL and nested
// subqueries produce, over sources that retract and hold NULLs.
func chainQueries() map[string]Node {
	source := Scan{Source: testA}
	left := Scan{Source: testA, Alias: "x"}
	right := Scan{Source: testB, Alias: "y"}
	withD := Project{Input: source, Items: []Item{{Star: true}, {Expr: Mul(C("v"), V(2)), Name: "d"}}}
	return map[string]Node{
		// Filter steps one after another.
		"filter_filter": Filter{Input: Filter{Input: source, Cond: Gt(C("v"), V(0))}, Cond: Ne(C("s"), V("b"))},
		"filter_x3": Filter{Input: Filter{Input: Filter{Input: source, Cond: IsNotNull(C("f"))},
			Cond: Or(IsNull(C("v")), Lt(C("v"), V(4)))}, Cond: Ge(C("k"), V(1))},
		// New columns one after another, and SQL expressions over them.
		"project_project": Project{Input: withD, Items: []Item{{Star: true}, {Expr: Add(C("d"), V(1)), Name: "e"}}},
		"project_x3": Project{Input: Project{Input: withD, Items: []Item{{Expr: C("k")}, {Expr: Div(C("f"), C("d")), Name: "q"},
			{Expr: Fn("upper", C("s")), Name: "u"}}}, Items: []Item{{Expr: Fn("coalesce", C("u"), V("?")), Name: "u"},
			{Expr: Case{Whens: []When{{Cond: Gt(C("q"), V(0)), Then: V("pos")}}, Else: V("neg")}, Name: "sign"}, {Expr: C("k")}}},
		// A filter over a new column: pushed below it when it reads only
		// the columns it passes through, kept above when it reads the
		// new one, and split when it reads both.
		"where_passed":  Filter{Input: withD, Cond: And(Gt(C("k"), V(0)), IsNotNull(C("s")))},
		"where_derived": Filter{Input: withD, Cond: Gt(C("d"), V(2))},
		"where_split":   Filter{Input: withD, Cond: And(Gt(C("d"), V(2)), Ne(C("s"), V("a")), Gt(C("k"), V(0)))},
		// Pick columns, rename one, then filter on each.
		"where_picked": Filter{Input: Project{Input: source, Items: []Item{{Expr: C("k")}, {Expr: C("v")}}}, Cond: Gt(C("v"), V(1))},
		"where_renamed": Filter{Input: Project{Input: source, Items: []Item{{Expr: C("k"), Name: "v"}, {Expr: C("v"), Name: "k"}}},
			Cond: Gt(C("v"), V(1))},
		// A new value under an old name: the name finds the old column
		// below the projection, which is not the column filtered.
		"where_shadowed": Filter{Input: Project{Input: source, Items: []Item{{Expr: C("k")}, {Expr: Mul(C("v"), V(2)), Name: "v"}}},
			Cond: Gt(C("v"), V(1))},
		"where_replaced": Filter{Input: Project{Input: source, Items: []Item{{Star: true, Replace: []Item{{Expr: Fn("upper", C("s")), Name: "s"}}}}},
			Cond: And(Eq(C("s"), V("B")), Gt(C("k"), V(0)))},
		"where_aliased": Filter{Input: Project{Input: source, Items: []Item{{Expr: C("k")}, {Expr: C("v")}}, Alias: "sub"},
			Cond: Gt(C("sub.v"), V(1))},
		// filter, new column, filter, pick: the pushed filter merges
		// with the one below the projection.
		"editor_chain": Project{Input: Filter{Input: Project{Input: Filter{Input: source, Cond: Gt(C("v"), V(-1))},
			Items: []Item{{Star: true, Except: []string{"f"}}, {Expr: Fn("lower", C("s")), Name: "ls"}}},
			Cond: And(Ne(C("ls"), V("c")), Lt(C("k"), V(3)))}, Items: []Item{{Expr: C("k")}, {Expr: C("ls")}}},
		// A filter over a pick of join columns: the pick is folded into
		// the join, so the filter stays above.
		"where_join_pick": Filter{Input: Project{Input: Join{Left: left, Right: right, Kind: LeftJoin, On: Eq(C("x.k"), C("y.k"))},
			Items: []Item{{Expr: C("x.v")}, {Expr: C("y.w")}}}, Cond: IsNull(C("w"))},
		// A filter and a projection over a join's side, and a group over
		// chained filters: state downstream sees the same changes.
		"group_filters": Aggregate{Input: Filter{Input: Filter{Input: source, Cond: Gt(C("v"), V(0))}, Cond: Ne(C("s"), V("a"))},
			Keys: []Item{{Expr: C("k")}}, Aggs: []Agg{{Func: AggCount}, {Func: AggSum, Args: []Expr{C("f")}}}},
		"join_filtered_sides": Join{Left: Filter{Input: Filter{Input: left, Cond: Gt(C("x.v"), V(0))}, Cond: IsNotNull(C("x.s"))},
			Right: right, Kind: InnerJoin, On: And(Eq(C("x.k"), C("y.k")), Gt(C("x.f"), V(0)))},
		"distinct_projections": Distinct{Input: Project{Input: Project{Input: source, Items: []Item{{Expr: C("k")}, {Expr: C("s")}}},
			Items: []Item{{Expr: Fn("upper", C("s")), Name: "s"}}}},
	}
}

// withoutMerging runs f with the rewrites off.
func withoutMerging(compile func()) {
	mergeStages = false
	defer func() { mergeStages = true }()
	compile()
}

// chainTables returns a materialized view per query, sorted by name.
func chainTables(queries map[string]Node) ([]string, []*Table) {
	var names []string
	for name := range queries {
		names = append(names, name)
	}
	slices.Sort(names)
	var tables []*Table
	for _, name := range names {
		tables = append(tables, mv(name, queries[name]))
	}
	return names, tables
}

// changesText is a batch as text, in its order.
func changesText(out any) string {
	batch, ok := out.(Batch)
	if !ok || len(batch.Rows) == 0 {
		return ""
	}
	var text strings.Builder
	if batch.Schema != nil {
		fmt.Fprintf(&text, "[%s]", schemaText(batch.Schema))
	}
	for _, change := range batch.Rows {
		fmt.Fprintf(&text, " %s x%d;", change.Row, change.Weight)
	}
	return text.String()
}

// feeding returns the output of the node that feeds each table: the
// query's own output, before the table consolidates it.
func feeding(run *runner) map[string]string {
	out := map[string]string{}
	for name, tableID := range run.tables {
		input := run.g.Nodes()[tableID].Inputs()[0]
		out[name] = changesText(run.last.Output(input))
	}
	return out
}

func TestMergedStagesMatchPlainPlan(t *testing.T) {
	queries := chainQueries()
	names, tables := chainTables(queries)
	for seed := range uint64(20) {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			pipeline := &Pipeline{Name: "chains", Parallelism: 1 + int(seed%3), Tables: tables}
			merged := newRunner(t, compileT(t, pipeline))
			var plain *runner
			withoutMerging(func() { plain = newRunner(t, compileT(t, pipeline)) })
			if merged.g.Len() >= plain.g.Len() {
				t.Fatalf("merging left %d nodes of %d", merged.g.Len(), plain.g.Len())
			}
			rng := rand.New(rand.NewPCG(seed, 11))
			env := &refEnv{sources: map[string]*memSource{"a": testA, "b": testB}, data: map[string]bag{"a": {}, "b": {}}}
			for step := range 12 {
				inputs := map[string]Batch{"a": randBatch(rng, testA.schema, env.data["a"])}
				if rng.IntN(3) > 0 {
					inputs["b"] = randBatch(rng, testB.schema, env.data["b"])
				}
				merged.mustStep(inputs)
				plain.mustStep(inputs)
				got, want := feeding(merged), feeding(plain)
				for _, name := range names {
					if got[name] != want[name] {
						t.Fatalf("step %d: %s gives\n%s\nas written it gives\n%s", step, name, got[name], want[name])
					}
					reference := env.eval(queries[name])
					if rows, refRows := merged.rows(name), bagText(reference.rows); !slices.Equal(rows, refRows) {
						t.Fatalf("step %d: table %s:\n got %v\nwant %v", step, name, rows, refRows)
					}
				}
			}
		})
	}
}

// A batch large enough to be split into parts that run at the same time
// comes out of the merged nodes in the order it went in. Only the chains
// without state run here: a join over the small key domain of the random
// rows would be quadratic in the batch.
func TestMergedStagesKeepOrderOfLargeBatch(t *testing.T) {
	queries := map[string]Node{}
	for name, query := range chainQueries() {
		if strings.HasPrefix(name, "filter_") || strings.HasPrefix(name, "project_") ||
			(strings.HasPrefix(name, "where_") && name != "where_join_pick") || name == "editor_chain" {
			queries[name] = query
		}
	}
	names, tables := chainTables(queries)
	pipeline := &Pipeline{Name: "chains", Parallelism: 2, Tables: tables}
	merged := newRunner(t, compileT(t, pipeline))
	var plain *runner
	withoutMerging(func() { plain = newRunner(t, compileT(t, pipeline)) })
	rng := rand.New(rand.NewPCG(3, 5))
	for step := range 2 {
		batch := Batch{Schema: testA.schema}
		for i := range 3 * dataflowChunk {
			weight := int64(1)
			if step == 1 && i%3 == 0 {
				weight = -1
			}
			batch.Rows = append(batch.Rows, zset.Change[row.Row]{Row: randRow(rng, testA.schema), Weight: weight})
		}
		inputs := map[string]Batch{"a": batch}
		merged.mustStep(inputs)
		plain.mustStep(inputs)
		got, want := feeding(merged), feeding(plain)
		for _, name := range names {
			if got[name] == "" {
				t.Fatalf("step %d: %s gave nothing; the comparison checks nothing", step, name)
			}
			if got[name] != want[name] {
				t.Fatalf("step %d: %s differs from the plan as written (%d and %d bytes)", step, name, len(got[name]), len(want[name]))
			}
		}
	}
}

// dataflowChunk is the batch size from which a stateless node splits its
// work (dataflow's minChunk).
const dataflowChunk = 8 << 10

// boom is a user function that fails on zero, as a user's function may.
var boom = &Func{Name: "boom", Args: []row.Kind{row.KindInt}, Result: row.KindInt,
	Call: func(args []row.Value) row.Value {
		if args[0].Int() == 0 {
			panic("boom: zero")
		}
		return row.Int(10 / args[0].Int())
	}}

// The rewrites change which rows an expression is computed for only where
// nothing can fail, so a user function fails on the same epochs.
func TestMergedStagesKeepFailures(t *testing.T) {
	source := Scan{Source: testA}
	call := UDF{Fn: boom, Args: []Expr{C("v")}}
	cases := map[string]struct {
		query Node
		fails bool // whether the batches below make it fail
	}{
		// The lower filter keeps every zero away from the upper one; it
		// must still do so when both run in one node.
		"guarded_filter": {Filter{Input: Filter{Input: source, Cond: Ne(C("v"), V(0))}, Cond: Gt(call, V(0))}, false},
		// A user function in the projection: a filter on k must not stop
		// it from seeing the zero of a row the filter throws away.
		"udf_column": {Filter{Input: Project{Input: source, Items: []Item{{Expr: C("k")}, {Expr: call, Name: "b"}}}, Cond: Gt(C("k"), V(5))}, true},
		"udf_replace": {Filter{Input: Project{Input: source, Items: []Item{{Star: true, Replace: []Item{{Expr: call, Name: "v"}}}}},
			Cond: Gt(C("k"), V(5))}, true},
		// A user function in the condition: no part of it is moved. The
		// function comes first, so it meets every row; with k > 5 moved
		// below the projection it would meet only those.
		"udf_condition": {Filter{Input: Project{Input: source, Items: []Item{{Star: true}, {Expr: Mul(C("v"), V(2)), Name: "d"}}},
			Cond: And(Gt(call, V(0)), Gt(C("k"), V(5)))}, true},
		"udf_chained_projection": {Project{Input: Project{Input: source, Items: []Item{{Expr: C("k")}, {Expr: call, Name: "b"}}},
			Items: []Item{{Expr: Add(C("b"), C("k")), Name: "c"}}}, true},
	}
	batches := []Batch{
		ins(testA.schema, R(1, 2, 1.5, "a"), R(2, nil, 0.5, nil)),
		ins(testA.schema, R(1, 0, 1.0, "z"), R(7, 3, 2.0, "y")), // a zero, in a row k > 5 throws away
		del(testA.schema, R(1, 2, 1.5, "a")),
	}
	for name, test := range cases {
		t.Run(name, func(t *testing.T) {
			pipeline := pipe(mv("out", test.query))
			merged := newRunner(t, compileT(t, pipeline))
			var plain *runner
			withoutMerging(func() { plain = newRunner(t, compileT(t, pipeline)) })
			failed := false
			for step, batch := range batches {
				inputs := map[string]Batch{"a": batch}
				mergedErr, plainErr := merged.step(inputs), plain.step(inputs)
				if (mergedErr != nil) != (plainErr != nil) {
					t.Fatalf("step %d: merged plan error %v, plan as written error %v", step, mergedErr, plainErr)
				}
				if mergedErr != nil {
					failed = true
					break
				}
				if got, want := feeding(merged), feeding(plain); got["out"] != want["out"] {
					t.Fatalf("step %d: gives\n%s\nas written\n%s", step, got["out"], want["out"])
				}
			}
			if failed != test.fails {
				t.Fatalf("failed: %v, want %v", failed, test.fails)
			}
		})
	}
}

// The plan of each shape: which operators share a node, what that node is,
// and where a filter runs.
func TestMergedStagesPlans(t *testing.T) {
	queries := chainQueries()
	cases := []struct{ query, want string }{
		{"filter_filter", "table@2(filter@1(filter@1(scan@0)))"},
		{"filter_x3", "table@2(filter@1(filter@1(filter@1(scan@0))))"},
		{"project_project", "table@2(project@1(project@1(scan@0)))"},
		{"project_x3", "table@2(project@1(project@1(project@1(scan@0))))"},
		{"where_passed", "table@3(project@2(filter@1(scan@0)))"},
		{"where_derived", "table@3(filter@2(project@1(scan@0)))"},
		{"where_split", "table@4(filter@3(project@2(filter@1(scan@0))))"},
		{"where_picked", "table@3(project@2(filter@1(scan@0)))"},
		{"where_renamed", "table@3(filter@2(project@1(scan@0)))"},
		{"where_aliased", "table@3(filter@2(project@1(scan@0)))"},
		{"where_shadowed", "table@3(filter@2(project@1(scan@0)))"},
		{"where_replaced", "table@4(filter@3(project@2(filter@1(scan@0))))"},
		{"where_volatile", "table@4(filter@3(project@2(filter@1(scan@0))))"},
		{"editor_chain", "table@5(project@4(filter@3(project@2(filter@1(filter@1(scan@0))))))"},
		{"where_join_pick", "table@6(filter@5(project@4(join@4(narrow@1(scan@0),narrow@3(scan@2)))))"},
		{"group_filters", "table@3(aggregate@2(filter@1(filter@1(scan@0))))"},
	}
	// A part that gives no repeatable result stays where it was written.
	queries["where_volatile"] = Filter{Input: queries["project_project"].(Project).Input,
		Cond: And(Gt(C("k"), V(0)), Or(IsNotNull(Fn("current_timestamp")), IsNull(C("v"))))}
	for _, test := range cases {
		t.Run(test.query, func(t *testing.T) {
			program := compileT(t, pipe(mv("out", queries[test.query])))
			if got := explainShape(program.Table("out").Explain); got != test.want {
				t.Errorf("plan %s, want %s", got, test.want)
			}
		})
	}
	// editor_chain: the pushed half of the condition merged with the
	// filter below the projection, and the half on the new column stayed
	// above it.
	program := compileT(t, pipe(mv("out", queries["editor_chain"])))
	var filters []string
	walkExplain(program.Table("out").Explain, func(node *Explain) {
		if node.Op == "filter" {
			filters = append(filters, node.Detail)
		}
	})
	if want := []string{"(ls <> 'c')", "(k < 3)", "(v > -1)"}; !slices.Equal(filters, want) {
		t.Errorf("filters %q, want %q", filters, want)
	}
}

func explainShape(node *Explain) string {
	var children []string
	for _, child := range node.Children {
		children = append(children, explainShape(child))
	}
	text := fmt.Sprintf("%s@%d", node.Op, node.NodeID)
	if len(children) > 0 {
		text += "(" + strings.Join(children, ",") + ")"
	}
	return text
}

// The operator that runs a merged node answers for every condition in it,
// lowest first, because a preview asks the first operator it finds for a
// node which condition kept a row out.
func TestMergedFilterChecks(t *testing.T) {
	queries := chainQueries()
	program := compileT(t, pipe(mv("out", queries["filter_x3"])))
	top := program.Table("out").Explain.Children[0]
	var texts []string
	for _, check := range top.Checks() {
		texts = append(texts, check.Text)
	}
	if want := []string{"(f IS NOT NULL)", "((v IS NULL) OR (v < 4))", "(k >= 1)"}; !slices.Equal(texts, want) {
		t.Errorf("checks %q, want %q", texts, want)
	}
	// Each check still judges the rows that reach the node.
	failing := R(1, 9, nil, "a")
	var failed []string
	for _, check := range top.Checks() {
		if !check.Holds(failing) {
			failed = append(failed, check.Text)
		}
	}
	if want := []string{"(f IS NOT NULL)", "((v IS NULL) OR (v < 4))"}; !slices.Equal(failed, want) {
		t.Errorf("a row with f NULL and v 9 fails %q, want %q", failed, want)
	}
}

// Lineage comes from the plan tree, which merging leaves as it is, so it
// is the same with and without; a condition moved below a projection whole
// names the same columns with the same text.
func TestMergedStagesKeepLineage(t *testing.T) {
	queries := chainQueries()
	_, tables := chainTables(queries)
	pipeline := &Pipeline{Name: "chains", Tables: tables}
	merged := compileT(t, pipeline)
	var plain *Program
	withoutMerging(func() { plain = compileT(t, pipeline) })
	for _, info := range merged.Tables() {
		got, err := json.Marshal(info.Lineage.Columns)
		if err != nil {
			t.Fatal(err)
		}
		want, err := json.Marshal(plain.Table(info.Name).Lineage.Columns)
		if err != nil {
			t.Fatal(err)
		}
		if string(got) != string(want) {
			t.Errorf("table %s: lineage\n%s\nas written\n%s", info.Name, got, want)
		}
	}
}

// A star follows the columns its source gains at run time. Merged, the
// projections still pass them on, and the schema of the one node is the
// upper projection's schema of the lower one's.
func TestMergedStagesFollowLiveColumns(t *testing.T) {
	narrow := schema("k int, v int")
	wide := schema("k int, v int, z string")
	growing := &memSource{name: "growing", schema: narrow, retracting: true}
	source := Scan{Source: growing}
	withD := Project{Input: source, Items: []Item{{Star: true}, {Expr: Mul(C("v"), V(2)), Name: "d"}}}
	queries := map[string]Node{
		"project_project": Project{Input: withD, Items: []Item{{Star: true}, {Expr: Add(C("d"), V(1)), Name: "e"}}},
		"where_passed":    Filter{Input: withD, Cond: Gt(C("k"), V(0))},
		"filter_filter":   Filter{Input: Filter{Input: source, Cond: Gt(C("v"), V(0))}, Cond: IsNotNull(C("k"))},
	}
	names, tables := chainTables(queries)
	pipeline := &Pipeline{Name: "live", Parallelism: 1, Tables: tables}
	merged := newRunner(t, compileT(t, pipeline))
	var plain *runner
	withoutMerging(func() { plain = newRunner(t, compileT(t, pipeline)) })
	batches := []Batch{
		ins(narrow, R(1, 2), R(0, 3), R(2, nil)),
		ins(wide, R(1, 4, "new"), R(3, 1, nil)),
		del(wide, R(1, 4, "new")),
	}
	for step, batch := range batches {
		inputs := map[string]Batch{"growing": batch}
		merged.mustStep(inputs)
		plain.mustStep(inputs)
		got, want := feeding(merged), feeding(plain)
		for _, name := range names {
			if got[name] != want[name] {
				t.Fatalf("step %d: %s gives\n%s\nas written\n%s", step, name, got[name], want[name])
			}
		}
		if step == 1 && !strings.Contains(got["project_project"], "z STRING") {
			t.Fatalf("step 1: the new column is not passed on: %s", got["project_project"])
		}
	}
}
