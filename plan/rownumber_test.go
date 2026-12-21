package plan

import (
	"errors"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"

	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/zset"
)

// latest is the first row of each id, by the largest seq: deduplication.
func latest(input Node) RowNumber {
	return RowNumber{Input: input, Partition: []Expr{C("id")}, Order: []SortKey{{Expr: C("seq"), Desc: true, NullsLast: true}},
		Name: "rn", Limit: 1}
}

// TestRowNumberOverInsertsKeepsOneRowPerKey checks the first row of each
// key over an input that only inserts against the reference, and that the
// node keeps one row per key, not every row it has seen.
func TestRowNumberOverInsertsKeepsOneRowPerKey(t *testing.T) {
	events := &memSource{name: "ev", schema: schema("id int, seq int, v string")}
	query := latest(Scan{Source: events})
	program := compileT(t, pipe(mv("dedup", query)))
	run := newRunner(t, program)
	env := &refEnv{sources: map[string]*memSource{"ev": events}, data: map[string]bag{"ev": {}}}
	rng := rand.New(rand.NewPCG(4, 5))
	for step := range 40 {
		batch := Batch{Schema: events.schema}
		for range rng.IntN(20) {
			event := R(rng.IntN(5), rng.IntN(30), pick(rng, "x", "y"))
			batch.Rows = append(batch.Rows, zset.Change[row.Row]{Row: event, Weight: 1})
			env.data["ev"][event]++
		}
		run.mustStep(map[string]Batch{"ev": batch})
		if got, want := run.rows("dedup"), bagText(env.eval(query).rows); !slices.Equal(got, want) {
			t.Fatalf("step %d:\n got %v\nwant %v", step, got, want)
		}
	}
	for _, node := range run.g.Nodes() {
		if node.Label() != "top one" {
			continue
		}
		sizer, ok := node.(interface{ StateSize() int })
		if !ok {
			t.Fatalf("node %T has no state size", node)
		}
		if size := sizer.StateSize(); size > 5 {
			t.Errorf("the node keeps %d keys, want at most 5", size)
		}
	}
	states := program.Table("dedup").State
	if len(states) != 1 || states[0].Operator != "row number" {
		t.Fatalf("state: %+v", states)
	}
}

// TestRowNumberRefusals checks the forms that do not compile, and that a
// streaming table cannot read the first rows, which change.
func TestRowNumberRefusals(t *testing.T) {
	events := &memSource{name: "ev", schema: schema("id int, seq int, v string")}
	scan := Scan{Source: events}
	all := latest(scan)
	all.Limit = 0
	negative := latest(scan)
	negative.Limit = -1
	unordered := latest(scan)
	unordered.Order = nil
	missing := latest(scan)
	missing.Partition = []Expr{C("nope")}
	tests := []struct {
		table *Table
		want  string
	}{
		{mv("t", all), "needs a positive limit"},
		{mv("t", negative), "needs a positive limit"},
		{mv("t", unordered), "needs ORDER BY"},
		{mv("t", missing), "nope"},
		{&Table{Name: "t", Kind: StreamingTable, Query: latest(scan)}, "a streaming table needs an append-only input, but row_number() = 1 replaces"},
	}
	for _, test := range tests {
		_, err := Compile(t.Context(), pipe(test.table))
		if err == nil || !strings.Contains(err.Error(), test.want) {
			t.Errorf("%s: got %v, want %q", nodeString(test.table.Query), err, test.want)
		}
	}
}

// TestRowNumberText checks the canonical text, which is part of a table's
// fingerprint, and the explain line.
func TestRowNumberText(t *testing.T) {
	events := &memSource{name: "ev", schema: schema("id int, seq int, v string")}
	query := latest(Scan{Source: events})
	query.Order = append(query.Order, SortKey{Expr: C("v")}, SortKey{Expr: C("id"), NullsLast: true}, SortKey{Expr: C("seq"), Desc: true})
	want := "(SELECT *, row_number() OVER (PARTITION BY id ORDER BY seq DESC, v, id NULLS LAST, seq DESC NULLS FIRST) AS rn FROM STREAM(ev) QUALIFY rn <= 1)"
	if got := nodeString(query); got != want {
		t.Errorf("text:\n got %s\nwant %s", got, want)
	}
	program := compileT(t, pipe(mv("t", query)))
	explain := program.Table("t").Explain.Children[0]
	if explain.Op != "row number" || !strings.HasSuffix(explain.Detail, ") = 1") {
		t.Errorf("explain: %s %s", explain.Op, explain.Detail)
	}
	if !strings.HasSuffix(explain.Schema, "rn BIGINT") {
		t.Errorf("schema: %s", explain.Schema)
	}
	var bindError *BindError
	all := latest(Scan{Source: events})
	all.Limit, all.Pos = 0, Pos{File: "q.sql", Line: 3, Column: 9}
	_, err := Compile(t.Context(), pipe(mv("t", all)))
	if !errors.As(err, &bindError) || bindError.Pos != all.Pos {
		t.Errorf("error %v has no position %v", err, all.Pos)
	}
}

func TestRowNumberTopTwoTies(t *testing.T) {
	events := &memSource{name: "ev", schema: schema("id int, seq int, v string"), retracting: true}
	query := latest(Scan{Source: events})
	query.Limit = 2
	for _, parallelism := range []int{1, 4} {
		pipeline := pipe(mv("best", query))
		pipeline.Parallelism = parallelism
		run := newRunner(t, compileT(t, pipeline))
		records := []row.Row{R(1, 2, "z"), R(1, 2, "a"), R(1, 2, "a"), R(1, 2, "b")}
		if parallelism > 1 {
			slices.Reverse(records)
		}
		run.mustStep(map[string]Batch{"ev": ins(events.schema, records...)})
		check := func(second string) {
			t.Helper()
			want := bagText(bag{R(1, 2, "a", 1): 1, R(1, 2, second, 2): 1})
			if got := run.rows("best"); !slices.Equal(got, want) {
				t.Fatalf("parallelism %d: got %v, want %v", parallelism, got, want)
			}
		}
		check("a")
		run.mustStep(map[string]Batch{"ev": del(events.schema, R(1, 2, "a"))})
		check("b")
	}
}

func TestRankTies(t *testing.T) {
	events := &memSource{name: "ev", schema: schema("id int, seq int, v string"), retracting: true}
	for _, ranking := range []Ranking{Rank, DenseRank} {
		query := latest(Scan{Source: events})
		query.Limit, query.Ranking = 2, ranking
		for _, parallelism := range []int{1, 4} {
			pipeline := pipe(mv("best", query))
			pipeline.Parallelism = parallelism
			program := compileT(t, pipeline)
			run := newRunner(t, program)
			records := []row.Row{R(1, 2, "z"), R(1, 2, "a"), R(1, 2, "a"), R(1, 1, "b"), R(1, 1, "c")}
			if parallelism > 1 {
				slices.Reverse(records)
			}
			run.mustStep(map[string]Batch{"ev": ins(events.schema, records...)})
			want := bag{R(1, 2, "a", 1): 2, R(1, 2, "z", 1): 1}
			if ranking == DenseRank {
				want[R(1, 1, "b", 2)], want[R(1, 1, "c", 2)] = 1, 1
			}
			check := func() {
				t.Helper()
				if got := run.rows("best"); !slices.Equal(got, bagText(want)) {
					t.Fatalf("%s parallelism %d got %v want %v", ranking, parallelism, got, bagText(want))
				}
			}
			check()
			var saver snapshotter
			saver.save(t, run.g)
			run.g = program.NewGraph()
			saver.restore(t, run.g)
			run.mustStep(map[string]Batch{"ev": del(events.schema, R(1, 2, "a"), R(1, 2, "z"))})
			want = bag{R(1, 2, "a", 1): 1, R(1, 1, "b", 2): 1, R(1, 1, "c", 2): 1}
			check()
		}
	}
}
