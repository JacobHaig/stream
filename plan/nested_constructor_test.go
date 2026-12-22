package plan

import (
	"maps"
	"testing"

	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/zset"
)

func TestDirectArrayAccess(t *testing.T) {
	list := Fn("array", C("i"), C("f"), null())
	checkNestedValue(t, Fn("element_at", list, C("j")), row.Float(2.5))
	checkNestedValue(t, Fn("element_at", list, V(-3)), row.Float(7))
	checkNestedValue(t, Fn("element_at", list, C("n")), row.Null())
	checkNestedValue(t, Fn("element_at", list, C("i")), row.Null())
	checkNestedValue(t, Fn("element_at", list, V(-1)), row.Null())
	checkNestedError(t, Fn("element_at", list, C("z")))

	// A discarded element still has to run, even with a NULL index.
	bad := Fn("element_at", list, C("z"))
	for _, index := range []Expr{V(1), V(3), null()} {
		checkNestedError(t, Fn("element_at", Fn("array", C("i"), bad), index))
	}
}

func TestDirectArrayExplode(t *testing.T) {
	source := &memSource{name: "docs", schema: schema("num int"), retracting: true}
	list := Fn("array", C("num"), null(), V(2.5))
	query := Project{Input: Scan{Source: source}, Items: []Item{
		{Star: true}, {Expr: Fn("posexplode_outer", list)},
	}}
	runner := newRunner(t, compileT(t, pipe(mv("parts", query))))
	input := Batch{Schema: schema("num int, extra string"), Rows: zset.Batch[row.Row]{
		{Row: R(7, "suffix"), Weight: 2}, {Row: R(8), Weight: 1},
	}}
	runner.mustStep(map[string]Batch{"docs": input})
	want := bag{
		R(7, 0, 7.0, "suffix"): 2, R(7, 1, nil, "suffix"): 2, R(7, 2, 2.5, "suffix"): 2,
		R(8, 0, 8.0): 1, R(8, 1, nil): 1, R(8, 2, 2.5): 1,
	}
	if !maps.Equal(runner.state["parts"], want) {
		t.Fatalf("got %v, want %v", runner.rows("parts"), bagText(want))
	}
	for index := range input.Rows {
		input.Rows[index].Weight *= -1
	}
	runner.mustStep(map[string]Batch{"docs": input})
	if got := runner.rows("parts"); len(got) > 0 {
		t.Fatalf("after retraction got %v", got)
	}
}
