package plan

import (
	"slices"
	"strings"
	"testing"

	"github.com/uhstray-io/stream/row"
)

func TestOffsetTies(t *testing.T) {
	events := &memSource{name: "ev", schema: schema("id int, seq int, v string"), retracting: true}
	query := OffsetWindow{Input: Scan{Source: events}, Partition: []Expr{C("id")}, Order: []SortKey{{Expr: C("seq")}}, Columns: []OffsetColumn{
		{Name: "previous", Value: C("v"), Offset: 1, Default: V("start")},
		{Name: "following", Value: C("v"), Lead: true, Offset: 1, Default: V("end")},
	}}
	for _, parallelism := range []int{1, 4} {
		pipeline := pipe(mv("neighbours", query))
		pipeline.Parallelism = parallelism
		program := compileT(t, pipeline)
		run := newRunner(t, program)
		records := []row.Row{R(1, 2, "a"), R(1, 2, "a"), R(1, 2, "b"), R(1, 2, "z")}
		if parallelism > 1 {
			slices.Reverse(records)
		}
		run.mustStep(map[string]Batch{"ev": ins(events.schema, records...)})
		check := func(want bag) {
			t.Helper()
			if got := run.rows("neighbours"); !slices.Equal(got, bagText(want)) {
				t.Fatalf("parallelism %d got %v want %v", parallelism, got, bagText(want))
			}
		}
		check(bag{R(1, 2, "a", "start", "a"): 1, R(1, 2, "a", "a", "b"): 1, R(1, 2, "b", "a", "z"): 1, R(1, 2, "z", "b", "end"): 1})
		var saver snapshotter
		saver.save(t, run.g)
		run.g = program.NewGraph()
		saver.restore(t, run.g)
		run.mustStep(map[string]Batch{"ev": del(events.schema, R(1, 2, "b"))})
		check(bag{R(1, 2, "a", "start", "a"): 1, R(1, 2, "a", "a", "z"): 1, R(1, 2, "z", "a", "end"): 1})
	}
}

func TestOffsetRefusals(t *testing.T) {
	events := &memSource{name: "ev", schema: schema("id int, seq int, v string")}
	for _, test := range []struct {
		value, fallback, order Expr
		message                string
	}{
		{C("id"), C("v"), C("seq"), "incompatible value and default"},
		{Fn("current_timestamp"), V(nil), C("seq"), "deterministic values"},
		{C("v"), V(nil), Fn("current_timestamp"), "deterministic partition and order keys"},
	} {
		query := OffsetWindow{Input: Scan{Source: events}, Order: []SortKey{{Expr: test.order}}, Columns: []OffsetColumn{{Name: "previous", Value: test.value, Default: test.fallback, Offset: 1}}}
		_, err := Compile(t.Context(), pipe(mv("neighbours", query)))
		if err == nil || !strings.Contains(err.Error(), test.message) {
			t.Errorf("got %v, want %q", err, test.message)
		}
	}
}
