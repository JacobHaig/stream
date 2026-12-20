package plan

import (
	"bytes"
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/zset"
)

// deltaText is the sorted text of every table's delta in the last epoch.
func (r *runner) deltaText() map[string][]string {
	out := map[string][]string{}
	for name, id := range r.tables {
		b, _ := r.last.Output(id).(Batch)
		m := bag{}
		for _, c := range zset.Consolidate(b.Rows) {
			m[c.Row] += c.Weight
		}
		out[name] = bagText(m)
	}
	return out
}

// TestSnapshotRestore runs every stateful dynamic operator (joins of every
// kind, aggregates with min/max and DISTINCT state, distinct, lookup join,
// AUTO CDC SCD1 and SCD2) twice: once without interruption, and once
// moving to a graph of a freshly compiled program through Snapshot and
// Restore before every epoch. The deltas must be identical.
func TestSnapshotRestore(t *testing.T) {
	events := &memSource{name: "ev", schema: schema("id int, seq int, v string, del bool")}
	build := func() *Pipeline {
		queries := refQueries()
		var tables []*Table
		for _, n := range slices.Sorted(func(yield func(string) bool) {
			for k := range queries {
				if !yield(k) {
					return
				}
			}
		}) {
			tables = append(tables, mv(n, queries[n]))
		}
		cdc := func(name string, kind TableKind) *Table {
			return &Table{Name: name, Kind: kind, Query: Scan{Source: events},
				CDC: &CDC{Keys: []string{"id"}, Sequence: C("seq"), DeleteWhen: C("del"), Except: []string{"del"}}}
		}
		// The first row of each key of an input that only inserts.
		tables = append(tables, mv("latest_event", RowNumber{Input: Scan{Source: events}, Partition: []Expr{C("id")},
			Order: []SortKey{{Expr: C("seq"), Desc: true, NullsLast: true}}, Name: "rn", Limit: 1}))
		tables = append(tables, cdc("scd1", AutoCDC), cdc("scd2", AutoCDCHistory),
			&Table{Name: "lookup", Kind: StreamingTable, Query: Join{Left: Scan{Source: events, Alias: "e"},
				Right: Scan{Source: testB, Alias: "y"}, Kind: InnerJoin, Lookup: true, On: Eq(C("e.id"), C("y.k"))}})
		return &Pipeline{Name: "snap", Parallelism: 2, Tables: tables}
	}
	for seed := range uint64(5) {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			rng := rand.New(rand.NewPCG(seed, 11))
			plain := newRunner(t, compileT(t, build()))
			moved := newRunner(t, compileT(t, build()))
			cur := map[string]bag{"a": {}, "b": {}}
			for step := range 10 {
				in := map[string]Batch{
					"a": randBatch(rng, testA.schema, cur["a"]),
					"b": randBatch(rng, testB.schema, cur["b"]),
				}
				ev := Batch{Schema: events.schema}
				for range rng.IntN(5) {
					ev.Rows = append(ev.Rows, zset.Change[row.Row]{Row: R(rng.IntN(4), rng.IntN(20), pick(rng, "x", "y", "z"), rng.IntN(5) == 0), Weight: 1})
				}
				in["ev"] = ev

				var buf bytes.Buffer
				if err := moved.g.Snapshot(&buf); err != nil {
					t.Fatalf("step %d: Snapshot: %v", step, err)
				}
				fresh := compileT(t, build()).NewGraph()
				if err := fresh.Restore(&buf); err != nil {
					t.Fatalf("step %d: Restore: %v", step, err)
				}
				moved.g = fresh

				plain.mustStep(in)
				moved.mustStep(in)
				want, got := plain.deltaText(), moved.deltaText()
				for name, w := range want {
					if !slices.Equal(got[name], w) {
						t.Fatalf("step %d: table %s delta after restore:\n got %v\nwant %v", step, name, got[name], w)
					}
				}
			}
		})
	}
}
