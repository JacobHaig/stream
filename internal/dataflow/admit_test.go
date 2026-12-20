package dataflow

import (
	"context"
	"maps"
	"math/rand/v2"
	"strings"
	"testing"

	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/zset"
)

// evenOffset lets in the rows whose offset is even.
func evenOffset(holds bool) Admission {
	return Admission{Holds: holds, Judge: func(_ *row.Schema, changes zset.Batch[row.Row]) (zset.Batch[row.Row], map[int][]string) {
		var admitted zset.Batch[row.Row]
		broken := map[int][]string{}
		for index, change := range changes {
			if isEven(change.Row) {
				admitted = append(admitted, change)
			} else {
				broken[index] = []string{"even"}
			}
		}
		return admitted, broken
	}}
}

func isEven(values row.Row) bool { return values.Get(1).Int()%2 == 0 }

func addTo(sum map[row.Row]int64, changes zset.Batch[row.Row]) {
	for _, change := range changes {
		if sum[change.Row] += change.Weight; sum[change.Row] == 0 {
			delete(sum, change.Row)
		}
	}
}

func rowsWhere(sum map[row.Row]int64, keep func(row.Row) bool) map[row.Row]int64 {
	left := maps.Clone(sum)
	maps.DeleteFunc(left, func(values row.Row, _ int64) bool { return !keep(values) })
	return left
}

// TestAdmissionIsAFilterOverAnyChanges: whatever is added and taken back, in
// whatever epochs and pieces, the table, its gate, its reader and the held
// rows are at each epoch what the rule makes of the whole input.
func TestAdmissionIsAFilterOverAnyChanges(t *testing.T) {
	for _, holds := range []bool{false, true} {
		for seed := range uint64(40) {
			random := rand.New(rand.NewPCG(seed, 7))
			graph := NewGraph("admit", 2)
			source := addOriginSource(graph, "orders", false)
			expected := func(row.Row) bool { return true }
			var expects []Expectation[row.Row]
			if seed%2 == 0 {
				expected = amountIsNot(3)
				expects = []Expectation[row.Row]{{Name: "not_three", Policy: Drop, Check: expected}}
			}
			inner := NewMaterializedView(TableConfig{Name: "judged"}, source, expects)
			inner.SetGates([]Gate[row.Row]{{Name: "some", Grading: WarnOnly(), Kind: GateRowCount, Min: 0, HasMin: true}})
			table := NewRowTable(inner, []*row.Schema{originSchema}, originSchema, sameSchema, "")
			graph.Add(table)
			reader := NewRowTable(NewMaterializedView[row.Row](TableConfig{Name: "reader"}, table.ID(), nil),
				[]*row.Schema{originSchema}, originSchema, sameSchema, "")
			graph.Add(reader)
			if err := graph.Admit("judged", evenOffset(holds)); err != nil {
				t.Fatal(err)
			}
			graph.TrackOrigins()

			whole, stored, read, held := map[row.Row]int64{}, map[row.Row]int64{}, map[row.Row]int64{}, map[row.Row]int64{}
			for range 5 {
				run := graph.StartSplit(map[NodeID]bool{source: true})
				for pieces := 1 + random.IntN(3); pieces >= 0; pieces-- {
					var batch RowBatch
					if pieces > 0 {
						batch = originBatch(1, random.IntN(20), 1+random.IntN(12))
						batch.Origins = nil
						for index := range batch.Rows {
							change := &batch.Rows[index]
							if live := whole[change.Row]; live > 0 && random.IntN(2) == 0 {
								change.Weight = -live
							}
							addTo(whole, zset.Batch[row.Row]{*change})
						}
					}
					result, err := run.Round(context.Background(), map[NodeID]any{source: batch}, pieces == 0)
					if err != nil {
						t.Fatal(err)
					}
					for _, output := range []struct {
						table *RowTable
						sum   map[row.Row]int64
					}{{table, stored}, {reader, read}} {
						if delta, ok := result.Output(output.table.ID()).(RowBatch); ok {
							addTo(output.sum, delta.Rows)
						}
					}
					if run.Ran(table.ID()) {
						for _, one := range table.Quarantined() {
							addTo(held, zset.Batch[row.Row]{{Row: one.Row.(row.Row), Weight: one.Weight}})
						}
					}
				}
				want := rowsWhere(whole, func(values row.Row) bool { return expected(values) && isEven(values) })
				if !maps.Equal(stored, want) || !maps.Equal(read, want) {
					t.Fatalf("seed %d: the table has %v and its reader %v, want %v", seed, stored, read, want)
				}
				count := int64(0)
				for _, weight := range want {
					count += weight
				}
				if got := table.Gates()[0].Value; got != count {
					t.Fatalf("seed %d: the gate counts %d rows, want %d", seed, got, count)
				}
				wantHeld := map[row.Row]int64{}
				if holds {
					wantHeld = rowsWhere(whole, func(values row.Row) bool { return expected(values) && !isEven(values) })
				}
				if !maps.Equal(held, wantHeld) {
					t.Fatalf("seed %d: held %v, want %v", seed, held, wantHeld)
				}
			}
		}
	}
}

// TestAdmissionKeepsOrigins: a row that is not let in says where it was read
// from, also behind an expectation that kept rows before it out.
func TestAdmissionKeepsOrigins(t *testing.T) {
	for _, policy := range []Policy{Warn, Drop, Quarantine} {
		graph := NewGraph("admit", 1)
		source := addOriginSource(graph, "orders", true)
		table := addOriginTable(graph, "judged", source, policy)
		if err := graph.Admit("judged", evenOffset(true)); err != nil {
			t.Fatal(err)
		}
		graph.TrackOrigins()
		for _, count := range []int{30, 2, 11} {
			execOrigins(t, graph, map[NodeID]any{source: originBatch(1, 0, count)})
			want := 0
			for index := range count {
				threes := index%7 == 3
				if threes && policy == Quarantine || index%2 != 0 && !(threes && policy == Drop) {
					want++
				}
			}
			checkHeld(t, table.Quarantined(), want)
		}
	}
}

// TestAdmissionOfATableThatKeepsTheLatestRow: the rule is about the stored
// rows. A key whose latest row may not be in the table is not in it, and
// comes back with the next row that may.
func TestAdmissionOfATableThatKeepsTheLatestRow(t *testing.T) {
	build := func() (*Graph, NodeID, *RowTable) {
		graph := NewGraph("admit", 1)
		source := addOriginSource(graph, "events", true)
		stage := SCD1Stage(func(values row.Row) int64 { return values.Get(0).Int() }, func(values row.Row) int64 { return values.Get(2).Int() }, nil, nil)
		inner := NewCDCTable[row.Row, row.Row](AutoCDC, TableConfig{Name: "latest"}, source, nil, stage)
		table := NewRowTable(inner, []*row.Schema{originSchema}, originSchema, sameSchema, "")
		graph.Add(table)
		return graph, source, table
	}
	graph, source, table := build()
	if err := graph.Admit("latest", evenOffset(true)); err == nil || !strings.Contains(err.Error(), "quarantine table") {
		t.Fatalf("holding a stored row back gave the error %v", err)
	}
	if err := graph.Admit("missing", evenOffset(false)); err == nil {
		t.Fatal("a table that is not there took a rule")
	}
	graph, source, table = build()
	if err := graph.Admit("latest", evenOffset(false)); err != nil {
		t.Fatal(err)
	}
	stored := map[row.Row]int64{}
	for turn, offset := range []int64{2, 3, 5, 4} {
		event := row.Make(row.Int(1), row.Int(offset), row.Int(int64(turn)))
		result := execOrigins(t, graph, map[NodeID]any{source: RowBatch{Schema: originSchema, Rows: zset.Batch[row.Row]{{Row: event, Weight: 1}}}})
		addTo(stored, result.Output(table.ID()).(RowBatch).Rows)
		want := map[row.Row]int64{}
		if offset%2 == 0 {
			want[event] = 1
		}
		if !maps.Equal(stored, want) {
			t.Fatalf("after the event %v the table holds %v, want %v", event, stored, want)
		}
	}
}
