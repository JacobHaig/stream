package engine

import (
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"

	dyn "github.com/uhstray-io/stream"
	"github.com/uhstray-io/stream/plan"
	"github.com/uhstray-io/stream/table"
)

// A gate measures what a table holds. These tables keep their stored rows over
// a new definition, so what they hold is not what their query gives.

// storedGates are gates that stop nothing and show what they measured.
func storedGates(rules ...string) []dyn.TableOption {
	var options []dyn.TableOption
	for _, rule := range rules {
		options = append(options, dyn.Gate("gate "+rule, rule, dyn.Warn))
	}
	return options
}

// countStored measures a rule over the rows a table holds.
func countStored(t *testing.T, testLake *lake, name, rule string) int64 {
	t.Helper()
	held, err := table.Read(t.Context(), plan.TableLocation(testLake.storage, name))
	if err != nil {
		t.Fatal(err)
	}
	column, unique := strings.CutPrefix(strings.TrimSuffix(rule, ")"), "unique(")
	position := 0
	if unique {
		position, _ = held.Schema.Index(column)
	}
	var rows, shared int64
	keys := map[string]int64{}
	for _, change := range held.Rows {
		rows += change.Weight
		if key := change.Row.Get(position); !key.IsNull() {
			keys[key.String()] += change.Weight
		}
	}
	if !unique {
		return rows
	}
	for _, copies := range keys {
		if copies > 1 {
			shared++
		}
	}
	return shared
}

// checkStoredGates compares what the gates said in the last epoch with what
// the tables hold. It reports how many gates it looked at. A process that
// stopped right after the commit record has written no event.
func checkStoredGates(t *testing.T, testLake *lake, pipeline, what string) int {
	t.Helper()
	events, err := ReadEvents(t.Context(), testLake.ckpt, pipeline)
	if err != nil {
		t.Fatal(err)
	}
	looked := 0
	for _, event := range slices.Backward(events) {
		if event.Type != EventEpochCommitted {
			continue
		}
		if event.Epoch != committedEpoch(t, testLake, pipeline) {
			return 0
		}
		for _, one := range event.Tables {
			for _, gate := range one.Gates {
				looked++
				if want := countStored(t, testLake, one.Name, gate.Rule); gate.Value != want {
					t.Errorf("%s: %s of table %s measured %d, the table has %d", what, gate.Rule, one.Name, gate.Value, want)
				}
			}
		}
		return looked
	}
	return 0
}

// keptShape is a way for totals to keep its rows when its rule goes.
type keptShape struct {
	name  string
	build func(testLake *lake, bound int64, day olderDay, gates []dyn.TableOption) *dyn.Pipeline
	// below says that the tables below are computed from the history.
	below bool
	gates int // how many gates the pipeline has
}

func gatedShapes() []keptShape {
	rule := olderRules["expect_drop"]
	return []keptShape{{name: "recompute_below", below: true, gates: 2,
		build: func(testLake *lake, bound int64, day olderDay, gates []dyn.TableOption) *dyn.Pipeline {
			return olderPipeline(testLake, bound, with(day.options(rule), gates...), nil)
		},
	}, {name: "nothing_recomputed", gates: 4,
		build: func(testLake *lake, bound int64, day olderDay, gates []dyn.TableOption) *dyn.Pipeline {
			day.policy = true
			pipeline := dyn.NewPipeline("older", dyn.Storage(testLake.storage))
			landed := pipeline.FromSource(rawFiles(testLake, bound))
			pipeline.StreamingTable("landed", landed)
			pipeline.MaterializedView("users", pipeline.ReadTable("landed").GroupBy("user", "city").Agg(dyn.Sum("amount").As("total")))
			pipeline.MaterializedView("totals", pipeline.ReadTable("users").Select("city", "total"), with(day.options(rule), gates...)...)
			pipeline.MaterializedView("copied", pipeline.ReadTable("totals").Select("*"), with(gates, newDataOnly)...)
			return pipeline
		},
	}}
}

// keptGates are the gates of each day. The second day brings other ones.
func keptGates(day int) []dyn.TableOption {
	if day == 0 {
		return storedGates("row_count() >= 0", "unique(city)")
	}
	return storedGates("unique(total)", "row_count() <= 3")
}

// TestGatesMeasureTheStoredRows goes through the days of olderDays: the
// second changes the rule and the gates, and later ones take back rows that
// were never stored. One epoch fails at one of its steps. It is tried again by
// the same process or by the next one, or its tables stay ahead and the next
// day's definition takes its place.
func TestGatesMeasureTheStoredRows(t *testing.T) {
	smallRecompute(t)
	const inProcess, nextProcess, replaced = "in_process", "next_process", "replaced"
	for _, shape := range gatedShapes() {
		for _, bound := range admitBounds {
			for _, point := range []hookPoint{hookAfterExec, hookAfterTables, hookAfterState, hookAfterCommit} {
				for _, again := range []string{inProcess, nextProcess, replaced} {
					for failing := range 4 {
						if again == replaced && (failing == 0 || point == hookAfterCommit) {
							continue // nothing to compare with, or nothing to replace
						}
						t.Run(fmt.Sprintf("%s_%d_%s_%s_day_%d", shape.name, bound, point, again, failing+1), func(t *testing.T) {
							testLake := newLake(t)
							for index, day := range olderDays() {
								testLake.drop(day.lines...)
								pipeline := shape.build(testLake, bound, day, keptGates(index))
								failed := index != failing
								retries := 0
								if again == inProcess {
									retries = 1
								}
								_, err := testLake.run(pipeline, Retries(retries), withHook(func(_ string, at hookPoint, _ uint64) error {
									if failed || at != point {
										return nil
									}
									failed = true
									return errCrash
								}))
								if !failed || (err != nil) != (index == failing && again != inProcess) {
									t.Fatalf("day %d: failed %v, ended with %v", index+1, failed, err)
								}
								if err != nil && again == replaced {
									// One gate fewer is a new definition.
									day.policy = true
									if _, err = testLake.run(shape.build(testLake, bound, day, storedGates("unique(city)", "unique(total)"))); err != nil {
										t.Fatal(err)
									}
								} else if err != nil {
									testLake.mustRun(pipeline)
								}
								want := map[string]map[string]int64{"totals": day.totals, "copied": day.totals}
								if shape.below {
									want["copied"] = day.all
								}
								what := fmt.Sprintf("after day %d", index+1)
								if got := snap(t, testLake, []string{"totals", "copied"}); again != replaced && !sameTables(got, want) {
									t.Fatalf("%s:%s\nwant:%s", what, showTables(got), showTables(want))
								}
								if looked := checkStoredGates(t, testLake, "older", what); looked != shape.gates && point != hookAfterCommit {
									t.Fatalf("%s: looked at %d gates, want %d", what, looked, shape.gates)
								}
							}
						})
					}
				}
			}
		}
	}
}

// TestAGateJudgesTheStoredRows: while a table beside it is recomputed, and
// while nothing is. A gate the stored rows keep does not stop the epoch, and
// one they break does, also if the gate it replaces was never broken.
func TestAGateJudgesTheStoredRows(t *testing.T) {
	build := func(testLake *lake, beside string, options ...dyn.TableOption) *dyn.Pipeline {
		pipeline := dyn.NewPipeline("judged", dyn.Storage(testLake.storage))
		pipeline.StreamingTable("landed", pipeline.ReadFiles("raw", testLake.landing, dyn.JSON))
		pipeline.StreamingTable("kept", pipeline.ReadTable("landed").Select("id"), with(options, newDataOnly)...)
		pipeline.StreamingTable("beside", pipeline.ReadTable("landed").Where(beside).Select("id"))
		return pipeline
	}
	rule := dyn.Expect("late", "id > 2", dyn.Drop)
	for _, testCase := range []struct{ gate, refused string }{
		{gate: "row_count() = 5"},
		{gate: "row_count() <= 4", refused: "measured 5"},
		{gate: "unique(id)", refused: "measured 1"},
	} {
		for _, beside := range []string{"id > 0", "id > 1"} {
			t.Run(testCase.gate+"_beside_"+beside, func(t *testing.T) {
				testLake := newLake(t)
				testLake.drop(`{"id":1}`, `{"id":1}`, `{"id":2}`, `{"id":3}`)
				testLake.mustRun(build(testLake, "id > 0", storedGates("row_count() >= 0")...))
				before := snap(t, testLake, []string{"kept", "beside"})
				testLake.drop(`{"id":4}`)
				_, err := testLake.run(build(testLake, beside, rule, dyn.Gate("rule", testCase.gate, dyn.Fail)))
				if testCase.refused == "" {
					if err != nil {
						t.Fatal(err)
					}
					checkStoredGates(t, testLake, "judged", "after the change")
					return
				}
				wants(t, errorText(t, err, "a gate that the stored rows break"), "table kept", testCase.gate, testCase.refused)
				if got := snap(t, testLake, []string{"kept", "beside"}); !sameTables(got, before) {
					t.Fatalf("the refused run left:%s\nwant:%s", showTables(got), showTables(before))
				}
			})
		}
	}
}

// TestAGateThatComesWithNoRows: the epoch that changes a gate has rows for
// another table only. What the gate measured is there after a restart.
func TestAGateThatComesWithNoRows(t *testing.T) {
	testLake, other := newLake(t), newLake(t)
	build := func(rule string) *dyn.Pipeline {
		pipeline := dyn.NewPipeline("judged", dyn.Storage(testLake.storage))
		pipeline.StreamingTable("landed", pipeline.ReadFiles("still", testLake.landing, dyn.JSON))
		pipeline.StreamingTable("kept", pipeline.ReadTable("landed").Select("id"), with(storedGates(rule), newDataOnly)...)
		pipeline.StreamingTable("apart", pipeline.ReadFiles("moving", other.landing, dyn.JSON))
		return pipeline
	}
	testLake.drop(`{"id":1}`, `{"id":1}`)
	other.drop(`{"id":1}`)
	testLake.mustRun(build("row_count() >= 0"))
	for day := range 3 {
		other.drop(`{"id":2}`)
		testLake.mustRun(build("unique(id)"))
		if looked := checkStoredGates(t, testLake, "judged", fmt.Sprintf("day %d", day)); looked != 1 {
			t.Fatalf("looked at %d gates", looked)
		}
	}
}

// TestAGateOnANewColumn: the stored rows do not have the column, so for them
// it is NULL, and a row with no key is in no gate on that key.
func TestAGateOnANewColumn(t *testing.T) {
	testLake := newLake(t)
	build := func(gate string, columns ...any) *dyn.Pipeline {
		pipeline := dyn.NewPipeline("judged", dyn.Storage(testLake.storage))
		pipeline.StreamingTable("landed", pipeline.ReadFiles("raw", testLake.landing, dyn.JSON))
		pipeline.StreamingTable("kept", pipeline.ReadTable("landed").Select(columns...), with(storedGates(gate), newDataOnly)...)
		return pipeline
	}
	testLake.drop(`{"id":1,"user":"a"}`, `{"id":1,"user":"a"}`)
	testLake.mustRun(build("unique(id)", "id"))
	testLake.drop(`{"id":2,"user":"b"}`, `{"id":3,"user":"b"}`)
	testLake.mustRun(build("unique(user)", "id", "user"))
	if looked := checkStoredGates(t, testLake, "judged", "with the new column"); looked != 1 {
		t.Fatalf("looked at %d gates", looked)
	}
}

// TestAnUnchangedTableKeepsItsRows: two other tables change in one run, and
// one of them has the policy, so every table runs over the history. A table
// with the policy that nothing changed keeps the rows of its earlier
// definition, its mark and its gates. One whose policy is gone is recomputed.
func TestAnUnchangedTableKeepsItsRows(t *testing.T) {
	smallRecompute(t)
	for _, bound := range admitBounds {
		for _, policy := range []bool{true, false} {
			t.Run(fmt.Sprintf("%d_policy_%v", bound, policy), func(t *testing.T) {
				testLake := newLake(t)
				build := func(kept, other, beside string, options ...dyn.TableOption) *dyn.Pipeline {
					pipeline := dyn.NewPipeline("judged", dyn.Storage(testLake.storage))
					pipeline.StreamingTable("landed", pipeline.FromSource(rawFiles(testLake, bound)))
					landed := pipeline.ReadTable("landed")
					pipeline.StreamingTable("kept", landed.Where(kept).Select("id"), with(storedGates("row_count() >= 0", "unique(id)"), options...)...)
					pipeline.StreamingTable("other", landed.Where(other).Select("id"), newDataOnly)
					pipeline.StreamingTable("beside", landed.Where(beside).Select("id"))
					return pipeline
				}
				testLake.drop(`{"id":1}`, `{"id":1}`, `{"id":3}`)
				testLake.mustRun(build("id > 0", "id > 0", "id > 0", newDataOnly))
				testLake.drop(`{"id":4}`)
				testLake.mustRun(build("id > 2", "id > 0", "id > 0", newDataOnly))
				want := map[string]int64{"id=1:int": 2, "id=3:int": 1, "id=4:int": 1}
				wantMarked := []string{"kept", "other"}
				options := []dyn.TableOption{newDataOnly}
				if !policy {
					delete(want, "id=1:int")
					wantMarked, options = []string{"other"}, nil
				}
				for day := range 2 {
					testLake.drop(fmt.Sprintf(`{"id":%d}`, 5+day))
					want[fmt.Sprintf("id=%d:int", 5+day)] = 1
					testLake.mustRun(build("id > 2", "id > 1", "id > 1", options...))
					if got := snap(t, testLake, []string{"kept"})["kept"]; !maps.Equal(got, want) {
						t.Fatalf("day %d: kept holds %v, want %v", day, got, want)
					}
					if looked := checkStoredGates(t, testLake, "judged", fmt.Sprintf("day %d", day)); looked != 2 {
						t.Fatalf("looked at %d gates", looked)
					}
					if got := marked(t, testLake, "judged"); !slices.Equal(got, wantMarked) {
						t.Fatalf("day %d: marked %v, want %v", day, got, wantMarked)
					}
				}
			})
		}
	}
}

// TestAnUnchangedViewKeepsItsRows: the same for a view that takes rows back.
// From the third day on, each day changes two tables beside it, and one epoch
// fails with its tables committed.
func TestAnUnchangedViewKeepsItsRows(t *testing.T) {
	smallRecompute(t)
	rule := olderRules["expect_drop"]
	for _, bound := range admitBounds {
		for failing := 1; failing < 5; failing++ {
			for _, retries := range []int{0, 1} {
				t.Run(fmt.Sprintf("%d_day_%d_retries_%d", bound, failing+1, retries), func(t *testing.T) {
					testLake := newLake(t)
					for index, day := range olderDays() {
						day.policy = true
						pipeline := olderPipeline(testLake, bound, with(day.options(rule), storedGates("unique(total)")...), nil)
						condition := fmt.Sprintf("total > %d", max(index, 1))
						pipeline.MaterializedView("other", pipeline.ReadTable("users").Where(condition).Select("city"), newDataOnly)
						pipeline.MaterializedView("beside", pipeline.ReadTable("users").Where(condition).Select("city"))
						testLake.drop(day.lines...)
						failed := index != failing
						_, err := testLake.run(pipeline, Retries(retries), withHook(func(_ string, at hookPoint, _ uint64) error {
							if failed || at != hookAfterTables {
								return nil
							}
							failed = true
							return errCrash
						}))
						if err != nil {
							if index != failing {
								t.Fatal(err)
							}
							testLake.mustRun(pipeline)
						}
						day.check(t, testLake, fmt.Sprintf("after day %d", index+1))
						if looked := checkStoredGates(t, testLake, "older", fmt.Sprintf("after day %d", index+1)); looked != 1 {
							t.Fatalf("looked at %d gates", looked)
						}
					}
				})
			}
		}
	}
}
