package engine

import (
	"fmt"
	"slices"
	"strings"
	"testing"

	dyn "github.com/uhstray-io/stream"
)

// A table that keeps its rows can get more gates or fewer. The saved state
// has figures of the gates it had, beside the state of the operators.

// countedTables are the tables of countedPipeline that have the gates.
var countedTables = []string{"orders", "latest", "history", "totals"}

// countedPipeline has a table of each kind with the gates of rules, and an
// operator with state before and after some of them. Every table keeps its
// rows when its definition changes.
func countedPipeline(testLake *lake, rules []string) *dyn.Pipeline {
	pipeline := dyn.NewPipeline("counted", dyn.Storage(testLake.storage))
	gates := with(storedGates(rules...), newDataOnly)
	landed := pipeline.StreamingTable("landed", pipeline.ReadFiles("raw", testLake.landing, dyn.JSON))
	pipeline.StreamingTable("orders", landed.Select("id", "user", "amount"), gates...)
	pipeline.AutoCDC("latest", landed.Select("id", "user", "amount"), with(gates, dyn.Keys("user"), dyn.SequenceBy("id"))...)
	pipeline.AutoCDC("history", landed.Select("id", "user", "amount"), with(gates, dyn.Keys("user"), dyn.SequenceBy("id"), dyn.SCD2())...)
	pipeline.MaterializedView("totals", pipeline.ReadTable("orders").GroupBy("user").Agg(dyn.Sum("amount").As("total")), gates...)
	pipeline.MaterializedView("users", pipeline.ReadTable("totals").GroupBy("total").Agg(dyn.Count().As("users")), newDataOnly)
	return pipeline
}

func countedLines(day int) []string {
	return []string{
		fmt.Sprintf(`{"id":%d,"user":"a","amount":%d}`, 10*day+1, day),
		fmt.Sprintf(`{"id":%d,"user":"u%d","amount":1}`, 10*day+2, day),
		fmt.Sprintf(`{"id":%d,"user":"u%d","amount":2}`, 10*day+3, day/2),
	}
}

// countedRules are the gates of each day. Days without a change come after
// each kind of change, and the days before the first gate save deltas.
var countedRules = [][]string{
	nil, nil,
	{"unique(user)"}, {"unique(user)"},
	{"row_count() >= 0", "unique(user)", "row_count() <= 900"},
	{"row_count() <= 900"}, {"row_count() <= 900"},
	nil, nil,
	{"row_count() >= 0", "unique(user)"},
}

// wantCounted returns what the tables hold each day when nothing ever had a
// gate.
func wantCounted(t *testing.T) []map[string]map[string]int64 {
	t.Helper()
	plainLake := newLake(t)
	var want []map[string]map[string]int64
	for day := range countedRules {
		plainLake.drop(countedLines(day)...)
		plainLake.mustRun(countedPipeline(plainLake, nil))
		want = append(want, snap(t, plainLake, append(slices.Clone(countedTables), "users")))
	}
	return want
}

func checkCounted(t *testing.T, testLake *lake, rules []string, want map[string]map[string]int64, what string, hasEvent bool) {
	t.Helper()
	if got := snap(t, testLake, append(slices.Clone(countedTables), "users")); !sameTables(got, want) {
		t.Fatalf("%s:%s\nwant:%s", what, showTables(got), showTables(want))
	}
	if looked := checkStoredGates(t, testLake, "counted", what); looked != len(rules)*len(countedTables) && hasEvent {
		t.Fatalf("%s: looked at %d gates, want %d", what, looked, len(rules)*len(countedTables))
	}
}

// savedNodes returns the last manifest's files of each table's own node.
func savedNodes(t *testing.T, testLake *lake, pipeline string) map[string]nodeManifest {
	t.Helper()
	store := checkpoints{ckptBucket(t, testLake.ckpt, pipeline)}
	manifest, ok, err := store.readManifest(t.Context(), committedEpoch(t, testLake, pipeline))
	if err != nil || !ok {
		t.Fatalf("read the manifest: %v, %v", ok, err)
	}
	nodes := map[string]nodeManifest{}
	for _, node := range manifest.Nodes {
		if name, isTable := strings.CutPrefix(node.Label, "table "); isTable {
			nodes[name] = node
		}
	}
	return nodes
}

// TestTheNumberOfGatesCanChange goes through the days of countedRules. One
// epoch fails at one of its steps, and is tried again by the same process, by
// the next one, or with other gates. The tables hold what they would without
// a gate, and the gates measure that.
func TestTheNumberOfGatesCanChange(t *testing.T) {
	want := wantCounted(t)
	const inProcess, nextProcess, replaced = "in_process", "next_process", "replaced"
	for _, point := range []hookPoint{hookAfterExec, hookAfterTables, hookAfterState, hookAfterCommit} {
		for _, again := range []string{inProcess, nextProcess, replaced} {
			t.Run(fmt.Sprintf("%s_%s", point, again), func(t *testing.T) {
				testLake := newLake(t)
				for day, rules := range countedRules {
					testLake.drop(countedLines(day)...)
					failed, retries := false, 0
					if again == inProcess {
						retries = 1
					}
					_, err := testLake.run(countedPipeline(testLake, rules), Retries(retries), withHook(func(_ string, at hookPoint, _ uint64) error {
						if failed || at != point {
							return nil
						}
						failed = true
						return errCrash
					}))
					if !failed || (err != nil) != (again != inProcess) {
						t.Fatalf("day %d: failed %v, ended with %v", day, failed, err)
					}
					if again == replaced {
						rules = append(slices.Clone(rules), "row_count() >= 1")
					}
					if err != nil {
						testLake.mustRun(countedPipeline(testLake, rules))
					}
					checkCounted(t, testLake, rules, want[day], fmt.Sprintf("day %d", day), point != hookAfterCommit)
				}
			})
		}
	}
}

// TestTheFilesOfAChangedGateCount: a table that gets or loses a gate is saved
// in full, and goes on with deltas once it has no gate. The other nodes keep
// the files they have.
func TestTheFilesOfAChangedGateCount(t *testing.T) {
	testLake := newLake(t)
	// Enough users that the AUTO CDC tables keep deltas: a state small
	// enough to ride in the manifest is written in full. They stay under
	// the gate row_count() <= 900.
	var filler []string
	for index := range 800 {
		filler = append(filler, fmt.Sprintf(`{"id":%d,"user":"filler-%d","amount":1}`, 1000+index, index))
	}
	for day, rules := range countedRules {
		lines := countedLines(day)
		if day == 0 {
			lines = append(lines, filler...)
		}
		testLake.drop(lines...)
		testLake.mustRun(countedPipeline(testLake, rules))
		nodes := savedNodes(t, testLake, "counted")
		changed := day > 0 && len(countedRules[day-1]) != len(rules)
		for _, name := range []string{"latest", "history"} {
			files := nodes[name].Files
			if alone := len(files) == 1; alone != (day == 0 || changed || len(rules) > 0) {
				t.Errorf("day %d: table %s is saved in %d files with %d gates", day, name, len(files), len(rules))
			}
		}
		for _, name := range []string{"orders", "totals"} {
			if _, saved := nodes[name]; saved != (len(rules) > 0) {
				t.Errorf("day %d: table %s has state: %v, with %d gates", day, name, saved, len(rules))
			}
		}
	}
}

// TestTheNumberOfGatesChangesWithNoRows: no table with a gate gets a row in
// the epoch that brings the change, or there is no epoch at all.
func TestTheNumberOfGatesChangesWithNoRows(t *testing.T) {
	testLake, other := newLake(t), newLake(t)
	build := func(rules ...string) *dyn.Pipeline {
		pipeline := countedPipeline(testLake, rules)
		pipeline.StreamingTable("apart", pipeline.ReadFiles("moving", other.landing, dyn.JSON))
		return pipeline
	}
	testLake.drop(countedLines(1)...)
	other.drop(`{"id":1}`)
	testLake.mustRun(build())
	want := snap(t, testLake, append(slices.Clone(countedTables), "users"))
	for step, rules := range [][]string{{"unique(user)"}, {"unique(user)", "row_count() >= 0"}, nil, {"row_count() >= 0"}} {
		epoch := committedEpoch(t, testLake, "counted")
		testLake.mustRun(build(rules...)) // nothing new: no epoch
		if got := committedEpoch(t, testLake, "counted"); got != epoch {
			t.Fatalf("step %d: epoch %d ran with no new data", step, got)
		}
		for again := range 2 {
			other.drop(`{"id":2}`)
			testLake.mustRun(build(rules...))
			checkCounted(t, testLake, rules, want, fmt.Sprintf("step %d, run %d", step, again+1), true)
		}
	}
	testLake.drop(countedLines(2)...)
	plainLake := newLake(t)
	for day := 1; day <= 2; day++ {
		plainLake.drop(countedLines(day)...)
		plainLake.mustRun(countedPipeline(plainLake, nil))
	}
	testLake.mustRun(build("unique(user)", "row_count() >= 1"))
	checkCounted(t, testLake, []string{"unique(user)", "row_count() >= 1"}, snap(t, plainLake, append(slices.Clone(countedTables), "users")), "with new rows", true)
}

// TestAnAddedGateJudgesTheStoredRows: a gate on a table that had none stops
// the first epoch if the stored rows break it, and leaves everything as it
// was. Taking the gate away again is a way out.
func TestAnAddedGateJudgesTheStoredRows(t *testing.T) {
	for _, name := range []string{"orders", "latest"} {
		t.Run(name, func(t *testing.T) {
			testLake := newLake(t)
			build := func(options ...dyn.TableOption) *dyn.Pipeline {
				return promisePipeline(testLake, name, with(options, newDataOnly)...)
			}
			testLake.drop(firstDay...)
			testLake.mustRun(build())
			before, epoch := snap(t, testLake, promiseTables), committedEpoch(t, testLake, "promise")
			testLake.drop(`{"id":3,"user":"c","amount":1}`)
			for range 2 {
				_, err := testLake.run(build(dyn.Gate("few", "row_count() <= 2", dyn.FailUpdate)))
				wants(t, errorText(t, err, "a gate that the stored rows break"), "table "+name, "few", "measured 3")
				if got := snap(t, testLake, promiseTables); !sameTables(got, before) || committedEpoch(t, testLake, "promise") != epoch {
					t.Fatalf("the refused run left:%s\nwant:%s", showTables(got), showTables(before))
				}
			}
			testLake.mustRun(build())
			if got := snap(t, testLake, []string{name})[name]; len(got) != 3 {
				t.Fatalf("table %s holds %v", name, got)
			}
		})
	}
}

// TestAQueryThatChangesWithItsGates: the state of which node is whose is then
// not sure, so it is refused, and nothing is written. In two runs it works.
func TestAQueryThatChangesWithItsGates(t *testing.T) {
	testLake := newLake(t)
	build := func(condition string, rules ...string) *dyn.Pipeline {
		pipeline := dyn.NewPipeline("both", dyn.Storage(testLake.storage))
		landed := pipeline.StreamingTable("landed", pipeline.ReadFiles("raw", testLake.landing, dyn.JSON))
		pipeline.StreamingTable("kept", landed.Where(condition).Select("id"), with(storedGates(rules...), newDataOnly)...)
		return pipeline
	}
	testLake.drop(`{"id":1}`)
	testLake.mustRun(build("id > 0"))
	before := snap(t, testLake, []string{"kept"})
	testLake.drop(`{"id":2}`, `{"id":5}`)
	_, err := testLake.run(build("id > 2", "unique(id)"))
	wants(t, errorText(t, err, "a new query and a new gate"), "table kept has 1 gates and had 0", "change the gates first", "full refresh needed")
	if got := snap(t, testLake, []string{"kept"}); !sameTables(got, before) {
		t.Fatalf("the refused run left:%s", showTables(got))
	}
	testLake.mustRun(build("id > 0", "unique(id)"))
	testLake.drop(`{"id":2}`, `{"id":6}`)
	testLake.mustRun(build("id > 2", "unique(id)"))
	want := map[string]map[string]int64{"kept": {"id=1:int": 1, "id=2:int": 1, "id=5:int": 1, "id=6:int": 1}}
	if got := snap(t, testLake, []string{"kept"}); !sameTables(got, want) {
		t.Fatalf("got:%s\nwant:%s", showTables(got), showTables(want))
	}
	checkStoredGates(t, testLake, "both", "in two runs")
}

// TestAChangedGateCountBindsNoOtherState: only the node that had the gates
// may be left out of the state. Another one that does not fit is refused as
// ever, also with the number of nodes right.
func TestAChangedGateCountBindsNoOtherState(t *testing.T) {
	relabel := func(from, to string) func(manifest *stateManifest) {
		return func(manifest *stateManifest) {
			for index := range manifest.Nodes {
				if manifest.Nodes[index].Label == from {
					manifest.Nodes[index].Label = to
					return
				}
			}
			panic("no node " + from)
		}
	}
	for name, testCase := range map[string]struct {
		edit    func(manifest *stateManifest)
		refused bool
	}{
		"version_2":      {edit: func(manifest *stateManifest) { manifest.Version = 2 }},
		"the_gated_node": {edit: relabel("table orders", "table others"), refused: true},
		"the_cdc_node":   {edit: relabel("table latest", "table others"), refused: true},
		"one_node_missing": {refused: true, edit: func(manifest *stateManifest) {
			manifest.Nodes = slices.DeleteFunc(manifest.Nodes, func(node nodeManifest) bool { return node.Label == "table history" })
		}},
	} {
		t.Run(name, func(t *testing.T) {
			for _, rules := range [][]string{nil, {"unique(user)", "row_count() >= 0"}} {
				testLake, plainLake := newLake(t), newLake(t)
				testLake.drop(countedLines(1)...)
				testLake.mustRun(countedPipeline(testLake, []string{"row_count() >= 0"}))
				editCommit(t, testLake, "counted", testCase.edit)
				testLake.drop(countedLines(2)...)
				_, err := testLake.run(countedPipeline(testLake, rules))
				if testCase.refused {
					wants(t, errorText(t, err, "a state that does not fit"), "full refresh needed")
					continue
				}
				if err != nil {
					t.Fatal(err)
				}
				for day := 1; day <= 2; day++ {
					plainLake.drop(countedLines(day)...)
					plainLake.mustRun(countedPipeline(plainLake, nil))
				}
				checkCounted(t, testLake, rules, snap(t, plainLake, append(slices.Clone(countedTables), "users")), name, true)
			}
		})
	}
}
