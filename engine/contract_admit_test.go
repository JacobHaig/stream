package engine

import (
	"errors"
	"fmt"
	"maps"
	"testing"

	dyn "github.com/uhstray-io/stream"
	"github.com/uhstray-io/stream/plan"
	"github.com/uhstray-io/stream/source/files"
)

// A contract ON VIOLATION DROP or QUARANTINE decides which rows a table
// holds. These tests hold every way to get there to a clean rebuild: the
// same files, with the last definition, in one run from nothing. They
// compare the contracted tables, their quarantine tables, and the tables
// that read them, which may only see the rows that were let in.

// admission says which contracts admitPipeline declares.
type admission struct {
	mode dyn.ContractMode
	on   bool
}

// admitPipeline has a contract on each kind of table: one that stores the
// rows of a file, a view whose rows are taken back as its groups change, and
// one that keeps the latest row of a key. Each has readers, some stateful.
// An AUTO CDC table cannot quarantine, so people always drops.
func admitPipeline(testLake *lake, bound int64, admits admission) *dyn.Pipeline {
	pipeline := dyn.NewPipeline("admit", dyn.Storage(testLake.storage))
	raw := pipeline.FromSource(files.Rows("raw", testLake.landing, files.JSON, files.MemoryBound(bound)))
	promises := func(mode dyn.ContractMode, options ...dyn.TableOption) []dyn.TableOption {
		if !admits.on {
			return nil
		}
		return append(options, dyn.OnViolation(mode))
	}
	bronze := promises(admits.mode, dyn.Contract(dyn.Column("id", dyn.Int).NotNull(), dyn.Column("user", dyn.String),
		dyn.Column("amount", dyn.Int), dyn.Column("city", dyn.String)), dyn.ContractKeys("id"))
	if admits.on {
		bronze = append(bronze, dyn.Gate("rows", "row_count() >= 1", dyn.FailUpdate)) // of the rows let in
	}
	pipeline.StreamingTable("bronze", raw, bronze...)
	pipeline.StreamingTable("silver", pipeline.ReadTable("bronze").Select("*"))
	pipeline.MaterializedView("gold", pipeline.ReadTable("silver").GroupBy("city").Agg(dyn.Count().As("n")))

	// The sum of a user with no amount yet is NULL, and is taken back by the
	// first amount.
	pipeline.MaterializedView("totals", pipeline.ReadTable("bronze").GroupBy("user").Agg(dyn.Sum("amount").As("total")),
		promises(admits.mode, dyn.Contract(dyn.Column("user", dyn.String), dyn.Column("total", dyn.Int).NotNull()))...)
	pipeline.MaterializedView("users", pipeline.ReadTable("totals").GroupBy().Agg(dyn.Count().As("n"), dyn.Sum("total").As("all_of_it")))

	pipeline.AutoCDC("people", pipeline.ReadTable("bronze").Select("user", "id", "city"), append(
		promises(dyn.ContractDrop, dyn.Contract(dyn.Column("user", dyn.String), dyn.Column("city", dyn.String).NotNull())),
		dyn.Keys("user"), dyn.SequenceBy("id"))...)
	pipeline.MaterializedView("joined", pipeline.ReadTable("totals").Join(
		pipeline.ReadTable("people").SelectExpr("user AS name", "city"), "user = name"))
	return pipeline
}

var admitTables = []string{"bronze", "bronze_quarantine", "silver", "gold", "totals", "totals_quarantine", "users", "people", "joined"}

// admitDays are the files. In each some rows have no id, some users have no
// amount, or get their first one, and some move to no city or back from it.
func admitDays() [][]string {
	return [][]string{{
		`{"id":1,"user":"a","amount":10,"city":"rome"}`,
		`{"id":null,"user":"a","amount":100,"city":"rome"}`,
		`{"id":2,"user":"b","amount":null,"city":"oslo"}`,
		`{"id":null,"user":"c","amount":7,"city":"bern"}`,
		`{"id":3,"user":"d","amount":null,"city":null}`,
		`{"id":null,"user":"c","amount":7,"city":"bern"}`,
	}, {
		`{"id":4,"user":"b","amount":5,"city":null}`,
		`{"id":null,"user":"b","amount":50,"city":"oslo"}`,
		`{"id":5,"user":"e","amount":null,"city":"rome"}`,
		`{"id":6,"user":"d","amount":8,"city":"bern"}`,
	}, {
		`{"id":7,"user":"e","amount":3,"city":null}`,
		`{"id":8,"user":"b","amount":4,"city":"rome"}`,
		`{"id":null,"user":"e","amount":9,"city":"rome"}`,
	}}
}

// admitRebuilt is what the definition gives over the first files from
// nothing.
func admitRebuilt(t *testing.T, days int, admits admission) map[string]map[string]int64 {
	t.Helper()
	clean := newLake(t)
	for _, day := range admitDays()[:days] {
		clean.drop(day...)
	}
	clean.mustRun(admitPipeline(clean, wholeBound, admits))
	return snap(t, clean, admitTables)
}

func admitted(t *testing.T, testLake *lake, what string, days int, admits admission) {
	t.Helper()
	if got, want := snap(t, testLake, admitTables), admitRebuilt(t, days, admits); !sameTables(got, want) {
		t.Fatalf("%s:%s\na clean rebuild:%s", what, showTables(got), showTables(want))
	}
}

var admitModes = []admission{{dyn.ContractDrop, true}, {dyn.ContractQuarantine, true}}

// admitBounds read a file whole, and a record or two at a time.
var admitBounds = []int64{wholeBound, 1 << 7}

func eachAdmission(t *testing.T, run func(t *testing.T, bound int64, admits admission)) {
	for _, admits := range admitModes {
		for _, bound := range admitBounds {
			t.Run(fmt.Sprintf("%s_%d", admits.mode, bound), func(t *testing.T) { run(t, bound, admits) })
		}
	}
}

// TestTheAdmittedRowsAreWhatTheReadersSee: epoch after epoch, by one
// process and by a new one each time.
func TestTheAdmittedRowsAreWhatTheReadersSee(t *testing.T) {
	eachAdmission(t, func(t *testing.T, bound int64, admits admission) {
		for _, restarts := range []bool{true, false} {
			testLake := newLake(t)
			running := New(testOpts(testLake.ckpt)...)
			if err := running.Add(admitPipeline(testLake, bound, admits), Triggered()); err != nil {
				t.Fatal(err)
			}
			for index, day := range admitDays() {
				testLake.drop(day...)
				if restarts {
					testLake.mustRun(admitPipeline(testLake, bound, admits))
				} else if _, err := running.RunPipeline(t.Context(), "admit", RunOptions{}); err != nil {
					t.Fatal(err)
				}
				admitted(t, testLake, fmt.Sprintf("restarts %v, after day %d", restarts, index+1), index+1, admits)
			}
		}
	})
}

// filteredPipeline is admitPipeline with no contracts. Each table that has
// one there keeps the same rows here by the condition of its own query, or
// for people by a condition in what reads it.
func filteredPipeline(testLake *lake) *dyn.Pipeline {
	pipeline := dyn.NewPipeline("admit", dyn.Storage(testLake.storage))
	pipeline.StreamingTable("bronze", pipeline.ReadFiles("raw", testLake.landing, dyn.JSON).Where("id IS NOT NULL"))
	pipeline.StreamingTable("silver", pipeline.ReadTable("bronze").Select("*"))
	pipeline.MaterializedView("gold", pipeline.ReadTable("silver").GroupBy("city").Agg(dyn.Count().As("n")))
	pipeline.MaterializedView("totals", pipeline.ReadTable("bronze").GroupBy("user").Agg(dyn.Sum("amount").As("total")).Where("total IS NOT NULL"))
	pipeline.MaterializedView("users", pipeline.ReadTable("totals").GroupBy().Agg(dyn.Count().As("n"), dyn.Sum("total").As("all_of_it")))
	pipeline.AutoCDC("every_person", pipeline.ReadTable("bronze").Select("user", "id", "city"), dyn.Keys("user"), dyn.SequenceBy("id"))
	pipeline.MaterializedView("people", pipeline.ReadTable("every_person").Where("city IS NOT NULL"))
	pipeline.MaterializedView("joined", pipeline.ReadTable("totals").Join(
		pipeline.ReadTable("people").SelectExpr("user AS name", "city"), "user = name"))
	return pipeline
}

// TestAContractIsAFilterForTheReaders holds the clean rebuild itself to a
// pipeline that has no contract at all.
func TestAContractIsAFilterForTheReaders(t *testing.T) {
	tables := []string{"bronze", "silver", "gold", "totals", "users", "people", "joined"}
	for days := 1; days <= len(admitDays()); days++ {
		filtered := newLake(t)
		for _, day := range admitDays()[:days] {
			filtered.drop(day...)
		}
		filtered.mustRun(filteredPipeline(filtered))
		want := snap(t, filtered, tables)
		for _, admits := range admitModes {
			got := admitRebuilt(t, days, admits)
			held := len(got["bronze_quarantine"]) > 0
			delete(got, "bronze_quarantine")
			delete(got, "totals_quarantine")
			if !sameTables(got, want) {
				t.Errorf("%s, %d days:%s\nwith filters:%s", admits.mode, days, showTables(got), showTables(want))
			}
			if held != (admits.mode == dyn.ContractQuarantine) {
				t.Errorf("%s: rows held back: %v", admits.mode, held)
			}
		}
	}
}

// TestAChangedContractLeavesWhatARebuildHolds: a contract that is added,
// changed or taken away applies to the rows that are stored, in every table,
// whether the epoch has new data or not.
func TestAChangedContractLeavesWhatARebuildHolds(t *testing.T) {
	smallRecompute(t)
	eachAdmission(t, func(t *testing.T, bound int64, admits admission) {
		for _, fresh := range []bool{false, true} {
			testLake := newLake(t)
			days := 1
			testLake.drop(admitDays()[0]...)
			testLake.mustRun(admitPipeline(testLake, bound, admission{}))
			if fresh {
				days++
				testLake.drop(admitDays()[1]...)
			}
			testLake.mustRun(admitPipeline(testLake, bound, admits))
			admitted(t, testLake, fmt.Sprintf("new data %v, with the new contract", fresh), days, admits)

			// The state the recompute left takes in the next file.
			if !fresh {
				days++
				testLake.drop(admitDays()[1]...)
				testLake.mustRun(admitPipeline(testLake, bound, admits))
				admitted(t, testLake, "the epoch after", days, admits)
			}
			days++
			testLake.drop(admitDays()[2]...)
			other := admitModes[0]
			if admits == other {
				other = admitModes[1]
			}
			testLake.mustRun(admitPipeline(testLake, bound, other))
			admitted(t, testLake, fmt.Sprintf("new data %v, with the other mode", fresh), days, other)
			testLake.mustRun(admitPipeline(testLake, bound, admission{}))
			admitted(t, testLake, fmt.Sprintf("new data %v, with no contract", fresh), days, admission{})
		}
	})
}

// TestAContractEpochThatFails: the epoch fails at each of its steps, and is
// tried again by the same process or by the next one, with a contract that
// was there before and with one that is new.
func TestAContractEpochThatFails(t *testing.T) {
	smallRecompute(t)
	crash := errors.New("crash")
	eachAdmission(t, func(t *testing.T, bound int64, admits admission) {
		for _, before := range []admission{admits, {}} {
			for _, point := range []hookPoint{hookAfterExec, hookAfterTables, hookAfterCommit} {
				for _, restarts := range []bool{true, false} {
					what := fmt.Sprintf("contract before %v, failed at %v, restarts %v", before.on, point, restarts)
					testLake := newLake(t)
					testLake.drop(admitDays()[0]...)
					testLake.mustRun(admitPipeline(testLake, bound, before))
					testLake.drop(admitDays()[1]...)
					failed := false
					retries := 1
					if restarts {
						retries = 0
					}
					_, err := testLake.run(admitPipeline(testLake, bound, admits), Retries(retries), withHook(func(_ string, at hookPoint, _ uint64) error {
						if failed || at != point {
							return nil
						}
						failed = true
						return crash
					}))
					if !failed {
						t.Fatalf("%s: the epoch did not get there", what)
					}
					if restarts {
						if err == nil {
							t.Fatalf("%s: the run did not fail", what)
						}
						testLake.mustRun(admitPipeline(testLake, bound, admits))
					} else if err != nil {
						t.Fatalf("%s: %v", what, err)
					}
					admitted(t, testLake, what, 2, admits)
					testLake.drop(admitDays()[2]...)
					testLake.mustRun(admitPipeline(testLake, bound, admits))
					admitted(t, testLake, what+", and the epoch after", 3, admits)
				}
			}
		}
	})
}

// TestAdmittedRowsInTheEvents: the events count the rows that were let in,
// for the table and for what reads it, and the rows that are held.
func TestAdmittedRowsInTheEvents(t *testing.T) {
	eachAdmission(t, func(t *testing.T, bound int64, admits admission) {
		testLake := newLake(t)
		testLake.drop(admitDays()[0]...)
		testLake.mustRun(admitPipeline(testLake, bound, admits))
		held := map[string]int64{}
		if admits.mode == dyn.ContractQuarantine {
			held = map[string]int64{"bronze": 3, "totals": 2}
		}
		for _, event := range lastCommit(t, testLake.ckpt, "admit").Tables {
			want := map[string]int64{"bronze": 3, "silver": 3, "totals": 1, "people": 2}
			if added, checked := want[event.Name]; checked && (event.Added != added || event.Removed != 0) {
				t.Errorf("%s: added %d and removed %d, want %d added", event.Name, event.Added, event.Removed, added)
			}
			if event.Name == "bronze" && (len(event.Gates) != 1 || event.Gates[0].Value != 3) {
				t.Errorf("bronze: the gate measured %+v, want 3 rows", event.Gates)
			}
			if event.Quarantined != held[event.Name] || event.Dropped != 0 {
				t.Errorf("%s: %d quarantined and %d dropped by expectations, want %d and 0", event.Name, event.Quarantined, event.Dropped, held[event.Name])
			}
		}
	})
}

// TestAKeyIsCheckedOnTheAdmittedRows: rows that are not let in share a key
// with no one, and the rows that are still may not repeat one, also when the
// contract is new and the stored rows repeat it.
func TestAKeyIsCheckedOnTheAdmittedRows(t *testing.T) {
	eachAdmission(t, func(t *testing.T, bound int64, admits admission) {
		build := func(testLake *lake, admits admission) *dyn.Pipeline {
			pipeline := dyn.NewPipeline("shop", dyn.Storage(testLake.storage))
			var options []dyn.TableOption
			if admits.on {
				options = []dyn.TableOption{dyn.Contract(dyn.Column("id", dyn.Int), dyn.Column("amount", dyn.Int).NotNull()),
					dyn.ContractKeys("id"), dyn.OnViolation(admits.mode)}
			}
			pipeline.StreamingTable("bronze", pipeline.FromSource(files.Rows("raw", testLake.landing, files.JSON, files.MemoryBound(bound))), options...)
			pipeline.StreamingTable("silver", pipeline.ReadTable("bronze").Select("*"))
			return pipeline
		}
		testLake := newLake(t)
		testLake.drop(`{"id":1,"amount":5}`, `{"id":1,"amount":null}`, `{"id":1,"amount":null}`)
		testLake.mustRun(build(testLake, admission{}))
		testLake.mustRun(build(testLake, admits))
		want := map[string]int64{"id=1:int amount=5:int": 1}
		for _, name := range []string{"bronze", "silver"} {
			if got, _ := testLake.rows(name); !maps.Equal(got, want) {
				t.Errorf("%s holds %v, want %v", name, got, want)
			}
		}
		before := tableVersion(t, plan.TableLocation(testLake.storage, "bronze"))
		testLake.drop(`{"id":1,"amount":6}`)
		_, err := testLake.run(build(testLake, admits))
		wants(t, errorText(t, err, "a repeated key"), "declared key")
		if after := tableVersion(t, plan.TableLocation(testLake.storage, "bronze")); after != before {
			t.Error("the refused epoch wrote the table")
		}
	})
}

// TestAReaderIsComputedAgainFromTheAdmittedRows: the contracted tables are
// kept, with the contract they had, and only what reads them is recomputed.
// It is then given their stored rows.
func TestAReaderIsComputedAgainFromTheAdmittedRows(t *testing.T) {
	smallRecompute(t)
	eachAdmission(t, func(t *testing.T, bound int64, admits admission) {
		build := func(testLake *lake, bound int64, condition string) *dyn.Pipeline {
			pipeline := admitPipeline(testLake, bound, admits)
			pipeline.MaterializedView("busy", pipeline.ReadTable("bronze").Where(condition).GroupBy("user").Agg(dyn.Count().As("n")))
			return pipeline
		}
		testLake, clean := newLake(t), newLake(t)
		for index, day := range admitDays() {
			testLake.drop(day...)
			clean.drop(day...)
			testLake.mustRun(build(testLake, bound, fmt.Sprintf("amount IS NULL OR amount > %d", index)))
		}
		clean.mustRun(build(clean, wholeBound, "amount IS NULL OR amount > 2"))
		tables := append([]string{"busy"}, admitTables...)
		if got, want := snap(t, testLake, tables), snap(t, clean, tables); !sameTables(got, want) {
			t.Fatalf("got:%s\na clean rebuild:%s", showTables(got), showTables(want))
		}
	})
}

// TestAContractForNewDataOnly: with refresh_policy = new_data_only a
// contract leaves the rows the table holds, as any other change of its
// definition does. A reader that is recomputed runs over the history with
// the new definition, so it does not see those rows: the same as with an
// expectation that drops them.
func TestAContractForNewDataOnly(t *testing.T) {
	build := func(testLake *lake, options ...dyn.TableOption) *dyn.Pipeline {
		pipeline := dyn.NewPipeline("shop", dyn.Storage(testLake.storage))
		pipeline.StreamingTable("bronze", pipeline.ReadFiles("raw", testLake.landing, dyn.JSON), options...)
		pipeline.StreamingTable("silver", pipeline.ReadTable("bronze").Select("*"))
		return pipeline
	}
	newData := dyn.RefreshPolicy(dyn.RefreshNewDataOnly)
	var ends []map[string]map[string]int64
	for _, options := range [][]dyn.TableOption{
		append(orderContract(), dyn.OnViolation(dyn.ContractDrop), newData),
		{dyn.Expect("id", "id IS NOT NULL", dyn.Drop), newData},
	} {
		testLake := newLake(t)
		testLake.drop(`{"id":1,"amount":1}`, `{"id":null,"amount":2}`)
		testLake.mustRun(build(testLake))
		testLake.drop(`{"id":3,"amount":3}`, `{"id":null,"amount":4}`)
		testLake.mustRun(build(testLake, options...))
		ends = append(ends, snap(t, testLake, []string{"bronze", "silver"}))
	}
	want := map[string]map[string]int64{
		"bronze": {"id=1:int amount=1:int": 1, "amount=2:int": 1, "id=3:int amount=3:int": 1},
		"silver": {"id=1:int amount=1:int": 1, "id=3:int amount=3:int": 1},
	}
	for index, what := range []string{"a contract", "an expectation"} {
		if !sameTables(ends[index], want) {
			t.Errorf("with %s:%s\nwant:%s", what, showTables(ends[index]), showTables(want))
		}
	}
}

// TestContractCrashMatrix crashes an epoch at each of its writes: one that
// applies a new contract to the stored rows, and one under a contract that
// was there. No crash may leave a row in a table, or in what reads it, that
// the contract refused, once the pipeline has run again.
func TestContractCrashMatrix(t *testing.T) {
	for _, admits := range admitModes {
		for _, isNew := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s_new_%v", admits.mode, isNew), func(t *testing.T) {
				t.Parallel()
				runCrashMatrix(t, acidCase{
					name: "contract",
					def: func(testLake *lake, run int) *dyn.Pipeline {
						if run == 0 && isNew {
							return admitPipeline(testLake, wholeBound, admission{})
						}
						return admitPipeline(testLake, wholeBound, admits)
					},
					tables: admitTables,
					days:   admitDays(),
				})
			})
		}
	}
}
