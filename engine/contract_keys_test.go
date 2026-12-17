package engine

import (
	"context"
	"fmt"
	"testing"

	dyn "github.com/uhstray-io/stream"
	"github.com/uhstray-io/stream/plan"
	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/zset"
)

// The declared keys are not part of a table's definition, so a table is not
// recomputed when they come. The rows it holds have to keep them all the same.

// amountKey is a contract on promisePipeline's table with the amounts as its
// key, or without a key.
func amountKey(table string, keyed bool, more ...dyn.TableOption) []dyn.TableOption {
	column := "amount"
	if table == "totals" {
		column = "total"
	}
	options := []dyn.TableOption{dyn.Contract(dyn.Column(column, dyn.Int))}
	if keyed {
		options = with(options, dyn.ContractKeys(column))
	}
	return with(options, more...)
}

var sharedAmounts = []string{`{"id":1,"user":"a","amount":10}`, `{"id":2,"user":"b","amount":10}`}

// recordedContracts is how many versions of a table's contract the catalog has.
func recordedContracts(t *testing.T, testLake *lake, table string) int {
	t.Helper()
	return len(contractHistory(t, testLake, "promise", table).Versions)
}

// TestKeysAddedToAContract: over stored rows that share one. The run is
// refused with no new data, with new data for the table, and for no other
// reason than its stored rows. Each way out that the error names works, and
// after it the key is kept.
func TestKeysAddedToAContract(t *testing.T) {
	for _, table := range promiseTables {
		for name, fresh := range map[string][]string{
			"no_data": nil, "new_data": {`{"id":3,"user":"c","amount":5}`}, "a_file_of_no_rows": {``},
		} {
			t.Run(table+"_"+name, func(t *testing.T) {
				testLake := newLake(t)
				testLake.drop(sharedAmounts...)
				testLake.mustRun(promisePipeline(testLake, table, amountKey(table, false)...))
				before, epoch := snap(t, testLake, promiseTables), committedEpoch(t, testLake, "promise")
				if fresh != nil {
					testLake.drop(fresh...)
				}
				for range 2 {
					_, err := testLake.run(promisePipeline(testLake, table, amountKey(table, true)...))
					wants(t, errorText(t, err, "new keys over rows that share one"), "table "+table, "(10) holds 2 rows",
						"held such rows already", "remove KEYS", "new_data_only", "full refresh")
					if got := snap(t, testLake, promiseTables); !sameTables(got, before) || committedEpoch(t, testLake, "promise") != epoch {
						t.Fatalf("the refused run left epoch %d and:%s\nwant epoch %d and:%s",
							committedEpoch(t, testLake, "promise"), showTables(got), epoch, showTables(before))
					}
					if got := recordedContracts(t, testLake, table); got != 1 {
						t.Fatalf("the catalog has %d contracts, and the refused one is not to be there", got)
					}
				}
				testLake.mustRun(promisePipeline(testLake, table, amountKey(table, false)...)) // without KEYS
				testLake.mustRun(promisePipeline(testLake, table, amountKey(table, true, newDataOnly)...))
				if got := recordedContracts(t, testLake, table); got != 2 {
					t.Fatalf("the catalog has %d contracts, want 2", got)
				}

				// The policy goes. So does the exception, in the first epoch. A
				// run with nothing to do does not read a table whose contract
				// the catalog has.
				testLake.mustRun(promisePipeline(testLake, table, amountKey(table, true)...))
				testLake.drop(`{"id":4,"user":"d","amount":7}`)
				before = snap(t, testLake, promiseTables)
				_, err := testLake.run(promisePipeline(testLake, table, amountKey(table, true)...))
				wants(t, errorText(t, err, "keys without the policy"), "table "+table, "(10) holds 2 rows", "new_data_only")
				if got := snap(t, testLake, promiseTables); !sameTables(got, before) {
					t.Fatalf("the refused run left:%s\nwant:%s", showTables(got), showTables(before))
				}

				// The source is corrected.
				testLake.remove(1)
				testLake.drop(`{"id":2,"user":"b","amount":11}`)
				refresh(t, testLake, promisePipeline(testLake, table, amountKey(table, true)...))
				testLake.drop(`{"id":5,"user":"e","amount":11}`)
				_, err = testLake.run(promisePipeline(testLake, table, amountKey(table, true)...))
				wants(t, errorText(t, err, "a key that is there already"), "(11) holds 2 rows")
			})
		}
	}
}

// TestKeysAddedWithNoNewData: rows that keep the new key are fine, and the
// contract is then in the catalog.
func TestKeysAddedWithNoNewData(t *testing.T) {
	testLake := newLake(t)
	testLake.mustRun(promisePipeline(testLake, "orders", amountKey("orders", true)...)) // nothing is there at all
	testLake.drop(`{"id":1,"user":"a","amount":10}`)
	testLake.mustRun(promisePipeline(testLake, "latest", amountKey("latest", false)...))
	testLake.mustRun(promisePipeline(testLake, "latest", amountKey("latest", true)...))
	if got := recordedContracts(t, testLake, "latest"); got != 2 {
		t.Fatalf("the catalog has %d contracts, want 2", got)
	}
	testLake.drop(`{"id":2,"user":"b","amount":10}`)
	_, err := testLake.run(promisePipeline(testLake, "latest", amountKey("latest", true)...))
	wants(t, errorText(t, err, "a key that is there already"), "(10) holds 2 rows")
}

// TestTheEpochThatEndsASharedKey: it brings KEYS and takes one of the rows
// away, so nothing is wrong after it. It can fail at any of its steps, and the
// check of the next try must not see its own rows as stored ones.
func TestTheEpochThatEndsASharedKey(t *testing.T) {
	for _, table := range []string{"totals", "latest"} {
		for _, point := range []hookPoint{hookAfterExec, hookAfterTables, hookAfterState, hookAfterCommit} {
			for _, retries := range []int{0, 1} {
				t.Run(fmt.Sprintf("%s_%s_retries_%d", table, point, retries), func(t *testing.T) {
					testLake := newLake(t)
					testLake.drop(sharedAmounts...)
					testLake.mustRun(promisePipeline(testLake, table, amountKey(table, false)...))
					testLake.drop(`{"id":3,"user":"b","amount":5}`)
					failed := false
					_, err := testLake.run(promisePipeline(testLake, table, amountKey(table, true)...), Retries(retries), withHook(func(_ string, at hookPoint, _ uint64) error {
						if failed || at != point {
							return nil
						}
						failed = true
						return errCrash
					}))
					if !failed || (err != nil) != (retries == 0) {
						t.Fatalf("failed %v, ended with %v", failed, err)
					}
					testLake.mustRun(promisePipeline(testLake, table, amountKey(table, true)...))
					testLake.drop(`{"id":4,"user":"c","amount":10}`)
					_, err = testLake.run(promisePipeline(testLake, table, amountKey(table, true)...))
					wants(t, errorText(t, err, "a key that is there already"), "(10) holds 2 rows")
				})
			}
		}
	}
}

// TestKeysAddedToAHalfCommittedEpoch: the tables have an epoch that makes two
// rows share a key, and the checkpoints do not. The next process has the keys
// and runs the same epoch again. It is refused, and goes on without them.
func TestKeysAddedToAHalfCommittedEpoch(t *testing.T) {
	for _, table := range promiseTables {
		t.Run(table, func(t *testing.T) {
			testLake := newLake(t)
			testLake.drop(sharedAmounts[0])
			testLake.mustRun(promisePipeline(testLake, table, amountKey(table, false)...))
			testLake.drop(sharedAmounts[1])
			if _, err := testLake.run(promisePipeline(testLake, table, amountKey(table, false)...), withHook(hookFuncAt(hookAfterTables))); err == nil {
				t.Fatal("the run did not fail")
			}
			for range 2 {
				_, err := testLake.run(promisePipeline(testLake, table, amountKey(table, true)...))
				wants(t, errorText(t, err, "keys over an epoch that is half there"), "table "+table, "(10) holds 2 rows")
			}
			testLake.mustRun(promisePipeline(testLake, table, amountKey(table, false)...))
			clean := newLake(t)
			clean.drop(sharedAmounts...)
			clean.mustRun(promisePipeline(clean, table, amountKey(table, false)...))
			if got, want := snap(t, testLake, promiseTables), snap(t, clean, promiseTables); !sameTables(got, want) {
				t.Fatalf("got:%s\nwant:%s", showTables(got), showTables(want))
			}
		})
	}
}

func hookFuncAt(point hookPoint) hookFunc {
	return func(_ string, at hookPoint, _ uint64) error {
		if at == point {
			return errCrash
		}
		return nil
	}
}

// TestSharedKeysWithNewDataOnly: rows that shared a key before it was declared
// stay. One of them can leave, and one can take the place of another. None
// can be added, to them or to a key that one row has.
func TestSharedKeysWithNewDataOnly(t *testing.T) {
	fine := [][]string{
		amounts("rome", 4, "a"), // a new row of the same user
		amounts("oslo", 1, "d"), // a city of its own
		append(amounts("rome", 9, "z"), `{"user":"b","city":"rome","amount":-1}`), // one comes and one goes
		{`{"user":"c","city":"rome","amount":-1}`},                                // one goes
	}
	refused := map[string][]string{
		"(rome) holds 3 rows": amounts("rome", 1, "e"),
		"(oslo) holds 2 rows": amounts("oslo", 1, "f"),
	}
	for _, bound := range admitBounds {
		for problem, lines := range refused {
			for _, retries := range []int{0, 1} {
				testLake := newLake(t)
				build := func(options ...dyn.TableOption) *dyn.Pipeline {
					pipeline := dyn.NewPipeline("shared", dyn.Storage(testLake.storage))
					pipeline.StreamingTable("landed", pipeline.FromSource(rawFiles(testLake, bound)))
					users := pipeline.MaterializedView("users", pipeline.ReadTable("landed").GroupBy("user", "city").Agg(dyn.Sum("amount").As("total")))
					pipeline.MaterializedView("kept", users.Where("total > 0"), with(options, dyn.Contract(dyn.Column("city", dyn.String)), newDataOnly)...)
					return pipeline
				}
				testLake.drop(amounts("rome", 1, "a", "b", "c")...)
				testLake.mustRun(build())
				for _, lines := range fine {
					testLake.drop(lines...)
					failed := false
					if _, err := testLake.run(build(dyn.ContractKeys("city")), Retries(retries), withHook(func(_ string, at hookPoint, _ uint64) error {
						if failed || at != hookAfterTables {
							return nil
						}
						failed = true
						return errCrash
					})); err != nil {
						testLake.mustRun(build(dyn.ContractKeys("city"))) // the next process
					}
				}
				before := snap(t, testLake, []string{"kept"})
				testLake.drop(lines...)
				_, err := testLake.run(build(dyn.ContractKeys("city")), Retries(retries))
				wants(t, errorText(t, err, problem), "table kept", problem)
				if got := snap(t, testLake, []string{"kept"}); !sameTables(got, before) {
					t.Fatalf("bound %d, the refused run left:%s\nwant:%s", bound, showTables(got), showTables(before))
				}
			}
		}
	}
}

// TestKeysThatBecomeFloats: the source widens the key column in the epoch
// that is checked. A stored 1 and a new 1.0 are the same key. With
// new_data_only the rows that shared one before still may.
func TestKeysThatBecomeFloats(t *testing.T) {
	for _, shared := range []bool{false, true} {
		for _, policy := range []bool{false, true} {
			t.Run(fmt.Sprintf("shared_%v_policy_%v", shared, policy), func(t *testing.T) {
				testLake := newLake(t)
				build := func(keyed bool) *dyn.Pipeline {
					var options []dyn.TableOption
					if keyed {
						options = []dyn.TableOption{dyn.Contract(dyn.Column("amount", dyn.Float)), dyn.ContractKeys("amount")}
					}
					if policy {
						options = with(options, newDataOnly)
					}
					pipeline := dyn.NewPipeline("floats", dyn.Storage(testLake.storage))
					pipeline.StreamingTable("landed", pipeline.ReadFiles("raw", testLake.landing, dyn.JSON))
					pipeline.StreamingTable("kept", pipeline.ReadTable("landed").Select("id", "amount"), options...)
					return pipeline
				}
				testLake.drop(`{"id":1,"amount":1}`)
				if shared {
					testLake.drop(`{"id":2,"amount":1}`)
				}
				testLake.mustRun(build(policy && !shared))
				if policy && shared {
					testLake.mustRun(build(true))
				}
				testLake.drop(`{"id":3,"amount":2.5}`, `{"id":4,"amount":1.0}`)
				_, err := testLake.run(build(true))
				wants(t, errorText(t, err, "a new row with a stored key as a float"), "(1.0) holds")
				testLake.remove(testLake.files)
				testLake.mustRun(build(policy && !shared))
				testLake.drop(`{"id":3,"amount":2.5}`)
				_, err = testLake.run(build(true))
				if shared && !policy {
					wants(t, errorText(t, err, "stored rows that share a key"), "(1.0) holds 2 rows")
					return
				}
				if err != nil {
					t.Fatal(err)
				}
				testLake.drop(`{"id":4,"amount":1.0}`)
				_, err = testLake.run(build(true))
				wants(t, errorText(t, err, "a stored key as a float"), "(1.0) holds")
			})
		}
	}
}

// TestKeysOfATableWithNoNewInput: only another source of the pipeline has new
// data. The first epoch checks the table all the same.
func TestKeysOfATableWithNoNewInput(t *testing.T) {
	for _, bound := range admitBounds {
		testLake := newLake(t)
		other := newLake(t)
		build := func(options ...dyn.TableOption) *dyn.Pipeline {
			pipeline := dyn.NewPipeline("apart", dyn.Storage(testLake.storage))
			pipeline.StreamingTable("landed", pipeline.ReadFiles("still", testLake.landing, dyn.JSON))
			pipeline.StreamingTable("kept", pipeline.ReadTable("landed").Select("id"), with(options, dyn.Contract(dyn.Column("id", dyn.Int)))...)
			pipeline.StreamingTable("apart", pipeline.FromSource(rawFiles(other, bound)))
			return pipeline
		}
		testLake.drop(`{"id":1}`, `{"id":1}`)
		other.drop(`{"id":1}`)
		testLake.mustRun(build())
		before := snap(t, testLake, []string{"kept", "apart"})
		var lines []string
		for id := range 40 { // more than one piece under the small bound
			lines = append(lines, fmt.Sprintf(`{"id":%d}`, id+2))
		}
		other.drop(lines...)
		_, err := testLake.run(build(dyn.ContractKeys("id")))
		wants(t, errorText(t, err, "keys over rows that share one"), "table kept", "(1) holds 2 rows")
		if got := snap(t, testLake, []string{"kept", "apart"}); !sameTables(got, before) {
			t.Fatalf("the refused run left:%s\nwant:%s", showTables(got), showTables(before))
		}
	}
}

// TestARunWithNothingToDoReadsATableOnce: and not at all if the catalog has
// the contract, or if the stored rows are not asked to keep it.
func TestARunWithNothingToDoReadsATableOnce(t *testing.T) {
	schema := row.MustSchema(row.Column{Name: "id", Kind: row.KindInt})
	contract := &plan.Contract{Columns: []plan.ContractColumn{{Name: "id", Kind: row.KindInt}}, Keys: []string{"id"}}
	for name, want := range map[string]int{"new": 1, "recorded": 0, "new_data_only": 0} {
		reads := 0
		audit := &contractAudit{contracts: map[string]*plan.Contract{"kept": contract}, guards: map[string]*plan.KeyGuard{"kept": plan.NewKeyGuard("kept", contract)},
			seeded: map[string]bool{}, recorded: map[string]bool{"kept": name == "recorded"}, newDataOnly: map[string]bool{"kept": name == "new_data_only"},
			read: func(context.Context, string, string) (*row.Schema, zset.Batch[row.Row], error) {
				reads++
				return schema, zset.Insert(row.Make(row.Int(1))), nil
			}}
		for range 3 {
			if err := audit.checkStored(t.Context()); err != nil {
				t.Fatal(err)
			}
		}
		if reads != want {
			t.Errorf("%s: the table was read %d times, want %d", name, reads, want)
		}
	}
}
