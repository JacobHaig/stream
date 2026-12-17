package engine

import (
	"fmt"
	"testing"

	dyn "github.com/uhstray-io/stream"
)

// A contract ON VIOLATION FAIL promises that no row of a table breaks it.
// So it also refuses to start over a table that holds such a row.

// promisePipeline has one table of each kind. options go to the one named.
// A user's total is NULL until the user has an amount.
func promisePipeline(testLake *lake, name string, options ...dyn.TableOption) *dyn.Pipeline {
	pipeline := dyn.NewPipeline("promise", dyn.Storage(testLake.storage))
	given := func(table string) []dyn.TableOption {
		if table == name {
			return options
		}
		return nil
	}
	// A contract on a table that reads a source is held to the source's
	// columns too, so these read a table.
	pipeline.StreamingTable("landed", pipeline.ReadFiles("raw", testLake.landing, dyn.JSON))
	raw := pipeline.ReadTable("landed")
	pipeline.StreamingTable("orders", raw.Select("id", "user", "amount"), given("orders")...)
	pipeline.MaterializedView("totals", raw.GroupBy("user").Agg(dyn.Sum("amount").As("total")), given("totals")...)
	pipeline.AutoCDC("latest", raw.Select("id", "user", "amount"),
		append(given("latest"), dyn.Keys("user"), dyn.SequenceBy("id"))...)
	pipeline.AutoCDC("history", raw.Select("id", "user", "amount"),
		append(given("history"), dyn.Keys("user"), dyn.SequenceBy("id"), dyn.SCD2())...)
	return pipeline
}

var promiseTables = []string{"orders", "totals", "latest", "history"}

func promiseOn(table string, options ...dyn.TableOption) []dyn.TableOption {
	column := "amount"
	if table == "totals" {
		column = "total"
	}
	return append([]dyn.TableOption{dyn.Contract(dyn.Column(column, dyn.Int).NotNull())}, options...)
}

var firstDay = []string{`{"id":1,"user":"a","amount":10}`, `{"id":2,"user":"b","amount":null}`}

// TestANewFailContractReadsTheStoredRows: the refused run leaves every table
// as it was, whether it has new data or not and as often as it is tried.
// Every way out of it works.
func TestANewFailContractReadsTheStoredRows(t *testing.T) {
	smallRecompute(t)
	for _, table := range promiseTables {
		for _, fresh := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s_fresh_%v", table, fresh), func(t *testing.T) {
				testLake := newLake(t)
				testLake.drop(firstDay...)
				testLake.mustRun(promisePipeline(testLake, ""))
				before, epoch := snap(t, testLake, promiseTables), committedEpoch(t, testLake, "promise")
				if fresh {
					testLake.drop(`{"id":3,"user":"c","amount":5}`)
				}
				for range 2 {
					_, err := testLake.run(promisePipeline(testLake, table, promiseOn(table)...))
					wants(t, errorText(t, err, "a new contract over a row that breaks it"), table, "NULL")
					if got := snap(t, testLake, promiseTables); !sameTables(got, before) {
						t.Fatalf("the refused run left:%s\nwant:%s", showTables(got), showTables(before))
					}
					if committedEpoch(t, testLake, "promise") != epoch {
						t.Fatal("the refused run committed an epoch")
					}
				}
				// With DROP the row goes. FAIL is refused again after that,
				// because the history it is computed from still has the row.
				testLake.mustRun(promisePipeline(testLake, table, promiseOn(table, dyn.OnViolation(dyn.ContractDrop))...))
				_, err := testLake.run(promisePipeline(testLake, table, promiseOn(table)...))
				wants(t, errorText(t, err, "a contract over a history that breaks it"), table, "NULL")
				testLake.mustRun(promisePipeline(testLake, ""))
				if got := snap(t, testLake, promiseTables); !fresh && !sameTables(got, before) {
					t.Fatalf("with no contract:%s\nwant:%s", showTables(got), showTables(before))
				}
				testLake.mustRun(promisePipeline(testLake, table, promiseOn(table, newDataOnly)...))
			})
		}
	}
}

// TestANewKeyReadsTheStoredRows: the same for declared keys, in every mode.
// What the check learned is there for the epochs after, also when the epoch
// failed once with its tables committed.
func TestANewKeyReadsTheStoredRows(t *testing.T) {
	smallRecompute(t)
	for _, mode := range []dyn.ContractMode{dyn.ContractFail, dyn.ContractDrop} {
		for _, retries := range []int{0, 1} {
			t.Run(fmt.Sprintf("%s_retries_%d", mode, retries), func(t *testing.T) {
				keyed := []dyn.TableOption{dyn.Contract(dyn.Column("id", dyn.Int)), dyn.ContractKeys("id"), dyn.OnViolation(mode)}
				testLake := newLake(t)
				testLake.drop(`{"id":1,"user":"a","amount":1}`, `{"id":1,"user":"b","amount":2}`)
				testLake.mustRun(promisePipeline(testLake, ""))
				before := snap(t, testLake, promiseTables)
				_, err := testLake.run(promisePipeline(testLake, "orders", keyed...))
				wants(t, errorText(t, err, "a new key over rows that share it"), "orders", "holds 2 rows")
				if got := snap(t, testLake, promiseTables); !sameTables(got, before) {
					t.Fatalf("the refused run left:%s\nwant:%s", showTables(got), showTables(before))
				}

				fine := newLake(t)
				fine.drop(`{"id":1,"user":"a","amount":1}`)
				fine.mustRun(promisePipeline(fine, ""))
				failed := false
				_, err = fine.run(promisePipeline(fine, "orders", keyed...), Retries(retries), withHook(func(_ string, at hookPoint, _ uint64) error {
					if failed || at != hookAfterTables {
						return nil
					}
					failed = true
					return errCrash
				}))
				if !failed || (err != nil) != (retries == 0) {
					t.Fatalf("failed %v, ended with %v", failed, err)
				}
				fine.drop(`{"id":2,"user":"a","amount":1}`)
				fine.mustRun(promisePipeline(fine, "orders", keyed...))
				fine.drop(`{"id":1,"user":"c","amount":1}`)
				_, err = fine.run(promisePipeline(fine, "orders", keyed...))
				wants(t, errorText(t, err, "a key that is there already"), "orders", "holds 2 rows")
			})
		}
	}
}

// TestANewFailContractNeedsTheHistory: with a source file gone, the run stops
// and changes nothing. With new_data_only it goes on over the new rows.
func TestANewFailContractNeedsTheHistory(t *testing.T) {
	testLake := newLake(t)
	build := func(options ...dyn.TableOption) *dyn.Pipeline {
		pipeline := dyn.NewPipeline("promise", dyn.Storage(testLake.storage))
		pipeline.StreamingTable("orders", pipeline.ReadFiles("raw", testLake.landing, dyn.JSON), options...)
		return pipeline
	}
	contract := []dyn.TableOption{dyn.Contract(dyn.Column("id", dyn.Int), dyn.Column("user", dyn.String), dyn.Column("amount", dyn.Int).NotNull())}
	testLake.drop(firstDay...)
	testLake.mustRun(build())
	before := snap(t, testLake, []string{"orders"})
	testLake.remove(1)
	testLake.drop(`{"id":3,"user":"c","amount":5}`)
	_, err := testLake.run(build(contract...))
	wants(t, errorText(t, err, "a recompute with no history"), "cannot replay its history", "new_data_only")
	if got := snap(t, testLake, []string{"orders"}); !sameTables(got, before) {
		t.Fatalf("the refused run left:%s\nwant:%s", showTables(got), showTables(before))
	}
	testLake.mustRun(build(with(contract, newDataOnly)...))
	before["orders"]["id=3:int user=c:string amount=5:int"] = 1
	if got := snap(t, testLake, []string{"orders"}); !sameTables(got, before) {
		t.Fatalf("with new data only:%s\nwant:%s", showTables(got), showTables(before))
	}
}

// TestAFailContractLetsABadRowLeave: the row that broke the promise is taken
// back in the epoch that brings the contract, so nothing breaks it.
func TestAFailContractLetsABadRowLeave(t *testing.T) {
	for _, table := range []string{"totals", "latest"} {
		t.Run(table, func(t *testing.T) {
			testLake := newLake(t)
			testLake.drop(firstDay...)
			testLake.mustRun(promisePipeline(testLake, ""))
			testLake.drop(`{"id":3,"user":"b","amount":5}`)
			testLake.mustRun(promisePipeline(testLake, table, promiseOn(table)...))
		})
	}
}

// TestAFailContractForNewDataOnly: the owner said that the stored rows stay
// as they are. A row that breaks the contract may stay, and may leave, and
// none may enter. The history of a key does not let a row leave: it writes
// the row again with its end, and that is a new row that breaks the contract.
func TestAFailContractForNewDataOnly(t *testing.T) {
	for _, table := range promiseTables {
		t.Run(table, func(t *testing.T) {
			testLake := newLake(t)
			testLake.drop(firstDay...)
			testLake.mustRun(promisePipeline(testLake, ""))
			options := promiseOn(table, dyn.RefreshPolicy(dyn.RefreshNewDataOnly))
			testLake.drop(`{"id":3,"user":"c","amount":1}`)
			testLake.mustRun(promisePipeline(testLake, table, options...))
			testLake.drop(`{"id":4,"user":"b","amount":5}`)
			if table != "history" {
				testLake.mustRun(promisePipeline(testLake, table, options...))
				testLake.drop(`{"id":5,"user":"d","amount":null}`)
			}
			_, err := testLake.run(promisePipeline(testLake, table, options...))
			wants(t, errorText(t, err, "a new row that breaks the contract"), table, "NULL")
		})
	}
}
