package engine

import (
	"fmt"
	"testing"

	dyn "github.com/uhstray-io/stream"
	"github.com/uhstray-io/stream/source/files"
)

// An AUTO CDC HISTORY table writes a row again when the version after it
// becomes known, and an event that comes late splits a version in two. Under
// a contract ON VIOLATION DROP it holds the versions that keep the contract,
// each with the start and the end it has in the whole history.

// What leaves the versions with no city out of historyPipeline.
type leavesOut uint8

const (
	nothing leavesOut = iota
	theContract
	aView // which is what the contract has to come to
)

// historyPipeline keeps the history of every user.
func historyPipeline(testLake *lake, bound int64, by leavesOut) *dyn.Pipeline {
	pipeline := dyn.NewPipeline("history", dyn.Storage(testLake.storage))
	pipeline.StreamingTable("landed", pipeline.FromSource(files.Rows("raw", testLake.landing, files.JSON, files.MemoryBound(bound))))
	options := []dyn.TableOption{dyn.Keys("user"), dyn.SequenceBy("at"), dyn.SCD2(), dyn.DeleteWhen("gone")}
	if by == theContract {
		options = append(options, dyn.Contract(dyn.Column("user", dyn.String), dyn.Column("city", dyn.String).NotNull()), dyn.OnViolation(dyn.ContractDrop))
	}
	pipeline.AutoCDC("history", pipeline.ReadTable("landed"), options...)
	kept := pipeline.ReadTable("history")
	if by == aView {
		pipeline.MaterializedView("kept", kept.Where("city IS NOT NULL"))
		kept = pipeline.ReadTable("kept")
	}
	pipeline.MaterializedView("places", kept.GroupBy("city").Agg(dyn.Count().As("n")))
	return pipeline
}

func moved(user string, at int, city string) string {
	if city != "null" {
		city = fmt.Sprintf("%q", city)
	}
	return fmt.Sprintf(`{"user":%q,"at":%d,"city":%s,"gone":false}`, user, at, city)
}

func left(user string, at int) string {
	return fmt.Sprintf(`{"user":%q,"at":%d,"city":null,"gone":true}`, user, at)
}

func historyDays() [][]string {
	return [][]string{
		{moved("a", 10, "rome"), moved("b", 10, "null"), moved("c", 10, "bern")},
		// A version ends in one with no city, and one with no city ends.
		{moved("a", 20, "null"), moved("b", 20, "oslo"), left("c", 20)},
		// Late: in a version that is dropped, in one that is kept, and with
		// no city in one that is kept.
		{moved("a", 25, "bern"), moved("b", 15, "rome"), moved("b", 5, "bern"), moved("a", 15, "null")},
		// A user comes back, one leaves while it has no city, and two events
		// of a day are out of order.
		{moved("c", 30, "null"), moved("a", 40, "null"), left("a", 50), moved("d", 60, "oslo"), moved("d", 55, "null")},
		{moved("c", 12, "null"), moved("a", 45, "rome"), moved("d", 58, "rome")},
	}
}

// historyWanted is what a clean run with a view in place of the contract
// holds after the first days.
func historyWanted(t *testing.T, days int) map[string]map[string]int64 {
	t.Helper()
	clean := newLake(t)
	for _, day := range historyDays()[:days] {
		clean.drop(day...)
	}
	clean.mustRun(historyPipeline(clean, wholeBound, aView))
	got := snap(t, clean, []string{"kept", "places"})
	return map[string]map[string]int64{"history": got["kept"], "places": got["places"]}
}

func checkHistory(t *testing.T, testLake *lake, what string, days int) {
	t.Helper()
	got, want := snap(t, testLake, []string{"history", "places"}), historyWanted(t, days)
	if !sameTables(got, want) {
		t.Fatalf("%s:%s\nwant:%s", what, showTables(got), showTables(want))
	}
	if days > 1 && len(got["history"]) == 0 {
		t.Fatalf("%s: the history is empty, so this shows nothing", what)
	}
}

// TestAHistoryDropsTheVersionsThatBreakItsContract: in one run, day by day,
// with a failed epoch that is tried again, and with the contract coming to a
// history that is stored.
func TestAHistoryDropsTheVersionsThatBreakItsContract(t *testing.T) {
	smallRecompute(t)
	days := historyDays()
	for _, bound := range admitBounds {
		t.Run(fmt.Sprintf("rebuilt_%d", bound), func(t *testing.T) {
			testLake := newLake(t)
			for _, day := range days {
				testLake.drop(day...)
			}
			testLake.mustRun(historyPipeline(testLake, bound, theContract))
			checkHistory(t, testLake, "in one run", len(days))
		})
		for _, point := range []hookPoint{hookAfterExec, hookAfterTables, hookAfterCommit} {
			for _, retries := range []int{0, 1} {
				for first := range days { // the day the contract comes
					t.Run(fmt.Sprintf("%d_%s_retries_%d_from_day_%d", bound, point, retries, first+1), func(t *testing.T) {
						testLake := newLake(t)
						for index, day := range days {
							testLake.drop(day...)
							if index < first {
								testLake.mustRun(historyPipeline(testLake, bound, nothing))
								continue
							}
							failed := false
							_, err := testLake.run(historyPipeline(testLake, bound, theContract), Retries(retries), withHook(func(_ string, at hookPoint, _ uint64) error {
								if failed || at != point {
									return nil
								}
								failed = true
								return errCrash
							}))
							if !failed || (err != nil) != (retries == 0) {
								t.Fatalf("day %d: failed %v, ended with %v", index+1, failed, err)
							}
							if retries == 0 {
								testLake.mustRun(historyPipeline(testLake, bound, theContract))
							}
							checkHistory(t, testLake, fmt.Sprintf("after day %d", index+1), index+1)
						}
					})
				}
			}
		}
	}
}

// TestAHistoryCannotQuarantine: the rows a history stores are not those it
// reads, so it has no quarantine table for them. The pipeline does not start.
func TestAHistoryCannotQuarantine(t *testing.T) {
	testLake := newLake(t)
	testLake.drop(historyDays()[0]...)
	pipeline := dyn.NewPipeline("history", dyn.Storage(testLake.storage))
	pipeline.AutoCDC("history", pipeline.ReadFiles("raw", testLake.landing, dyn.JSON), dyn.Keys("user"), dyn.SequenceBy("at"), dyn.SCD2(),
		dyn.Contract(dyn.Column("city", dyn.String).NotNull()), dyn.OnViolation(dyn.ContractQuarantine))
	_, err := testLake.run(pipeline)
	wants(t, errorText(t, err, "a history that quarantines"), "history", "QUARANTINE")
	if rows, _ := testLake.rows("history"); len(rows) != 0 {
		t.Errorf("the refused pipeline stored %v", rows)
	}
}
