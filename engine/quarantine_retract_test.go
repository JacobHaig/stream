package engine

import (
	"fmt"
	"testing"

	dyn "github.com/uhstray-io/stream"
	"github.com/uhstray-io/stream/source/files"
)

// The rows of a view come and go as its groups change. A row that a rule
// held back and that the view then takes back is no longer held back.

// retractRules are the two ways to hold back a total that is NULL.
var retractRules = map[string][]dyn.TableOption{
	"expectation": {dyn.Expect("has_total", "total IS NOT NULL", dyn.Quarantine)},
	"contract":    {dyn.Contract(dyn.Column("total", dyn.Int).NotNull()), dyn.OnViolation(dyn.ContractQuarantine)},
}

func retractPipeline(testLake *lake, bound int64, options ...dyn.TableOption) *dyn.Pipeline {
	pipeline := dyn.NewPipeline("retract", dyn.Storage(testLake.storage))
	pipeline.StreamingTable("landed", pipeline.FromSource(files.Rows("raw", testLake.landing, files.JSON, files.MemoryBound(bound))))
	pipeline.MaterializedView("totals", pipeline.ReadTable("landed").GroupBy("user").Agg(dyn.Sum("amount").As("total")), options...)
	pipeline.MaterializedView("users", pipeline.ReadTable("totals").GroupBy().Agg(dyn.Count().As("n")))
	return pipeline
}

var retractTables = []string{"totals", "totals_quarantine", "users"}

// retractDays: b is held back and then released; c comes and stays; d is
// held back and released within a day; nothing about c changes on the last.
func retractDays() [][]string {
	return [][]string{
		{`{"user":"a","amount":1}`, `{"user":"b","amount":null}`},
		{`{"user":"b","amount":2}`, `{"user":"c","amount":null}`},
		{`{"user":"d","amount":null}`, `{"user":"d","amount":4}`, `{"user":"a","amount":1}`},
	}
}

func retractRebuilt(t *testing.T, days int, options []dyn.TableOption) map[string]map[string]int64 {
	t.Helper()
	clean := newLake(t)
	for _, day := range retractDays()[:days] {
		clean.drop(day...)
	}
	clean.mustRun(retractPipeline(clean, wholeBound, options...))
	return snap(t, clean, retractTables)
}

// TestAWithdrawnRowLeavesTheQuarantine: epoch after epoch, the quarantine
// table holds what a clean rebuild holds.
func TestAWithdrawnRowLeavesTheQuarantine(t *testing.T) {
	for name, options := range retractRules {
		for _, bound := range admitBounds {
			t.Run(fmt.Sprintf("%s_%d", name, bound), func(t *testing.T) {
				testLake := newLake(t)
				for index, day := range retractDays() {
					testLake.drop(day...)
					testLake.mustRun(retractPipeline(testLake, bound, options...))
					want := retractRebuilt(t, index+1, options)
					if got := snap(t, testLake, retractTables); !sameTables(got, want) {
						t.Fatalf("after day %d:%s\na clean rebuild:%s", index+1, showTables(got), showTables(want))
					}
				}
			})
		}
	}
}

// TestWithdrawnRowCrashMatrix crashes the epoch in which the view takes a
// held row back at each of its writes.
func TestWithdrawnRowCrashMatrix(t *testing.T) {
	for name, options := range retractRules {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			runCrashMatrix(t, acidCase{
				name:   "withdrawn",
				def:    func(testLake *lake, _ int) *dyn.Pipeline { return retractPipeline(testLake, wholeBound, options...) },
				tables: retractTables,
				days:   retractDays(),
			})
		})
	}
}

// TestAWithdrawnRowInTheEvents: the rows that leave are not counted as held
// back, nor as rows that failed the rule.
func TestAWithdrawnRowInTheEvents(t *testing.T) {
	for _, bound := range admitBounds {
		testLake := newLake(t)
		for index, day := range retractDays() {
			testLake.drop(day...)
			testLake.mustRun(retractPipeline(testLake, bound, retractRules["expectation"]...))
			want := []int64{1, 1, 0}[index]
			for _, event := range lastCommit(t, testLake.ckpt, "retract").Tables {
				if event.Name != "totals" {
					continue
				}
				if rule := event.Expectations[0]; event.Quarantined != want || rule.Quarantined != want || rule.Failed != want {
					t.Errorf("bound %d, day %d: %d rows held back, by the rule %+v, want %d", bound, index+1, event.Quarantined, rule, want)
				}
			}
		}
	}
}
