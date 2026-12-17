package engine

import (
	"fmt"
	"slices"
	"strings"
	"testing"

	dyn "github.com/uhstray-io/stream"
	"github.com/uhstray-io/stream/inspect"
)

// previewed runs the preview of a pipeline and returns the rows of each
// table in it, as snap gives those of a lake.
func previewed(t *testing.T, pipeline *dyn.Pipeline, names []string) (*inspect.Report, map[string]map[string]int64) {
	t.Helper()
	built, err := pipeline.Plan()
	if err != nil {
		t.Fatal(err)
	}
	report, err := inspect.Preview(t.Context(), built, inspect.Options{Focus: -1, Budget: inspect.Budget{Sample: 1000}})
	if err != nil {
		t.Fatal(err)
	}
	tables := map[string]map[string]int64{}
	for _, step := range report.Steps {
		name, isTable := strings.CutPrefix(step.Label, "table ")
		if !isTable || !slices.Contains(names, name) {
			continue
		}
		tables[name] = map[string]int64{}
		for _, shown := range step.Sample.Rows {
			tables[name][renderSample(step.Columns, shown)] += shown.Weight
		}
	}
	return report, tables
}

// renderSample is render for a row of a preview.
func renderSample(columns []inspect.Column, shown inspect.Row) string {
	var parts []string
	for index, value := range shown.Values {
		if text := strings.Trim(string(value), `"`); text != "null" {
			parts = append(parts, fmt.Sprintf("%s=%s:%s", columns[index].Name, text, columns[index].Type))
		}
	}
	return strings.Join(parts, " ")
}

// TestAPreviewLetsInWhatARunDoes: for every kind of table, under a contract
// that drops and one that quarantines, the preview of a pipeline shows in
// each table the rows that a run stores in it.
func TestAPreviewLetsInWhatARunDoes(t *testing.T) {
	for _, admits := range append([]admission{{}}, admitModes...) {
		testLake := newLake(t)
		for _, day := range admitDays() {
			testLake.drop(day...)
		}
		names := slices.DeleteFunc(slices.Clone(admitTables), func(name string) bool { return strings.HasSuffix(name, "_quarantine") })
		report, got := previewed(t, admitPipeline(testLake, wholeBound, admits), names)
		for _, warning := range report.Warnings {
			if strings.Contains(warning, "contract") {
				t.Errorf("%v: the preview warns: %s", admits, warning)
			}
		}
		testLake.mustRun(admitPipeline(testLake, wholeBound, admits))
		if want := snap(t, testLake, names); !sameTables(got, want) {
			t.Errorf("%v: the preview has:%s\na run stores:%s", admits, showTables(got), showTables(want))
		}
	}
	for days := 1; days <= len(historyDays()); days++ {
		testLake := newLake(t)
		for _, day := range historyDays()[:days] {
			testLake.drop(day...)
		}
		_, got := previewed(t, historyPipeline(testLake, wholeBound, theContract), []string{"history", "places"})
		if want := historyWanted(t, days); !sameTables(got, want) {
			t.Errorf("%d days of history: the preview has:%s\nwant:%s", days, showTables(got), showTables(want))
		}
	}
}

// TestAPreviewWarnsOfAContractThatStopsARun: the preview still shows the
// rows. A run over the same rows is refused, with the same words.
func TestAPreviewWarnsOfAContractThatStopsARun(t *testing.T) {
	keyed := []dyn.TableOption{dyn.Contract(dyn.Column("user", dyn.String)), dyn.ContractKeys("user"), dyn.OnViolation(dyn.ContractDrop)}
	for _, table := range append(slices.Clone(promiseTables), "keys") {
		testLake := newLake(t)
		testLake.drop(append(slices.Clone(firstDay), `{"id":3,"user":"a","amount":1}`)...)
		name, options := table, promiseOn(table)
		if table == "keys" {
			name, options = "orders", keyed
		}
		report, tables := previewed(t, promisePipeline(testLake, name, options...), promiseTables)
		_, err := testLake.run(promisePipeline(testLake, name, options...))
		refusal := errorText(t, err, "a run that breaks its contract")
		warned := slices.ContainsFunc(report.Warnings, func(warning string) bool {
			_, reason, found := strings.Cut(warning, fmt.Sprintf("the contract of table %s is broken: ", name))
			return found && strings.Contains(refusal, reason)
		})
		if !warned || len(tables[name]) == 0 {
			t.Errorf("%s: the preview warns %q and shows %v; the run ends with %q", table, report.Warnings, tables[name], refusal)
		}
	}
}
