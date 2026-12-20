package engine

import (
	"maps"
	"testing"

	dyn "github.com/uhstray-io/stream"
	"github.com/uhstray-io/stream/internal/deltacopy"
	"github.com/uhstray-io/stream/plan"
	"github.com/uhstray-io/stream/source/delta"
)

// medallionCopied is the medallion pipeline with a Delta copy beside
// every table.
func medallionCopied(lake *lake) *dyn.Pipeline {
	copied := dyn.Property(plan.DeltaCopyProperty, "true")
	pipeline := dyn.NewPipeline("shop", dyn.Storage(lake.storage))
	pipeline.StreamingTable("bronze", pipeline.ReadFiles("raw", lake.landing, dyn.JSON), copied)
	pipeline.StreamingTable("silver_all", pipeline.ReadTable("bronze").Select("*"), copied)
	pipeline.StreamingTable("silver_cols", pipeline.ReadTable("bronze").Select("id", "user", "amount"), copied)
	pipeline.MaterializedView("gold", pipeline.ReadTable("silver_cols").GroupBy("user").Agg(dyn.Sum("amount").As("total")), copied)
	return pipeline
}

// copyRows reads the Delta copy beside a table with the Delta reader, as
// snap reads the table. A copy with no commit reads empty.
func copyRows(t *testing.T, lake *lake, name string) map[string]int64 {
	t.Helper()
	location := deltacopy.Beside(plan.TableLocation(lake.storage, name))
	status, err := deltacopy.Latest(t.Context(), location)
	if err != nil {
		t.Fatalf("the copy of %s: %v", name, err)
	}
	weights := map[string]int64{}
	if !status.Found {
		return weights
	}
	src, err := delta.New(name, location, nil)
	if err != nil {
		t.Fatal(err)
	}
	schema, err := src.Schema(t.Context())
	if err != nil {
		t.Fatalf("the schema of the copy of %s: %v", name, err)
	}
	latest, err := src.Latest(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}
	batch, err := src.Read(t.Context(), nil, latest)
	if err != nil {
		t.Fatalf("read the copy of %s: %v", name, err)
	}
	for _, change := range batch.Rows {
		weights[render(schema, change.Row)] += change.Weight
	}
	return weights
}

// checkCopiesBetween fails unless the copy of each table holds the rows
// of older or of newer: a copy is written after its table, so after a
// crash it may hold the table's rows before the epoch, but never a mix and
// never rows the table never had.
func checkCopiesBetween(t *testing.T, lake *lake, names []string, older, newer map[string]map[string]int64) {
	t.Helper()
	for _, name := range names {
		got := copyRows(t, lake, name)
		if !maps.Equal(got, older[name]) && !maps.Equal(got, newer[name]) {
			t.Fatalf("the Delta copy of %s holds\n %v\nwhich is neither\n %v\nnor\n %v", name, sorted(got), sorted(older[name]), sorted(newer[name]))
		}
	}
}

// The Delta copy of every table follows each update: new rows, a total
// that changes (a remove and an add in the copy), and a full refresh,
// which empties the copy in one Delta commit and writes it again from the
// later epochs. Its history stays, and the refreshed pipeline starts: the
// copy's last epoch is not ahead of the checkpoints.
func TestTheDeltaCopyFollowsEachUpdateAndAFullRefresh(t *testing.T) {
	testLake := newLake(t)
	check := func(when string) {
		t.Helper()
		for _, name := range medallionTables {
			tableRows, _ := testLake.rows(name)
			if got := copyRows(t, testLake, name); !maps.Equal(got, tableRows) {
				t.Fatalf("%s: the copy of %s holds\n %v\nwant\n %v", when, name, sorted(got), sorted(tableRows))
			}
		}
	}
	runOnce := func(opts ...PipelineOption) {
		t.Helper()
		engine := New(testOpts(testLake.ckpt)...)
		if err := engine.Add(medallionCopied(testLake), Triggered(), opts...); err != nil {
			t.Fatal(err)
		}
		if err := engine.Run(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	for _, day := range medallionDays {
		testLake.drop(day...)
		runOnce()
		check("after a day")
	}
	gold := deltacopy.Beside(plan.TableLocation(testLake.storage, "gold"))
	before, err := deltacopy.Latest(t.Context(), gold)
	if err != nil || !before.Found || before.DeltaVersion != 2 {
		t.Fatalf("the copy of gold after three days: %+v, %v; want Delta version 2", before, err)
	}
	runOnce(FullRefresh())
	check("after a full refresh")
	after, err := deltacopy.Latest(t.Context(), gold)
	if err != nil || after.DeltaVersion != before.DeltaVersion+2 || after.Epoch <= before.Epoch {
		t.Fatalf("the copy of gold after the refresh: %+v, %v; want a reset commit, then a commit of a later epoch", after, err)
	}
	testLake.drop(`{"id":8,"user":"d","amount":6}`)
	runOnce()
	check("after the day after the refresh")
}
