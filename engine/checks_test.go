package engine

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	dyn "github.com/uhstray-io/stream"
	"github.com/uhstray-io/stream/internal/dataflow"
)

// amountLines returns JSON lines of rows with the given amounts, numbered from
// first.
func amountLines(first int, values ...int) []string {
	lines := make([]string, len(values))
	for i, value := range values {
		lines[i] = fmt.Sprintf(`{"id":%d,"amount":%d}`, first+i, value)
	}
	return lines
}

// repeat returns count copies of value.
func repeat(value, count int) []int {
	values := make([]int, count)
	for i := range values {
		values[i] = value
	}
	return values
}

// rangeGated is one streaming table with a graded range gate.
func rangeGated(lake *lake, options ...dyn.GateOption) *dyn.Pipeline {
	pipeline := dyn.NewPipeline("shop", dyn.Storage(lake.storage))
	pipeline.StreamingTable("orders", pipeline.ReadFiles("raw", lake.landing, dyn.JSON).Select("id", "amount"),
		dyn.Gate("amounts", "range(amount, 0, 100)", options...))
	return pipeline
}

// onlyGate returns the one gate event of a table in the last commit.
func onlyGate(t *testing.T, lake *lake, table string) GateEvent {
	t.Helper()
	gates := gateEvents(lastCommit(t, lake.ckpt, "shop"), table)
	if len(gates) != 1 {
		t.Fatalf("gates of %s: %+v, want one", table, gates)
	}
	return gates[0]
}

// TestRangeLevels proves the graded levels of a range gate: a few rows
// out of range warn, more quarantine the new ones, and most refuse the
// update. Each level is judged on the whole table.
func TestRangeLevels(t *testing.T) {
	lake := newLake(t)
	build := func() *dyn.Pipeline {
		return rangeGated(lake, dyn.WarnAt(1), dyn.ErrorAt(0.2).Then(dyn.QuarantineRows),
			dyn.CriticalAt(0.6).Then(dyn.FailUpdate))
	}

	// 1 of 10 rows is out of range: a warning, and the row stays.
	lake.drop(amountLines(1, 5, 6, 7, 8, 9, 10, 11, 12, 13, 500)...)
	lake.mustRun(build())
	gate := onlyGate(t, lake, "orders")
	if gate.Severity != "warn" || gate.Action != "log" || gate.Failing != 1 || gate.Units != 10 || gate.Passed {
		t.Fatalf("first update: %+v", gate)
	}
	if rows, _ := lake.rows("orders"); len(rows) != 10 {
		t.Fatalf("orders hold %d rows, want 10", len(rows))
	}

	// 4 more of 5 are out: 5 of 15 is a third, an error, so the 4 new
	// rows are kept out and written to the quarantine table.
	lake.drop(amountLines(11, 1, -1, 200, 300, 400)...)
	lake.mustRun(build())
	gate = onlyGate(t, lake, "orders")
	if gate.Severity != "error" || gate.Action != "quarantine" || gate.Quarantined != 4 {
		t.Fatalf("second update: %+v", gate)
	}
	if rows, _ := lake.rows("orders"); len(rows) != 11 {
		t.Fatalf("orders hold %d rows, want 11", len(rows))
	}
	held := quarantineRows(t, lake, "orders")
	if len(held) != 4 {
		t.Fatalf("quarantine holds %v, want the 4 rows out of range", held)
	}
	for text := range held {
		if !strings.HasPrefix(text, "_rules=amounts:string") {
			t.Fatalf("quarantined row %q does not name the gate", text)
		}
	}

	// 20 more out of range: 21 of 31 is critical, and the update is
	// refused with the table as it was.
	lake.drop(amountLines(100, repeat(1000, 20)...)...)
	_, err := lake.run(build())
	var gateErr *dataflow.GateError
	if !errors.As(err, &gateErr) || gateErr.Gate != "amounts" || gateErr.Severity != dataflow.SeverityCritical {
		t.Fatalf("third update: %v, want the gate to refuse it at critical", err)
	}
	if rows, _ := lake.rows("orders"); len(rows) != 11 {
		t.Fatalf("orders hold %d rows after the refusal, want 11", len(rows))
	}
	refused := gateEvents(lastFailure(t, lake.ckpt, "shop"), "orders")
	if len(refused) != 1 || refused[0].Severity != "critical" || refused[0].Failing != 21 || refused[0].Units != 31 {
		t.Fatalf("refused gate: %+v", refused)
	}
}

// TestRangeOpenSideAndNulls proves a NULL bound leaves that side open and
// a NULL value breaks nothing.
func TestRangeOpenSideAndNulls(t *testing.T) {
	lake := newLake(t)
	pipeline := dyn.NewPipeline("shop", dyn.Storage(lake.storage))
	pipeline.StreamingTable("orders", pipeline.ReadFiles("raw", lake.landing, dyn.JSON).Select("id", "amount"),
		dyn.Gate("positive", "range(amount, 0, NULL)"))
	lake.drop(`{"id":1,"amount":5}`, `{"id":2,"amount":-5}`, `{"id":3,"amount":99999}`, `{"id":4}`)
	lake.mustRun(pipeline)
	gate := onlyGate(t, lake, "orders")
	if gate.Failing != 1 || gate.Units != 4 || gate.Severity != "warn" {
		t.Fatalf("gate %+v, want one row below 0", gate)
	}
}

// TestOutliersQuarantine proves outliers_iqr finds a value far from the
// middle and keeps it out of the table.
func TestOutliersQuarantine(t *testing.T) {
	lake := newLake(t)
	build := func() *dyn.Pipeline {
		pipeline := dyn.NewPipeline("shop", dyn.Storage(lake.storage))
		pipeline.StreamingTable("orders", pipeline.ReadFiles("raw", lake.landing, dyn.JSON).Select("id", "amount"),
			dyn.Gate("spikes", "outliers_iqr(amount, 3)", dyn.WarnAt(1).Then(dyn.QuarantineRows)))
		return pipeline
	}
	lake.drop(amountLines(1, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19)...)
	lake.mustRun(build())
	if gate := onlyGate(t, lake, "orders"); !gate.Passed || gate.Units != 10 {
		t.Fatalf("first update: %+v, want no outlier", gate)
	}
	lake.drop(amountLines(11, 12, 5000)...)
	lake.mustRun(build())
	gate := onlyGate(t, lake, "orders")
	if gate.Severity != "warn" || gate.Quarantined != 1 || !strings.Contains(gate.Detail, "outliers") {
		t.Fatalf("second update: %+v", gate)
	}
	rows, _ := lake.rows("orders")
	if len(rows) != 11 {
		t.Fatalf("orders hold %d rows, want 11 without the outlier", len(rows))
	}
	for text := range quarantineRows(t, lake, "orders") {
		if !strings.Contains(text, "amount=5000") {
			t.Fatalf("quarantined %q, want the outlier", text)
		}
	}
}

// TestSchemaMatches proves schema_matches compares the stored columns with
// a list, in order and with their types.
func TestSchemaMatches(t *testing.T) {
	for _, testCase := range []struct {
		name, columns, detail string
	}{
		{"matches", "id BIGINT, amount BIGINT", ""},
		{"wrong type", "id BIGINT, amount STRING", "column amount is"},
		{"missing", "id BIGINT, amount BIGINT, note STRING", "column note is missing"},
		{"extra", "id BIGINT", "column amount is not declared"},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			lake := newLake(t)
			pipeline := dyn.NewPipeline("shop", dyn.Storage(lake.storage))
			pipeline.StreamingTable("orders", pipeline.ReadFiles("raw", lake.landing, dyn.JSON).Select("id", "amount"),
				dyn.Gate("shape", fmt.Sprintf("schema_matches('%s')", testCase.columns), dyn.FailUpdate))
			lake.drop(amountLines(1, 5)...)
			_, err := lake.run(pipeline)
			if testCase.detail == "" {
				if err != nil {
					t.Fatal(err)
				}
				if gate := onlyGate(t, lake, "orders"); !gate.Passed {
					t.Fatalf("gate %+v, want it passed", gate)
				}
				return
			}
			var gateErr *dataflow.GateError
			if !errors.As(err, &gateErr) || !strings.Contains(gateErr.Detail, testCase.detail) {
				t.Fatalf("run: %v, want a refusal naming %q", err, testCase.detail)
			}
		})
	}
}

// reconciled is bronze and silver, where silver keeps positive amounts and
// reconciles its total with bronze's after each commit.
func reconciled(lake *lake, other string, options ...dyn.GateOption) *dyn.Pipeline {
	pipeline := dyn.NewPipeline("shop", dyn.Storage(lake.storage))
	pipeline.StreamingTable("bronze", pipeline.ReadFiles("raw", lake.landing, dyn.JSON).Select("id", "amount"))
	pipeline.StreamingTable("silver", pipeline.ReadTable("bronze").Where("amount > 0"),
		dyn.Gate("totals", "reconcile(sum(amount), "+other+", sum(amount), tolerance => 0.01)", options...))
	return pipeline
}

// TestReconcile proves reconcile compares the committed totals of two
// tables after the update commits, and never stops it.
func TestReconcile(t *testing.T) {
	lake := newLake(t)
	build := func() *dyn.Pipeline { return reconciled(lake, "bronze", dyn.NonBlocking(), dyn.ErrorAt(1)) }
	lake.drop(amountLines(1, 100, 200, 300)...)
	lake.mustRun(build())
	gate := onlyGate(t, lake, "silver")
	if !gate.Passed || gate.Blocking || !strings.Contains(gate.Detail, "sum(amount) is 600 here and 600 in bronze") {
		t.Fatalf("first update: %+v", gate)
	}
	// 1001 in bronze against 1000 in silver is within 1%.
	lake.drop(amountLines(10, 400, 1)...)
	lake.drop(amountLines(20, -1)...)
	lake.mustRun(build())
	if gate = onlyGate(t, lake, "silver"); !gate.Passed {
		t.Fatalf("second update: %+v, want within the tolerance", gate)
	}
	// 900 in bronze against 1001 in silver is not.
	lake.drop(amountLines(30, -100)...)
	lake.mustRun(build())
	if gate = onlyGate(t, lake, "silver"); gate.Severity != "error" || gate.Passed || !strings.Contains(gate.Detail, "apart") {
		t.Fatalf("third update: %+v, want an error", gate)
	}
}

// TestReconcileWithAMissingTable proves a reconcile that cannot read the
// other table reports why, after its retries, and the update commits.
func TestReconcileWithAMissingTable(t *testing.T) {
	lake := newLake(t)
	lake.drop(amountLines(1, 100)...)
	lake.mustRun(reconciled(lake, "nowhere", dyn.NonBlocking(), dyn.ErrorAt(1), dyn.Retries(1)))
	gate := onlyGate(t, lake, "silver")
	if gate.Error == "" || !strings.Contains(gate.Error, "nowhere") || gate.Passed || gate.Severity != "" {
		t.Fatalf("gate %+v, want it not measured", gate)
	}
}

// TestPausePipelineGate proves a pause level commits the epoch and then
// plans no other until the pipeline is resumed.
func TestPausePipelineGate(t *testing.T) {
	lake := newLake(t)
	pipeline := dyn.NewPipeline("shop", dyn.Storage(lake.storage))
	pipeline.StreamingTable("orders", pipeline.ReadFiles("raw", lake.landing, dyn.JSON).Select("id", "amount"),
		dyn.Gate("small", "row_count() <= 2", dyn.ErrorAt(1).Then(dyn.PausePipeline)))
	engine := New(testOpts(lake.ckpt)...)
	if err := engine.Add(pipeline, Triggered()); err != nil {
		t.Fatal(err)
	}
	defer engine.Stop(t.Context())
	lake.drop(amountLines(1, 1, 2, 3)...)
	if _, err := engine.RunPipeline(t.Context(), "shop", RunOptions{}); err != nil {
		t.Fatal(err)
	}
	if rows, _ := lake.rows("orders"); len(rows) != 3 {
		t.Fatalf("orders hold %d rows, want the 3 the paused epoch committed", len(rows))
	}
	if reason := engine.GatePaused("shop"); !strings.Contains(reason, "gate small") {
		t.Fatalf("paused for %q, want the gate named", reason)
	}
	lake.drop(amountLines(10, 4)...)
	if _, err := engine.RunPipeline(t.Context(), "shop", RunOptions{}); err != nil {
		t.Fatal(err)
	}
	if rows, _ := lake.rows("orders"); len(rows) != 3 {
		t.Fatalf("orders hold %d rows while paused, want 3", len(rows))
	}
	if err := engine.ResumeGates(t.Context(), "shop"); err != nil {
		t.Fatal(err)
	}
	if _, err := engine.RunPipeline(t.Context(), "shop", RunOptions{}); err != nil {
		t.Fatal(err)
	}
	if rows, _ := lake.rows("orders"); len(rows) != 4 {
		t.Fatalf("orders hold %d rows after the resume, want 4", len(rows))
	}
	events, err := ReadEvents(t.Context(), lake.ckpt, "shop")
	if err != nil {
		t.Fatal(err)
	}
	paused := 0
	for _, event := range events {
		if event.Type == EventGatePaused {
			paused++
		}
	}
	if paused != 2 {
		t.Fatalf("%d gate_paused events, want one per epoch that broke the gate", paused)
	}
}

// TestCheckPipelineMeasuresTheStoredTables proves a checks-only run
// measures the gates over the stored tables, with a rule changed since
// the tables were written, and recomputes nothing.
func TestCheckPipelineMeasuresTheStoredTables(t *testing.T) {
	lake := newLake(t)
	lake.drop(amountLines(1, 5, 50, 500)...)
	lake.mustRun(rangeGated(lake, dyn.WarnAt(1)))
	before := lastCommit(t, lake.ckpt, "shop")

	// A stricter rule, checked without running.
	stricter := dyn.NewPipeline("shop", dyn.Storage(lake.storage))
	stricter.StreamingTable("orders", stricter.ReadFiles("raw", lake.landing, dyn.JSON).Select("id", "amount"),
		dyn.Gate("amounts", "range(amount, 0, 10)", dyn.WarnAt(1), dyn.ErrorAt(0.5)),
		dyn.Gate("one_per_id", "unique(id)", dyn.FailUpdate))
	engine := New(testOpts(lake.ckpt)...)
	if err := engine.Add(stricter, Triggered()); err != nil {
		t.Fatal(err)
	}
	defer engine.Stop(t.Context())
	checks, err := engine.CheckPipeline(t.Context(), "shop", CheckOptions{Actor: "tester"})
	if err != nil {
		t.Fatal(err)
	}
	if len(checks.Tables) != 1 || checks.Tables[0].Version != before.Tables[0].Version || checks.Tables[0].RowsTotal != 3 {
		t.Fatalf("checked %+v, want orders at version %d with 3 rows", checks.Tables, before.Tables[0].Version)
	}
	gates := checks.Tables[0].Gates
	if len(gates) != 2 || gates[0].Name != "amounts" || gates[0].Severity != "error" || gates[0].Failing != 2 ||
		gates[1].Name != "one_per_id" || !gates[1].Passed {
		t.Fatalf("gates %+v", gates)
	}
	if failed := checks.Failed(dataflow.SeverityError); len(failed) != 1 {
		t.Fatalf("failed at error: %+v", failed)
	}
	events, err := ReadEvents(t.Context(), lake.ckpt, "shop")
	if err != nil {
		t.Fatal(err)
	}
	last := events[len(events)-1]
	if last.Type != EventChecksRun || last.Actor != "tester" || len(last.Tables) != 1 {
		t.Fatalf("last event %+v, want the checks run", last)
	}
	if after := lastCommit(t, lake.ckpt, "shop"); after.Epoch != before.Epoch {
		t.Fatalf("the check committed epoch %d", after.Epoch)
	}
}

// TestGateGradingIsBound proves the mistakes in a grading are found when
// the pipeline is planned.
func TestGateGradingIsBound(t *testing.T) {
	for _, testCase := range []struct {
		name, rule string
		options    []dyn.GateOption
		kind       string
		want       string
	}{
		{"reconcile must not block", "reconcile(sum(amount), other, sum(amount))", nil, "", "NON BLOCKING"},
		{"no failing a non blocking gate", "unique(id)", []dyn.GateOption{dyn.NonBlocking(), dyn.FailUpdate}, "", "cannot FAIL UPDATE"},
		{"quarantine needs rows", "unique(id)", []dyn.GateOption{dyn.QuarantineRows}, "", "cannot QUARANTINE"},
		{"quarantine needs a streaming table", "range(amount, 0, 1)", []dyn.GateOption{dyn.QuarantineRows}, "view", "streaming table"},
		{"retries read something", "unique(id)", []dyn.GateOption{dyn.Retries(2)}, "", "RETRIES"},
		{"levels in order", "unique(id)", []dyn.GateOption{dyn.ErrorAt(1), dyn.WarnAt(1)}, "", "in the order"},
		{"whole counts", "unique(id)", []dyn.GateOption{dyn.WarnAt(2.5)}, "", "count must be"},
		{"pass or fail", "row_count() >= 1", []dyn.GateOption{dyn.WarnAt(0.5)}, "", "only threshold is AT 1"},
		{"range bounds are constants", "range(amount, id, 10)", nil, "", "not a constant"},
		{"outliers of numbers", "outliers_iqr(note)", nil, "", "needs a number"},
		{"schema of a contract", "schema_matches(contract)", nil, "", "needs a CONTRACT"},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			lake := newLake(t)
			pipeline := dyn.NewPipeline("shop", dyn.Storage(lake.storage))
			input := pipeline.ReadFiles("raw", lake.landing, dyn.JSON).Select("id", "amount", "note")
			gate := dyn.Gate("rule", testCase.rule, testCase.options...)
			if testCase.kind == "view" {
				pipeline.MaterializedView("orders", input, gate)
			} else {
				pipeline.StreamingTable("orders", input, gate)
			}
			lake.drop(`{"id":1,"amount":5,"note":"a"}`)
			_, err := lake.run(pipeline)
			if err == nil || !strings.Contains(err.Error(), testCase.want) {
				t.Fatalf("run: %v, want %q", err, testCase.want)
			}
		})
	}
}

// TestFailureSaysWhere proves a failed epoch names the table and the
// operator that failed, for a failure inside an operator and for a gate.
func TestFailureSaysWhere(t *testing.T) {
	lake := newLake(t)
	totals := dyn.NewPipeline("shop", dyn.Storage(lake.storage))
	changes := totals.ReadFiles("raw", lake.landing, dyn.JSON)
	totals.MaterializedView("totals", changes.GroupBy("team").Agg(dyn.Sum("amount").As("total")))
	lake.drop(`{"team":"a","amount":9000000000000000000}`, `{"team":"a","amount":9000000000000000000}`)
	if _, err := lake.run(totals); !errors.Is(err, dataflow.ErrOverflow) {
		t.Fatalf("the run gave %v, want an overflow", err)
	}
	failed := lastEvent(t, lake, EventEpochFailed)
	if failed.Table != "totals" || !strings.Contains(strings.ToLower(failed.Operator), "aggregate") {
		t.Errorf("the failure is at table %q operator %q, want the aggregate of totals", failed.Table, failed.Operator)
	}

	gated := newLake(t)
	gated.drop(amountLines(1, 5, 500)...)
	if _, err := gated.run(rangeGated(gated, dyn.FailUpdate)); err == nil {
		t.Fatal("the gate did not fail the update")
	}
	failed = lastEvent(t, gated, EventEpochFailed)
	if failed.Table != "orders" || failed.Operator != "gate amounts" {
		t.Errorf("the failure is at table %q operator %q, want gate amounts of orders", failed.Table, failed.Operator)
	}
}

// lastEvent returns the last event of a type in the shop pipeline's log.
func lastEvent(t *testing.T, lake *lake, kind EventType) Event {
	t.Helper()
	events, err := ReadEvents(t.Context(), lake.ckpt, "shop")
	if err != nil {
		t.Fatal(err)
	}
	for i := len(events) - 1; i >= 0; i-- {
		if events[i].Type == kind {
			return events[i]
		}
	}
	t.Fatalf("no %s event in %d events", kind, len(events))
	return Event{}
}
