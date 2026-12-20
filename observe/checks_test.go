package observe

import (
	"testing"
	"time"

	"github.com/uhstray-io/stream/engine"
	"github.com/uhstray-io/stream/plan"
)

// gatedInfo is the test pipeline with a definition and a plan for bronze.
func gatedInfo() *PipelineInfo {
	pipeline := info()
	pipeline.Tables[0].Definition = "SELECT * FROM raw\nGATE amounts: range(amount, 0, 100) ERROR AT 1 THEN FAIL UPDATE"
	pipeline.Tables[0].Explain = &plan.Explain{Op: "Filter", Detail: "amount > 0", NodeID: 1}
	return pipeline
}

// The gates of an update are summed on the update and listed as a check
// run of the pipeline and of the table, and a checks-only run joins them.
func TestRecorderChecks(t *testing.T) {
	recorder := NewRecorder()
	recorder.now = func() time.Time { return at(60) }
	recorder.Register(gatedInfo(), "")
	recorder.Begin("shop", CauseNewData, "", false)
	handle := recorder.Handle
	handle(engine.Event{Time: at(0), Pipeline: "shop", Type: engine.EventRunStarted})
	handle(engine.Event{Time: at(10), Pipeline: "shop", Type: engine.EventEpochPlanned, Epoch: 1})
	handle(engine.Event{Time: at(12), Pipeline: "shop", Type: engine.EventEpochStarted, Epoch: 1, Attempt: 1})
	handle(engine.Event{Time: at(50), Pipeline: "shop", Type: engine.EventEpochCommitted, Epoch: 1,
		Tables: []engine.TableEvent{{Name: "bronze", Rows: 3, Version: 2, Committed: true, Gates: []engine.GateEvent{
			{Name: "amounts", Kind: "range", Passed: false, Failing: 1, Units: 3, Severity: "warn", Action: "log"},
			{Name: "ids", Kind: "unique", Passed: true, Units: 3},
		}}}})
	handle(engine.Event{Time: at(60), Pipeline: "shop", Type: engine.EventRunCompleted})

	update, ok := recorder.Update("shop", 1)
	if !ok || update.Checks == nil || *update.Checks != (CheckSummary{Passed: 1, Warn: 1, Worst: "warn"}) {
		t.Fatalf("update checks %+v", update.Checks)
	}
	if len(update.Flows[0].Gates) != 2 {
		t.Errorf("bronze gates %+v", update.Flows[0].Gates)
	}

	handle(engine.Event{Time: at(70), Pipeline: "shop", Type: engine.EventChecksRun, Actor: "tester",
		Tables: []engine.TableEvent{{Name: "bronze", Version: 2, RowsTotal: 3, Gates: []engine.GateEvent{
			{Name: "amounts", Kind: "range", Failing: 2, Units: 3, Severity: "critical", Action: "log"},
		}}}})
	recorder.now = func() time.Time { return at(70) }
	runs := recorder.Checks("shop", 0)
	if len(runs) != 2 || runs[0].Source != ChecksRerun || runs[0].Actor != "tester" || runs[0].Summary.Critical != 1 ||
		runs[1].Source != ChecksOfUpdate || runs[1].UpdateID != 1 {
		t.Fatalf("check runs %+v", runs)
	}
	if limited := recorder.Checks("shop", 1); len(limited) != 1 {
		t.Errorf("a limit of 1 gave %d runs", len(limited))
	}
	tableChecks := recorder.TableChecks("shop", "bronze", 10)
	if len(tableChecks) != 2 || tableChecks[0].Version != 2 || len(tableChecks[1].Gates) != 2 {
		t.Errorf("bronze checks %+v", tableChecks)
	}
	if none := recorder.TableChecks("shop", "gold", 10); len(none) != 0 {
		t.Errorf("gold checks %+v, want none", none)
	}
	// A checks-only run is not an update.
	if updates := recorder.Updates("shop", 0, 10); len(updates) != 1 {
		t.Errorf("%d updates, want 1", len(updates))
	}
}

// A failed update shows where it failed: the table, the operator, the
// table's compiled SQL and plan, and its gates.
func TestRecorderFailure(t *testing.T) {
	recorder := NewRecorder()
	recorder.now = func() time.Time { return at(60) }
	recorder.Register(gatedInfo(), "")
	recorder.Begin("shop", CauseNewData, "", false)
	handle := recorder.Handle
	handle(engine.Event{Time: at(0), Pipeline: "shop", Type: engine.EventRunStarted})
	handle(engine.Event{Time: at(10), Pipeline: "shop", Type: engine.EventEpochPlanned, Epoch: 3})
	handle(engine.Event{Time: at(12), Pipeline: "shop", Type: engine.EventEpochStarted, Epoch: 3, Attempt: 1})
	handle(engine.Event{Time: at(40), Pipeline: "shop", Type: engine.EventEpochFailed, Epoch: 3, Table: "bronze",
		Operator: "gate amounts", Error: "gate amounts failed", ErrorKind: engine.ErrorKindGate,
		Tables: []engine.TableEvent{{Name: "bronze", Gates: []engine.GateEvent{
			{Name: "amounts", Kind: "range", Failing: 3, Units: 3, Severity: "error", Action: "fail_update"},
		}}}})
	handle(engine.Event{Time: at(50), Pipeline: "shop", Type: engine.EventRunFailed, Error: "gate amounts failed",
		ErrorKind: engine.ErrorKindGate})

	update, ok := recorder.Update("shop", 1)
	if !ok || update.State != UpdateFailed {
		t.Fatalf("update %+v", update.Summary())
	}
	failure := update.Failure
	if failure == nil || failure.Table != "bronze" || failure.Operator != "gate amounts" ||
		failure.Location != "table bronze, operator gate amounts, epoch 3" || failure.ErrorKind != engine.ErrorKindGate ||
		failure.SQL == "" || failure.Plan == "" || len(failure.Gates) != 1 {
		t.Fatalf("failure %+v", failure)
	}
	if update.Checks == nil || update.Checks.Error != 1 {
		t.Errorf("update checks %+v, want one gate at error", update.Checks)
	}
	if summary := update.Summary(); summary.Failure != nil {
		t.Error("the summary of an update carries its failure")
	}
}
