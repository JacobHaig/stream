package engine

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"strings"
	"testing"

	dyn "github.com/uhstray-io/stream"
	"github.com/uhstray-io/stream/internal/dataflow"
	"github.com/uhstray-io/stream/plan"
	"github.com/uhstray-io/stream/storage"
)

// gated is a two-table pipeline: bronze reads the landing folder and
// quarantines rows with no user; silver reads bronze and gates on the
// uniqueness of id.
func gated(lake *lake) *dyn.Pipeline {
	pipeline := dyn.NewPipeline("shop", dyn.Storage(lake.storage))
	pipeline.StreamingTable("bronze", pipeline.ReadFiles("raw", lake.landing, dyn.JSON),
		dyn.Expect("has_user", "user IS NOT NULL", dyn.Quarantine))
	pipeline.StreamingTable("silver", pipeline.ReadTable("bronze").Select("id", "user", "amount"),
		dyn.Gate("one_per_id", "unique(id)", dyn.Fail))
	return pipeline
}

// quarantineRows reads a table's quarantine table.
func quarantineRows(t *testing.T, lake *lake, name string) map[string]int64 {
	t.Helper()
	rows, _ := readRows(t, quarantineLocation(plan.TableLocation(lake.storage, name)))
	return rows
}

// gateEvents returns the gate results of a table in an event.
func gateEvents(event Event, name string) []GateEvent {
	for _, tableEvent := range event.Tables {
		if tableEvent.Name == name {
			return tableEvent.Gates
		}
	}
	return nil
}

func lastFailure(t *testing.T, ckpt, pipeline string) Event {
	t.Helper()
	evs, err := ReadEvents(t.Context(), ckpt, pipeline)
	if err != nil {
		t.Fatal(err)
	}
	for i := len(evs) - 1; i >= 0; i-- {
		if evs[i].Type == EventEpochFailed {
			return evs[i]
		}
	}
	t.Fatal("no failed epoch")
	return Event{}
}

// TestQuarantineKeepsRowsAndCommitsWithTheEpoch covers success criterion 4:
// the quarantine table holds exactly the violating rows, with their rule
// names and epoch.
func TestQuarantineKeepsRowsAndCommitsWithTheEpoch(t *testing.T) {
	lake := newLake(t)
	lake.drop(`{"id":1,"user":"a","amount":10}`, `{"id":2,"amount":3}`, `{"id":3,"user":"c","amount":4}`)
	lake.mustRun(gated(lake))

	bronze, _ := lake.rows("bronze")
	if want := map[string]int64{
		"id=1:int user=a:string amount=10:int": 1,
		"id=3:int user=c:string amount=4:int":  1,
	}; !maps.Equal(bronze, want) {
		t.Fatalf("bronze %v, want %v", bronze, want)
	}
	held := quarantineRows(t, lake, "bronze")
	if want := map[string]int64{"_rules=has_user:string id=2:int amount=3:int": 1}; !maps.Equal(held, want) {
		t.Fatalf("quarantine %v, want %v", held, want)
	}

	event := lastCommit(t, lake.ckpt, "shop")
	for _, tableEvent := range event.Tables {
		if tableEvent.Name != "bronze" {
			continue
		}
		if tableEvent.Quarantined != 1 {
			t.Errorf("bronze quarantined %d, want 1", tableEvent.Quarantined)
		}
		if len(tableEvent.Expectations) != 1 || tableEvent.Expectations[0].Quarantined != 1 || tableEvent.Expectations[0].Policy != "quarantine" {
			t.Errorf("bronze expectations %+v", tableEvent.Expectations)
		}
	}
}

// TestQuarantineIsExactlyOnceAfterACrash covers success criterion 4's
// "no duplicates after a crash and retry": the epoch is replayed after a
// crash between the table commits and the commit record, and the
// quarantine table still holds the row once.
func TestQuarantineIsExactlyOnceAfterACrash(t *testing.T) {
	lake := newLake(t)
	lake.drop(`{"id":1,"user":"a","amount":10}`, `{"id":2,"amount":3}`)
	crash := errors.New("crash")
	_, err := lake.run(gated(lake), hookAt(hookAfterTables, crash), Retries(0))
	if err == nil {
		t.Fatal("want the injected crash")
	}
	// A new process replays the epoch and finishes it.
	lake.mustRun(gated(lake))
	held := quarantineRows(t, lake, "bronze")
	if want := map[string]int64{"_rules=has_user:string id=2:int amount=3:int": 1}; !maps.Equal(held, want) {
		t.Fatalf("quarantine after the replay %v, want %v", held, want)
	}
	bronze, _ := lake.rows("bronze")
	if want := map[string]int64{"id=1:int user=a:string amount=10:int": 1}; !maps.Equal(bronze, want) {
		t.Fatalf("bronze after the replay %v, want %v", bronze, want)
	}
}

// hookAt returns an option whose hook fails once, the first time the epoch
// protocol reaches point.
func hookAt(want hookPoint, err error) Option {
	fired := false
	return func(cfg *config) {
		cfg.hook = func(_ string, reached hookPoint, _ uint64) error {
			if reached == want && !fired {
				fired = true
				return err
			}
			return nil
		}
	}
}

// TestFailedGateCommitsNothing covers success criteria 1, 2 and 9: a
// failed gate leaves every table at its previous version, writes no
// commit record, and still records what every rule measured.
func TestFailedGateCommitsNothing(t *testing.T) {
	lake := newLake(t)
	lake.drop(`{"id":1,"user":"a","amount":10}`)
	lake.mustRun(gated(lake))
	before, _ := lake.rows("silver")
	firstEpoch := lastCommit(t, lake.ckpt, "shop").Epoch

	// A second file repeats id 1, so silver would hold it twice.
	lake.drop(`{"id":1,"user":"b","amount":5}`)
	_, err := lake.run(gated(lake))
	if err == nil {
		t.Fatal("want the gate to refuse the epoch")
	}
	var gateErr *dataflow.GateError
	if !errors.As(err, &gateErr) {
		t.Fatalf("error %v, want a *dataflow.GateError", err)
	}
	if gateErr.Gate != "one_per_id" || gateErr.Value != 1 {
		t.Errorf("gate error %+v", gateErr)
	}

	// Criterion 1: every table is where it was.
	after, _ := lake.rows("silver")
	if !maps.Equal(before, after) {
		t.Errorf("silver moved: %v, want %v", after, before)
	}
	bronze, _ := lake.rows("bronze")
	if want := map[string]int64{"id=1:int user=a:string amount=10:int": 1}; !maps.Equal(bronze, want) {
		t.Errorf("bronze moved: %v, want %v", bronze, want)
	}

	// Criterion 2: no commit record for the refused epoch.
	if last := lastCommit(t, lake.ckpt, "shop").Epoch; last != firstEpoch {
		t.Errorf("last committed epoch %d, want %d", last, firstEpoch)
	}

	// Criterion 9: the failure event explains itself.
	failed := lastFailure(t, lake.ckpt, "shop")
	if failed.ErrorKind != ErrorKindGate {
		t.Errorf("error kind %q, want %q", failed.ErrorKind, ErrorKindGate)
	}
	gates := gateEvents(failed, "silver")
	if len(gates) != 1 || gates[0].Passed || gates[0].Value != 1 || gates[0].Rule != "unique(id)" {
		t.Errorf("gate events %+v", gates)
	}
	if !strings.Contains(gates[0].Detail, "1") {
		t.Errorf("gate detail %q, want the duplicate key in it", gates[0].Detail)
	}
}

// TestGateIsNotRetried proves a refused epoch fails at once: the attempt
// counter stays at 1.
func TestGateIsNotRetried(t *testing.T) {
	lake := newLake(t)
	lake.drop(`{"id":1,"user":"a","amount":1}`, `{"id":1,"user":"b","amount":2}`)
	if _, err := lake.run(gated(lake)); err == nil {
		t.Fatal("want the gate to refuse the epoch")
	}
	if attempt := lastFailure(t, lake.ckpt, "shop").Attempt; attempt > 1 {
		t.Errorf("attempt %d, want the epoch to fail without a retry", attempt)
	}
}

// TestGateCatchesALaterDuplicate covers success criterion 6: the gate is
// about the table's resulting contents, not about the epoch's own rows.
// The two rows arrive in different epochs and neither epoch duplicates a
// key on its own.
func TestGateCatchesALaterDuplicate(t *testing.T) {
	lake := newLake(t)
	lake.drop(`{"id":7,"user":"a","amount":1}`)
	lake.mustRun(gated(lake))
	lake.drop(`{"id":7,"user":"b","amount":2}`)
	_, err := lake.run(gated(lake))
	if err == nil {
		t.Fatal("want the gate to refuse the second epoch")
	}
	var gateErr *dataflow.GateError
	if !errors.As(err, &gateErr) || gateErr.Gate != "one_per_id" {
		t.Fatalf("error %v, want the uniqueness gate", err)
	}
}

// TestGateStateSurvivesARestart proves the running figures are
// checkpointed: a fresh process still knows the key is taken.
func TestGateStateSurvivesARestart(t *testing.T) {
	lake := newLake(t)
	lake.drop(`{"id":7,"user":"a","amount":1}`)
	lake.mustRun(gated(lake))
	// A second process, with no state in memory.
	lake.drop(`{"id":8,"user":"b","amount":2}`)
	lake.mustRun(gated(lake))
	lake.drop(`{"id":7,"user":"c","amount":3}`)
	if _, err := lake.run(gated(lake)); err == nil {
		t.Fatal("want the gate to refuse the duplicate after a restart")
	}
}

// TestRowCountGate checks the other gate kind, in both directions.
func TestRowCountGate(t *testing.T) {
	build := func(lake *lake, low, high int64) *dyn.Pipeline {
		pipeline := dyn.NewPipeline("shop", dyn.Storage(lake.storage))
		pipeline.StreamingTable("bronze", pipeline.ReadFiles("raw", lake.landing, dyn.JSON),
			dyn.Gate("size", fmt.Sprintf("row_count() BETWEEN %d AND %d", low, high), dyn.Fail))
		return pipeline
	}
	lake := newLake(t)
	lake.drop(`{"id":1}`, `{"id":2}`)
	lake.mustRun(build(lake, 1, 2))
	event := lastCommit(t, lake.ckpt, "shop")
	gates := gateEvents(event, "bronze")
	if len(gates) != 1 || !gates[0].Passed || gates[0].Value != 2 {
		t.Fatalf("gate events %+v", gates)
	}

	lake.drop(`{"id":3}`)
	if _, err := lake.run(build(lake, 1, 2)); err == nil {
		t.Fatal("want the row count gate to refuse the epoch")
	}
}

// TestWarnGateCommits proves a warn gate records its breach and lets the
// epoch through.
func TestWarnGateCommits(t *testing.T) {
	lake := newLake(t)
	build := func() *dyn.Pipeline {
		warned := dyn.NewPipeline("shop", dyn.Storage(lake.storage))
		warned.StreamingTable("bronze", warned.ReadFiles("raw", lake.landing, dyn.JSON),
			dyn.Gate("small", "row_count() <= 1", dyn.Warn))
		return warned
	}
	lake.drop(`{"id":1}`, `{"id":2}`)
	lake.mustRun(build())
	rows, _ := lake.rows("bronze")
	if len(rows) != 2 {
		t.Fatalf("bronze %v, want both rows", rows)
	}
	gates := gateEvents(lastCommit(t, lake.ckpt, "shop"), "bronze")
	if len(gates) != 1 || gates[0].Passed || gates[0].Policy != "warn" || gates[0].Value != 2 {
		t.Fatalf("gate events %+v", gates)
	}
}

// TestNoNewFeatureBehavesAsBefore covers success criterion 11: a pipeline
// that declares no gate and no quarantine writes exactly what it wrote
// before, and no quarantine table at all.
func TestNoNewFeatureBehavesAsBefore(t *testing.T) {
	lake := newLake(t)
	lake.drop(`{"id":1,"user":"a","amount":10}`, `{"id":2,"user":"b","amount":3}`)
	lake.mustRun(medallion(lake, ""))
	gold, _ := lake.rows("gold")
	if want := map[string]int64{"user=a:string total=10:int": 1, "user=b:string total=3:int": 1}; !maps.Equal(gold, want) {
		t.Fatalf("gold %v, want %v", gold, want)
	}
	for _, name := range []string{"bronze", "silver_all", "silver_cols", "gold"} {
		location := quarantineLocation(plan.TableLocation(lake.storage, name))
		if written(t, location) {
			t.Errorf("table %s has a quarantine table at %s, want none", name, location)
		}
	}
	event := lastCommit(t, lake.ckpt, "shop")
	for _, tableEvent := range event.Tables {
		if len(tableEvent.Gates) != 0 || tableEvent.Quarantined != 0 {
			t.Errorf("table %s reports gates %+v, quarantined %d", tableEvent.Name, tableEvent.Gates, tableEvent.Quarantined)
		}
	}
}

// written reports whether anything at all was stored at location.
func written(t *testing.T, location string) bool {
	t.Helper()
	bucket, err := storage.Open(t.Context(), location)
	if err != nil {
		return false
	}
	for _, err := range bucket.List(t.Context(), "") {
		if err != nil {
			return false
		}
		return true
	}
	return false
}

// TestResultIsTheSameWhateverTheEpochSizes covers success criterion 10:
// the same rows in one epoch and in three give the same tables and the
// same quarantine.
func TestResultIsTheSameWhateverTheEpochSizes(t *testing.T) {
	lines := []string{
		`{"id":1,"user":"a","amount":10}`,
		`{"id":2,"amount":3}`,
		`{"id":3,"user":"c","amount":4}`,
		`{"id":4,"amount":9}`,
	}
	one := newLake(t)
	one.drop(lines...)
	one.mustRun(gated(one))

	many := newLake(t)
	for _, line := range lines {
		many.drop(line)
		many.mustRun(gated(many))
	}

	oneBronze, _ := one.rows("bronze")
	manyBronze, _ := many.rows("bronze")
	if !maps.Equal(oneBronze, manyBronze) {
		t.Errorf("bronze differs:\n one  %v\n many %v", oneBronze, manyBronze)
	}
	// The quarantine rows carry the epoch that held them, which is the
	// only thing that may differ, so they are compared without it.
	if got, want := withoutEpoch(quarantineRows(t, many, "bronze")), withoutEpoch(quarantineRows(t, one, "bronze")); !maps.Equal(got, want) {
		t.Errorf("quarantine differs:\n one  %v\n many %v", want, got)
	}
}

func withoutEpoch(rows map[string]int64) map[string]int64 {
	out := map[string]int64{}
	for text, count := range rows {
		_, rest, _ := strings.Cut(text, " ")
		out[rest] += count
	}
	return out
}

// TestAuditorRefusesAnEpoch proves the hook other tracks plug into: an
// Auditor that returns an error stops the epoch before anything is
// written, and one that holds a row writes it to the quarantine table.
func TestAuditorRefusesAnEpoch(t *testing.T) {
	lake := newLake(t)
	lake.drop(`{"id":1,"user":"a","amount":10}`)
	refuse := &testAuditor{refuse: "bronze"}
	if _, err := lake.run(medallion(lake, ""), Audit(refuse)); err == nil {
		t.Fatal("want the auditor to refuse the epoch")
	}
	if written(t, plan.TableLocation(lake.storage, "bronze")) {
		t.Error("bronze was written although the auditor refused the epoch")
	}
}

func TestAuditorHoldsARow(t *testing.T) {
	lake := newLake(t)
	lake.drop(`{"id":1,"user":"a","amount":10}`)
	lake.mustRun(medallion(lake, ""), Audit(&testAuditor{hold: "bronze"}))
	held := quarantineRows(t, lake, "bronze")
	if len(held) != 1 {
		t.Fatalf("quarantine %v, want the held row", held)
	}
	for text := range held {
		if !strings.Contains(text, "_rules=held_by_test:string") {
			t.Errorf("quarantine row %q, want the auditor's rule name", text)
		}
	}
}

type testAuditor struct{ refuse, hold string }

func (auditor *testAuditor) Name() string { return "test" }

func (auditor *testAuditor) Audit(_ context.Context, staged *Staged) error {
	if staged.Table == auditor.refuse {
		return errors.New("refused by the test")
	}
	if staged.Table == auditor.hold && len(staged.Rows) > 0 {
		staged.Hold(staged.Rows[0].Row, 1, "held_by_test")
	}
	return nil
}
