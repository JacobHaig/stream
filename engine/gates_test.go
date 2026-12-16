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
	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/storage"
	"github.com/uhstray-io/stream/zset"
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
	rows, _ := readRows(t, QuarantineLocation(plan.TableLocation(lake.storage, name)))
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
		location := QuarantineLocation(plan.TableLocation(lake.storage, name))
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
	// A quarantined row carries no epoch, so the two quarantine tables are
	// equal row for row, not only after the epoch is taken out.
	if got, want := quarantineRows(t, many, "bronze"), quarantineRows(t, one, "bronze"); !maps.Equal(got, want) {
		t.Errorf("quarantine differs:\n one  %v\n many %v", want, got)
	}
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

func (auditor *testAuditor) Audit(ctx context.Context, staged *Staged) error {
	if staged.Table == auditor.refuse {
		return errors.New("refused by the test")
	}
	if staged.Table != auditor.hold {
		return nil
	}
	done := false
	return staged.Each(ctx, func(rows zset.Batch[row.Row]) error {
		if !done {
			staged.Hold(rows[0].Row, 1, "held_by_test")
			done = true
		}
		return nil
	})
}

// bronzeOnly is one table over the landing folder, with the row-level
// rules given. It is the pipeline the recompute tests change.
func bronzeOnly(lake *lake, rules ...dyn.TableOption) *dyn.Pipeline {
	pipeline := dyn.NewPipeline("shop", dyn.Storage(lake.storage))
	pipeline.StreamingTable("bronze", pipeline.ReadFiles("raw", lake.landing, dyn.JSON), rules...)
	return pipeline
}

// TestANewRuleAppliesToStoredRows covers success criterion 7: a changed
// rule changes the fingerprint, which triggers a recompute by difference,
// and the new rule applies to the rows that were already stored.
func TestANewRuleAppliesToStoredRows(t *testing.T) {
	lake := newLake(t)
	lake.drop(`{"id":1,"user":"a"}`, `{"id":2}`)
	lake.mustRun(bronzeOnly(lake))
	if rows, _ := lake.rows("bronze"); len(rows) != 2 {
		t.Fatalf("bronze %v, want both rows before the rule", rows)
	}

	// The same data, now with a quarantine rule.
	withRule := func() *dyn.Pipeline {
		return bronzeOnly(lake, dyn.Expect("has_user", "user IS NOT NULL", dyn.Quarantine))
	}
	engine := lake.mustRun(withRule())
	if decision := decisions(t, engine, "shop")["bronze"]; decision != DecisionRecompute {
		t.Errorf("decision %s, want %s", decision, DecisionRecompute)
	}
	rows, _ := lake.rows("bronze")
	if want := map[string]int64{"id=1:int user=a:string": 1}; !maps.Equal(rows, want) {
		t.Errorf("bronze %v, want %v: the new rule did not apply to the stored row", rows, want)
	}
	held := quarantineRows(t, lake, "bronze")
	if want := map[string]int64{"_rules=has_user:string id=2:int": 1}; !maps.Equal(held, want) {
		t.Errorf("quarantine %v, want %v", held, want)
	}

	// Running again with the same definition changes nothing: the
	// recompute wrote the difference and the quarantine table is
	// rebuilt by difference too.
	lake.mustRun(withRule())
	if again := quarantineRows(t, lake, "bronze"); !maps.Equal(again, held) {
		t.Errorf("quarantine after a second run %v, want %v", again, held)
	}
}

// TestRecomputeEqualsAFullRefresh covers success criterion 8: fixing a
// rule and recomputing gives the same tables and the same quarantine as a
// full refresh over the same input.
func TestRecomputeEqualsAFullRefresh(t *testing.T) {
	lines := []string{`{"id":1,"user":"a"}`, `{"id":2}`, `{"id":3,"user":"c"}`}
	final := func(lake *lake) *dyn.Pipeline {
		return bronzeOnly(lake, dyn.Expect("has_user", "user IS NOT NULL", dyn.Quarantine))
	}

	// One lake starts without the rule and gains it, so its second run is
	// a recompute by difference.
	recomputed := newLake(t)
	recomputed.drop(lines[0], lines[1])
	recomputed.mustRun(bronzeOnly(recomputed))
	recomputed.drop(lines[2])
	recomputed.mustRun(final(recomputed))

	// The other has the rule from the start, and is then refreshed in
	// full, which rebuilds every table from the beginning of the sources.
	refreshed := newLake(t)
	refreshed.drop(lines...)
	refreshed.mustRun(final(refreshed))
	engine := New(testOpts(refreshed.ckpt)...)
	if err := engine.Add(final(refreshed), Triggered(), FullRefresh()); err != nil {
		t.Fatal(err)
	}
	if err := engine.Run(t.Context()); err != nil {
		t.Fatal(err)
	}

	got, _ := recomputed.rows("bronze")
	want, _ := refreshed.rows("bronze")
	if !maps.Equal(got, want) {
		t.Errorf("bronze after a recompute %v, after a full refresh %v", got, want)
	}
	if got, want := quarantineRows(t, recomputed, "bronze"), quarantineRows(t, refreshed, "bronze"); !maps.Equal(got, want) {
		t.Errorf("quarantine after a recompute %v, after a full refresh %v", got, want)
	}
}

// TestFullRefreshMeasuresTheGateAgain proves a full refresh rebuilds the
// gate's running figures from nothing: the duplicate is in the data from
// the beginning, so the refresh must refuse it.
func TestFullRefreshMeasuresTheGateAgain(t *testing.T) {
	lake := newLake(t)
	lake.drop(`{"id":1,"user":"a","amount":1}`)
	lake.mustRun(gated(lake))

	// The duplicate arrives in a file the refresh reads from the start.
	lake.drop(`{"id":1,"user":"b","amount":2}`)
	engine := New(testOpts(lake.ckpt)...)
	if err := engine.Add(gated(lake), Triggered(), FullRefresh()); err != nil {
		t.Fatal(err)
	}
	err := engine.Run(t.Context())
	if err == nil {
		t.Fatal("want the gate to refuse the refreshed epoch")
	}
	var gateErr *dataflow.GateError
	if !errors.As(err, &gateErr) || gateErr.Gate != "one_per_id" {
		t.Fatalf("error %v, want the uniqueness gate", err)
	}
}

// TestFixedRowsReplayIntoTheSameTable covers success criterion 5: a
// quarantined row that is corrected and read again gives the table it
// would have had if the row had been valid from the start.
func TestFixedRowsReplayIntoTheSameTable(t *testing.T) {
	withRule := func(lake *lake) *dyn.Pipeline {
		return bronzeOnly(lake, dyn.Expect("has_user", "user IS NOT NULL", dyn.Quarantine))
	}

	// The bad row is held back, then the corrected row arrives.
	fixed := newLake(t)
	fixed.drop(`{"id":1,"user":"a"}`, `{"id":2}`)
	fixed.mustRun(withRule(fixed))
	if held := quarantineRows(t, fixed, "bronze"); len(held) != 1 {
		t.Fatalf("quarantine %v, want the held row", held)
	}
	fixed.drop(`{"id":2,"user":"b"}`)
	fixed.mustRun(withRule(fixed))

	// The same rows, valid from the start.
	clean := newLake(t)
	clean.drop(`{"id":1,"user":"a"}`, `{"id":2,"user":"b"}`)
	clean.mustRun(withRule(clean))

	got, _ := fixed.rows("bronze")
	want, _ := clean.rows("bronze")
	if !maps.Equal(got, want) {
		t.Errorf("bronze after the fix %v, want %v", got, want)
	}
}

// TestADownstreamPipelineOnlyReadsGatedVersions covers the rest of success
// criterion 1: a separate pipeline that reads the gated table over its
// change feed sees the version before the refused epoch, and nothing of
// the staged epoch, however many times it runs.
func TestADownstreamPipelineOnlyReadsGatedVersions(t *testing.T) {
	lake := newLake(t)
	downstream := func() *dyn.Pipeline {
		reader := dyn.NewPipeline("report", dyn.Storage(lake.storage))
		reader.MaterializedView("report_rows", reader.ReadTable(plan.TableLocation(lake.storage, "silver")).Select("id", "amount"))
		return reader
	}

	lake.drop(`{"id":1,"user":"a","amount":10}`)
	lake.mustRun(gated(lake))
	lake.mustRun(downstream())
	before, _ := lake.rows("report_rows")
	if len(before) != 1 {
		t.Fatalf("report_rows %v, want the first row", before)
	}

	// The duplicate id refuses silver's epoch. Nothing of it is published,
	// so the reader has nothing new to read, twice over.
	lake.drop(`{"id":1,"user":"b","amount":20}`)
	if _, err := lake.run(gated(lake)); err == nil {
		t.Fatal("want the gate to refuse the epoch")
	}
	for round := range 2 {
		lake.mustRun(downstream())
		if after, _ := lake.rows("report_rows"); !maps.Equal(after, before) {
			t.Fatalf("round %d: report_rows %v, want %v: the reader saw a staged epoch", round, after, before)
		}
	}
}

// TestCountsMatchTheRows covers success criterion 9: the per-rule counts
// of an epoch match the rows it saw, for a committed epoch and for one a
// gate refused.
func TestCountsMatchTheRows(t *testing.T) {
	lake := newLake(t)
	lake.drop(`{"id":1,"user":"a","amount":10}`, `{"id":2,"amount":20}`, `{"id":3,"user":"c","amount":30}`)
	engine := lake.mustRun(gated(lake))

	committed := engine.Status()[0].Tables
	bronze := tableStatus(t, committed, "bronze")
	if len(bronze.Expectations) != 1 {
		t.Fatalf("bronze rules %v, want one", bronze.Expectations)
	}
	if rule := bronze.Expectations[0]; rule.Passed != 2 || rule.Failed != 1 || rule.Quarantined != 1 || rule.Dropped != 0 {
		t.Errorf("has_user %+v, want 2 passed, 1 failed, 1 quarantined, 0 dropped", rule)
	}
	silver := tableStatus(t, committed, "silver")
	if len(silver.Gates) != 1 {
		t.Fatalf("silver gates %v, want one", silver.Gates)
	}
	if gate := silver.Gates[0]; !gate.Passed || gate.Value != 0 || gate.Rule != "unique(id)" {
		t.Errorf("one_per_id %+v, want a passing gate measured 0 against unique(id)", gate)
	}

	// The refused epoch records its figures too: the failure event carries
	// every rule of every table, so a stopped pipeline explains itself.
	lake.drop(`{"id":1,"user":"d","amount":40}`, `{"id":5,"amount":50}`)
	if _, err := lake.run(gated(lake)); err == nil {
		t.Fatal("want the gate to refuse the epoch")
	}
	failure := lastFailure(t, lake.ckpt, "shop")
	failedBronze := tableEvent(t, failure, "bronze")
	if rule := failedBronze.Expectations[0]; rule.Passed != 1 || rule.Failed != 1 || rule.Quarantined != 1 {
		t.Errorf("has_user of the refused epoch %+v, want 1 passed, 1 failed, 1 quarantined", rule)
	}
	gates := gateEvents(failure, "silver")
	if len(gates) != 1 {
		t.Fatalf("silver gates of the refused epoch %v, want one", gates)
	}
	if gate := gates[0]; gate.Passed || gate.Value != 1 || gate.Name != "one_per_id" {
		t.Errorf("one_per_id of the refused epoch %+v, want a failing gate measured 1", gate)
	}
}

// tableStatus returns one table's status by name.
func tableStatus(t *testing.T, tables []TableStatus, name string) TableStatus {
	t.Helper()
	for _, table := range tables {
		if table.Name == name {
			return table
		}
	}
	t.Fatalf("no table %s", name)
	return TableStatus{}
}

// tableEvent returns one table's figures in an epoch event.
func tableEvent(t *testing.T, event Event, name string) TableEvent {
	t.Helper()
	for _, table := range event.Tables {
		if table.Name == name {
			return table
		}
	}
	t.Fatalf("no table %s in the event", name)
	return TableEvent{}
}

// stored lists every object under a storage location, with its size, so
// that two moments can be compared byte for byte.
func stored(t *testing.T, location string) map[string]int64 {
	t.Helper()
	out := map[string]int64{}
	bucket, err := storage.Open(t.Context(), location)
	if err != nil {
		t.Fatal(err)
	}
	for info, err := range bucket.List(t.Context(), "") {
		if err != nil {
			t.Fatal(err)
		}
		out[info.Key] = info.Size
	}
	return out
}

// TestARefusedEpochStagesNothing is the other half of "staged files are
// never read": there are none. The audit runs before the first byte of
// the epoch is written, so a refused epoch leaves storage exactly as it
// found it — no orphan data file to be read by mistake, collected later,
// or counted by a reader that lists the folder instead of the commit log.
func TestARefusedEpochStagesNothing(t *testing.T) {
	lake := newLake(t)
	lake.drop(`{"id":1,"user":"a","amount":10}`)
	lake.mustRun(gated(lake))
	before := stored(t, lake.storage)
	if len(before) == 0 {
		t.Fatal("nothing stored after the first run")
	}

	// The duplicate id refuses silver's epoch. bronze is computed and
	// would have been written first, so if anything were staged before
	// the audit, bronze's folder is where it would show.
	lake.drop(`{"id":1,"user":"b","amount":5}`)
	if _, err := lake.run(gated(lake)); err == nil {
		t.Fatal("want the gate to refuse the epoch")
	}
	after := stored(t, lake.storage)
	if !maps.Equal(after, before) {
		t.Errorf("storage changed over a refused epoch:\n before %v\n after  %v", before, after)
	}
}

func TestQuarantineAcrossRecomputeChunks(t *testing.T) {
	old := recomputeChunk
	recomputeChunk = 1
	t.Cleanup(func() { recomputeChunk = old })
	lake := newLake(t)
	lake.drop(`{"id":1}`, `{"id":2}`, `{"id":3}`)
	build := func(rules ...dyn.TableOption) *dyn.Pipeline {
		pipeline := bronzeOnly(lake)
		pipeline.StreamingTable("silver", pipeline.ReadTable("bronze").Select("id"), rules...)
		return pipeline
	}
	lake.mustRun(build())
	rule := dyn.Expect("valid", "id > 2", dyn.Quarantine)
	lake.mustRun(build(rule))
	want := map[string]int64{"_rules=valid:string id=1:int": 1, "_rules=valid:string id=2:int": 1}
	if got := quarantineRows(t, lake, "silver"); !maps.Equal(got, want) {
		t.Fatalf("quarantine %v, want %v", got, want)
	}
	checkCounts := func(passed, failed int64) {
		t.Helper()
		for _, table := range lastCommit(t, lake.ckpt, "shop").Tables {
			if table.Name != "silver" {
				continue
			}
			if len(table.Expectations) != 1 || table.Expectations[0].Passed != passed || table.Expectations[0].Failed != failed || table.Quarantined != failed {
				t.Errorf("silver expectations %+v, quarantined %d, want %d passed, %d quarantined", table.Expectations, table.Quarantined, passed, failed)
			}
			return
		}
		t.Fatal("missing silver table event")
	}
	checkCounts(1, 2)
	lake.drop(`{"id":4}`)
	lake.mustRun(build(rule))
	checkCounts(1, 0)
	if got := quarantineRows(t, lake, "silver"); !maps.Equal(got, want) {
		t.Fatalf("after next epoch quarantine %v, want %v", got, want)
	}
}

func TestQuarantineWithMixedRefreshPolicies(t *testing.T) {
	lake := newLake(t)
	build := func(updated bool) *dyn.Pipeline {
		pipeline := bronzeOnly(lake, dyn.Expect("valid", "id > 0", dyn.Quarantine))
		condition := "id > 0"
		var options []dyn.TableOption
		if updated {
			condition = "id > 1"
			options = append(options, dyn.RefreshPolicy(dyn.RefreshNewDataOnly))
		}
		pipeline.StreamingTable("silver", pipeline.ReadTable("bronze").Select("id").Where(condition), options...)
		pipeline.MaterializedView("gold", pipeline.ReadTable("silver").GroupBy().Agg(dyn.Count().As("n")))
		return pipeline
	}
	lake.drop(`{"id":0}`, `{"id":1}`)
	lake.mustRun(build(false))
	lake.drop(`{"id":2}`)
	lake.mustRun(build(true))
	want := map[string]int64{"_rules=valid:string id=0:int": 1}
	if got := quarantineRows(t, lake, "bronze"); !maps.Equal(got, want) {
		t.Fatalf("quarantine %v, want %v", got, want)
	}
}
