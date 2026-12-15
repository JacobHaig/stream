package engine

import (
	"errors"
	"testing"
	"time"
)

// These tests hold the engine to the four Spark progress metrics it
// reports beside the rest: walCommit (the offset_log stage), commitTimeMs
// (NodeEvent.StateCommitNS), and inputRowsPerSecond and
// processedRowsPerSecond (EpochMetrics). Each runs the metered pipeline on
// known input and reads the event log back from storage.

// committedEpochs returns the epoch_committed events of a pipeline's log,
// by epoch.
func committedEpochs(t *testing.T, ckpt, pipeline string) map[uint64]Event {
	t.Helper()
	events, err := ReadEvents(t.Context(), ckpt, pipeline)
	if err != nil {
		t.Fatal(err)
	}
	out := map[uint64]Event{}
	for _, event := range events {
		if event.Type == EventEpochCommitted {
			out[event.Epoch] = event
		}
	}
	return out
}

// plannedAt is when epoch started planning, as its offset record says.
func plannedAt(t *testing.T, ckpt string, epoch uint64) time.Time {
	t.Helper()
	record, found, err := (checkpoints{mustSub(t, ckpt, "metered")}).readOffsets(t.Context(), epoch)
	if err != nil || !found {
		t.Fatalf("offset record of epoch %d: found %v, %v", epoch, found, err)
	}
	return record.Time
}

// stage returns the named stage of an epoch and whether it has one.
func stage(event Event, name string) (StageEvent, bool) {
	for _, stageEvent := range event.Stages {
		if stageEvent.Name == name {
			return stageEvent, true
		}
	}
	return StageEvent{}, false
}

// TestEventLogCarriesInputAndProcessedRates runs two epochs in two
// processes, 4 input rows and then 2, and checks both rates against the
// times the checkpoints recorded. The second process has to find the first
// epoch's trigger time in the checkpoint, because nothing else survives.
func TestEventLogCarriesInputAndProcessedRates(t *testing.T) {
	testLake := newLake(t)
	testLake.drop(`{"id":1,"user":"a","amount":10}`, `{"id":2,"user":"b","amount":3}`,
		`{"id":3,"user":"a","amount":4}`, `{"id":4,"amount":99}`)
	testLake.mustRun(metered(testLake))
	testLake.drop(`{"id":5,"user":"c","amount":1}`, `{"id":6,"user":"a","amount":2}`)
	testLake.mustRun(metered(testLake))

	epochs := committedEpochs(t, testLake.ckpt, "metered")
	first, second := epochs[1], epochs[2]
	if first.Metrics == nil || second.Metrics == nil {
		t.Fatalf("epochs 1 and 2 carry metrics %v and %v", first.Metrics, second.Metrics)
	}

	// numInputRows: what the epoch read from its sources.
	if first.Metrics.InputRows != 4 || second.Metrics.InputRows != 2 {
		t.Errorf("input rows = %d then %d, want 4 then 2", first.Metrics.InputRows, second.Metrics.InputRows)
	}

	// inputRowsPerSecond: the first epoch has no epoch before it, so no
	// interval and no rate, as in Spark.
	if first.Metrics.TriggerNS != 0 || first.Metrics.InputRowsPerSec != 0 {
		t.Errorf("first epoch trigger = %d ns at %v rows/s, want 0 and 0", first.Metrics.TriggerNS, first.Metrics.InputRowsPerSec)
	}
	interval := plannedAt(t, testLake.ckpt, 2).Sub(plannedAt(t, testLake.ckpt, 1))
	if second.Metrics.TriggerNS != interval.Nanoseconds() {
		t.Errorf("second epoch trigger = %d ns, want %d: the time between the two plans", second.Metrics.TriggerNS, interval.Nanoseconds())
	}
	// Two plans on one tick of a coarse clock have no interval and no rate.
	want := 0.0
	if interval > 0 {
		want = 2 / interval.Seconds()
	}
	if second.Metrics.InputRowsPerSec != want {
		t.Errorf("input rate = %v rows/s, want %v (2 rows over %v)", second.Metrics.InputRowsPerSec, want, interval)
	}

	// processedRowsPerSecond: input rows over the epoch's own time, which
	// is the time the event reports in milliseconds.
	for _, event := range []Event{first, second} {
		metrics := event.Metrics
		if metrics.EpochNS <= 0 || metrics.EpochNS/int64(time.Millisecond) != event.DurationMS {
			t.Errorf("epoch %d took %d ns, which is not its %d ms", event.Epoch, metrics.EpochNS, event.DurationMS)
		}
		want := float64(metrics.InputRows) / (float64(metrics.EpochNS) / 1e9)
		if metrics.ProcessedRowsPerSec != want {
			t.Errorf("epoch %d processed %v rows/s, want %v", event.Epoch, metrics.ProcessedRowsPerSec, want)
		}
	}
}

// TestEventLogCarriesOffsetLogStage checks that writing the offset log is
// a stage of its own, apart from finding the new data, and that an epoch
// whose plan an earlier process wrote has no such stage: it wrote no
// offset log.
func TestEventLogCarriesOffsetLogStage(t *testing.T) {
	testLake := newLake(t)
	testLake.drop(`{"id":1,"user":"a","amount":10}`)
	testLake.mustRun(metered(testLake))

	planned := lastCommit(t, testLake.ckpt, "metered")
	offsetLog, found := stage(planned, "offset_log")
	if !found || offsetLog.DurationUS < 0 {
		t.Fatalf("an epoch planned in this run has stages %+v, want an offset_log stage", planned.Stages)
	}
	if planned.Stages[0].Name != "plan" || planned.Stages[1].Name != "offset_log" {
		t.Errorf("stages = %+v, want plan then offset_log first", planned.Stages)
	}

	// Plan epoch 2, then stop before it runs; the next process replays
	// the plan it finds.
	testLake.drop(`{"id":2,"user":"b","amount":3}`)
	stopped := errors.New("stop after the offset log")
	_, err := testLake.run(metered(testLake), withHook(func(pipeline string, point hookPoint, epoch uint64) error {
		if point == hookAfterOffsets {
			return permanent(stopped)
		}
		return nil
	}))
	if !errors.Is(err, stopped) {
		t.Fatalf("the run stopped with %v, want the hook's error", err)
	}
	testLake.mustRun(metered(testLake))
	replayed := committedEpochs(t, testLake.ckpt, "metered")[2]
	if _, found := stage(replayed, "offset_log"); found {
		t.Errorf("a replayed plan reports stages %+v; it wrote no offset log", replayed.Stages)
	}
	if _, found := stage(replayed, "plan"); !found {
		t.Errorf("a replayed plan reports stages %+v, want a plan stage", replayed.Stages)
	}
}

// TestEventLogCarriesStateCommitTime checks that every node whose state
// an epoch wrote reports how long the write took, within the checkpoint
// stage that holds it, and that a node with no state reports none.
func TestEventLogCarriesStateCommitTime(t *testing.T) {
	testLake := newLake(t)
	testLake.drop(`{"id":1,"user":"a","amount":10}`, `{"id":2,"user":"b","amount":3}`)
	testLake.mustRun(metered(testLake))

	committed := lastCommit(t, testLake.ckpt, "metered")
	checkpoint, found := stage(committed, "checkpoint")
	if !found {
		t.Fatalf("no checkpoint stage in %+v", committed.Stages)
	}
	// The stage is reported in whole microseconds.
	limit := (checkpoint.DurationUS + 1) * int64(time.Microsecond)
	var stateful int
	for _, node := range committed.Nodes {
		switch {
		case node.StateRowsUpdated > 0:
			stateful++
			if node.StateCommitNS <= 0 || node.StateCommitNS > limit {
				t.Errorf("node %q wrote its state in %d ns, want more than 0 and at most the checkpoint stage's %d ns",
					node.Label, node.StateCommitNS, limit)
			}
		case node.StateRows == 0 && node.StateCommitNS != 0:
			t.Errorf("node %q keeps no state but reports a state commit of %d ns", node.Label, node.StateCommitNS)
		}
	}
	if stateful == 0 {
		t.Fatalf("no node changed its state, in %v", labels(committed.Nodes))
	}
}
