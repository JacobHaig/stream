package replay

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/uhstray-io/stream/engine"
)

// runFull delivers every file of the schedule before the first update, so
// the engine loads the whole input at once. One triggered run then drains
// it: the file source takes at most MaxBytesPerEpoch of new files per
// epoch, so a gigabyte arrives in a handful of large epochs instead of
// two hundred small ones.
//
// It exists to answer one question: does a full load behave like the same
// rows arriving as incremental batches? The answer has two halves. The
// result must be identical — the final tables, their checksums and the
// totals are compared with the oracle, which has applied the same
// deliveries, so a full run and a batched run of the same seed produce
// the same golden summary. What it costs need not be identical, and the
// report says what each one allocated and how much heap it needed.
//
// The per-batch checks of the batched run do not apply: the epochs do not
// line up with the batches, so there is no "one epoch per batch" and no
// per-batch table difference. What still holds is checked: every source
// reads each delivered row exactly once, no epoch is a recompute, no
// table is refreshed, and the tables equal the oracle's at the end.
func (runner *runner) runFull(ctx context.Context) error {
	if err := runner.open(); err != nil {
		return err
	}
	sched := runner.gen.Schedule()
	if runner.cfg.Batches > 0 {
		sched = sched[:min(runner.cfg.Batches, len(sched))]
	}
	sum := Summary{Size: runner.cfg.Size.Name, Seed: runner.cfg.Seed, Batches: 1}

	// Deliver everything, in the schedule's order.
	var all Batch
	batchStat := BatchStat{Batch: 0}
	for b, batch := range sched {
		if err := runner.guard(); err != nil {
			return fmt.Errorf("batch %d: %w", b, err)
		}
		for _, delivery := range batch {
			fileSize, err := runner.put(ctx, delivery)
			if err != nil {
				return err
			}
			batchStat.Bytes += fileSize
		}
		eff := runner.oracle.Apply(batch)
		batchStat.ViewRows, batchStat.UserRows = batchStat.ViewRows+eff.ViewRows, batchStat.UserRows+eff.UserRows
		all = append(all, batch...)
	}
	batchStat.Files = len(all)
	sum.Files, sum.InputBytes, sum.InputRows = batchStat.Files, batchStat.Bytes, batchStat.ViewRows+batchStat.UserRows
	runner.note()

	// One update, which runs as many epochs as the source's per-epoch
	// byte budget needs.
	runner.evs = nil
	smp := startSample()
	started := time.Now()
	_, err := runner.streamEngine.RunPipeline(ctx, PipelineName, engine.RunOptions{Cause: "replay"})
	batchStat.Wall = time.Since(started)
	smp.end(&batchStat)
	runner.res.Update = batchStat.Wall
	if err != nil {
		return fmt.Errorf("full load: update: %w", err)
	}

	runner.mutex.Lock()
	evs := runner.evs
	runner.mutex.Unlock()
	runner.fullChecks(evs, &batchStat)
	batchStat.Checked = true
	if err := runner.drop(ctx, all); err != nil {
		return err
	}
	if err := runner.compare(ctx, 0); err != nil {
		return err
	}
	runner.note()
	runner.res.Batches = append(runner.res.Batches, batchStat)
	if runner.cfg.Log != nil {
		runner.cfg.Log(batchStat)
	}
	runner.summarize(sum)
	return nil
}

// fullChecks checks the events of a full load and fills in the epoch
// counts, stage times and allocations.
func (runner *runner) fullChecks(evs []engine.Event, batchStat *BatchStat) {
	read := map[string]int64{}
	for _, event := range evs {
		switch event.Type {
		case engine.EventEpochCommitted:
			if event.Cause == engine.CauseRecompute {
				runner.failf("epoch %d is a recompute", event.Epoch)
			}
			batchStat.Epochs++
			runner.addEpoch(event, batchStat)
			runner.stateWritten(event.Epoch, batchStat)
			for _, node := range event.Nodes {
				if isSource(node.Label) {
					read[node.Label] += int64(node.Rows)
				}
			}
			for _, tableEvent := range event.Tables {
				batchStat.RowsOut += int64(tableEvent.Rows)
			}
		case engine.EventFullRefresh:
			runner.failf("full refresh (%s)", event.Cause)
		case engine.EventEpochFailed, engine.EventRunFailed, engine.EventEpochRetry:
			runner.failf("%s: %s", event.Type, event.Error)
		case engine.EventTableDecision:
			switch event.Decision {
			case engine.DecisionFullRefresh, engine.DecisionRecompute, engine.DecisionBreaking:
				runner.failf("table %s: decision %s (%s)", event.Table, event.Decision, event.Message)
			}
		}
	}
	if len(read) != 3 {
		runner.failf("%d sources read rows, want 3: %v", len(read), read)
	}
	for label, rowsRead := range read {
		want := batchStat.UserRows
		if strings.Contains(label, TRaw) {
			want = batchStat.ViewRows
		}
		if rowsRead != want {
			runner.failf("source %q read %d rows, %d were delivered", label, rowsRead, want)
		}
	}
}
