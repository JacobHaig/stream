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
func (r *runner) runFull(ctx context.Context) error {
	if err := r.open(); err != nil {
		return err
	}
	sched := r.g.Schedule()
	if r.cfg.Batches > 0 {
		sched = sched[:min(r.cfg.Batches, len(sched))]
	}
	sum := Summary{Size: r.cfg.Size.Name, Seed: r.cfg.Seed, Batches: 1}

	// Deliver everything, in the schedule's order.
	var all Batch
	st := BatchStat{Batch: 0}
	for b, batch := range sched {
		if err := r.guard(); err != nil {
			return fmt.Errorf("batch %d: %w", b, err)
		}
		for _, d := range batch {
			n, err := r.put(ctx, d)
			if err != nil {
				return err
			}
			st.Bytes += n
		}
		eff := r.o.Apply(batch)
		st.ViewRows, st.UserRows = st.ViewRows+eff.ViewRows, st.UserRows+eff.UserRows
		all = append(all, batch...)
	}
	st.Files = len(all)
	sum.Files, sum.InputBytes, sum.InputRows = st.Files, st.Bytes, st.ViewRows+st.UserRows
	r.note()

	// One update, which runs as many epochs as the source's per-epoch
	// byte budget needs.
	r.evs = nil
	smp := startSample()
	t0 := time.Now()
	_, err := r.e.RunPipeline(ctx, PipelineName, engine.RunOptions{Cause: "replay"})
	st.Wall = time.Since(t0)
	smp.end(&st)
	r.res.Update = st.Wall
	if err != nil {
		return fmt.Errorf("full load: update: %w", err)
	}

	r.mu.Lock()
	evs := r.evs
	r.mu.Unlock()
	r.fullChecks(evs, &st)
	st.Checked = true
	if err := r.drop(ctx, all); err != nil {
		return err
	}
	if err := r.compare(ctx, 0); err != nil {
		return err
	}
	r.note()
	r.res.Batches = append(r.res.Batches, st)
	if r.cfg.Log != nil {
		r.cfg.Log(st)
	}
	r.summarize(sum)
	return nil
}

// fullChecks checks the events of a full load and fills in the epoch
// counts, stage times and allocations.
func (r *runner) fullChecks(evs []engine.Event, st *BatchStat) {
	read := map[string]int64{}
	for _, ev := range evs {
		switch ev.Type {
		case engine.EventEpochCommitted:
			if ev.Cause == engine.CauseRecompute {
				r.failf("epoch %d is a recompute", ev.Epoch)
			}
			st.Epochs++
			r.addEpoch(ev, st)
			r.stateWritten(ev.Epoch, st)
			for _, n := range ev.Nodes {
				if isSource(n.Label) {
					read[n.Label] += int64(n.Rows)
				}
			}
			for _, t := range ev.Tables {
				st.RowsOut += int64(t.Rows)
			}
		case engine.EventFullRefresh:
			r.failf("full refresh (%s)", ev.Cause)
		case engine.EventEpochFailed, engine.EventRunFailed, engine.EventEpochRetry:
			r.failf("%s: %s", ev.Type, ev.Error)
		case engine.EventTableDecision:
			switch ev.Decision {
			case engine.DecisionFullRefresh, engine.DecisionRecompute, engine.DecisionBreaking:
				r.failf("table %s: decision %s (%s)", ev.Table, ev.Decision, ev.Message)
			}
		}
	}
	if len(read) != 3 {
		r.failf("%d sources read rows, want 3: %v", len(read), read)
	}
	for label, n := range read {
		want := st.UserRows
		if strings.Contains(label, TRaw) {
			want = st.ViewRows
		}
		if n != want {
			r.failf("source %q read %d rows, %d were delivered", label, n, want)
		}
	}
}
