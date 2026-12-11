package replay

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"time"

	"github.com/uhstray-io/stream/engine"
)

// catchUpTimeout is how long the continuous mode waits for the engine to
// read every delivered row after the last batch was written.
const catchUpTimeout = 30 * time.Minute

// runContinuous runs one engine with a continuous trigger, the way
// 'stream serve' does, and writes the batches into the landing folders
// back to back, without waiting for updates. The engine takes whatever
// files have arrived at each pass, so its epochs do not line up with the
// batches, and only checks that hold over the whole run apply: every
// source reads each delivered row once, no epoch is a recompute, no table
// is refreshed, and the final tables equal the oracle's.
func (r *runner) runContinuous(ctx context.Context) error {
	e := r.newEngine()
	if err := e.Add(r.pipeline(), engine.Continuous(100*time.Millisecond)); err != nil {
		return err
	}
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- e.Run(runCtx) }()

	sched := r.gen.Schedule()
	if r.cfg.Batches > 0 {
		sched = sched[:min(r.cfg.Batches, len(sched))]
	}
	sum := Summary{Size: r.cfg.Size.Name, Seed: r.cfg.Seed, Batches: len(sched)}
	var views, users int64
	start := time.Now()
	for b, batch := range sched {
		st := BatchStat{Batch: b, Files: len(batch)}
		if err := r.guard(); err != nil {
			return fmt.Errorf("batch %d: %w", b, err)
		}
		t0 := time.Now()
		for _, d := range batch {
			fileSize, err := r.put(ctx, d)
			if err != nil {
				return err
			}
			st.Bytes += fileSize
		}
		st.Wall = time.Since(t0)
		eff := r.oracle.Apply(batch)
		st.ViewRows, st.UserRows = eff.ViewRows, eff.UserRows
		views += eff.ViewRows
		users += eff.UserRows
		sum.Files += len(batch)
		sum.InputBytes += st.Bytes
		sum.InputRows += eff.ViewRows + eff.UserRows
		r.res.Batches = append(r.res.Batches, st)
		if r.cfg.Log != nil {
			r.cfg.Log(st)
		}
	}

	// Wait until every source has read every delivered row.
	tick := time.NewTicker(50 * time.Millisecond)
	defer tick.Stop()
	deadline := time.After(catchUpTimeout)
	var read map[string]int64
	for caughtUp := false; !caughtUp; {
		select {
		case err := <-done:
			return fmt.Errorf("the engine stopped before it read every file: %w", err)
		case <-deadline:
			return fmt.Errorf("the engine did not read every file within %s: read %v, delivered %d view rows and %d user rows", catchUpTimeout, read, views, users)
		case <-tick.C:
		}
		read = r.continuousChecks(false)
		caughtUp = len(read) == 3
		for label, n := range read {
			want := users
			if strings.Contains(label, TRaw) {
				want = views
			}
			caughtUp = caughtUp && n >= want
		}
	}
	r.res.Update = time.Since(start)
	cancel()
	if err := <-done; err != nil && !errors.Is(err, context.Canceled) {
		return err
	}
	read = r.continuousChecks(true)
	for label, n := range read {
		want := users
		if strings.Contains(label, TRaw) {
			want = views
		}
		if n != want {
			r.failf("source %q read %d rows, %d were delivered", label, n, want)
		}
	}
	last := len(sched) - 1
	r.res.Batches[last].Checked = true
	if err := r.compare(ctx, last); err != nil {
		return err
	}
	r.res.PeakLake = dirBytes(filepath.Join(r.cfg.Dir, "lake"))
	r.summarize(sum)
	return nil
}

// continuousChecks returns the rows each source has read so far. With
// report set, it also records failures for recomputes, refreshes and
// failed epochs.
func (r *runner) continuousChecks(report bool) map[string]int64 {
	r.mutex.Lock()
	evs := r.evs
	r.mutex.Unlock()
	read := map[string]int64{}
	for _, ev := range evs {
		switch ev.Type {
		case engine.EventEpochCommitted:
			if report && ev.Cause == engine.CauseRecompute {
				r.failf("epoch %d is a recompute", ev.Epoch)
			}
			for _, n := range ev.Nodes {
				if isSource(n.Label) {
					read[n.Label] += int64(n.Rows)
				}
			}
		case engine.EventFullRefresh, engine.EventEpochFailed, engine.EventRunFailed, engine.EventEpochRetry:
			if report {
				r.failf("%s: %s %s", ev.Type, ev.Cause, ev.Error)
			}
		case engine.EventTableDecision:
			switch ev.Decision {
			case engine.DecisionFullRefresh, engine.DecisionRecompute, engine.DecisionBreaking:
				if report {
					r.failf("table %s: decision %s (%s)", ev.Table, ev.Decision, ev.Message)
				}
			}
		}
	}
	return read
}
