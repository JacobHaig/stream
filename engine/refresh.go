package engine

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/uhstray-io/stream/plan"
	"github.com/uhstray-io/stream/storage"
)

// ErrRefreshRefused is returned (wrapped) when a full refresh would drop a
// table that sets pipelines.reset.allowed = false. Nothing is dropped.
var ErrRefreshRefused = errors.New("engine: full refresh refused")

// planRefresh decides which pipelines are refreshed in this Run, checks that
// they can be, and writes their refresh markers. It returns the marker of
// each refreshed pipeline.
//
// A pipeline is refreshed when requested asks for it (FullRefresh on the
// first Run, or RunOptions.FullRefresh), when it has a marker left by an
// unfinished refresh, or when one of
// its upstreams, direct or not, is refreshed (the cascade): a downstream
// pipeline's state and offsets describe the old upstream tables.
//
// The checks come before any marker is written, so a refresh that cannot be
// done touches nothing. All markers are written before any pipeline starts
// to destroy data, so after a crash every pipeline of the cascade finishes
// its refresh, even one that had not started yet.
func planRefresh(ctx context.Context, buckets map[string]storage.Bucket, defs []*pipelineDef, ups map[string][]string,
	requested func(*pipelineDef) bool) (map[string]refreshMarker, error) {
	downs := map[string][]string{}
	for _, d := range defs {
		for _, up := range ups[d.name] {
			downs[up] = append(downs[up], d.name)
		}
	}
	markers := map[string]refreshMarker{}
	cause := map[string]string{}
	var queue []string
	for _, d := range defs {
		m, ok, err := checkpoints{buckets[d.name]}.readMarker(ctx)
		if err != nil {
			return nil, fmt.Errorf("engine: pipeline %s: %w", d.name, err)
		}
		switch {
		case ok:
			markers[d.name] = m
			cause[d.name] = m.Cause
		case requested(d):
			cause[d.name] = "requested"
		default:
			continue
		}
		queue = append(queue, d.name)
	}
	for len(queue) > 0 {
		n := queue[0]
		queue = queue[1:]
		for _, down := range downs[n] {
			if _, ok := cause[down]; !ok {
				cause[down] = "upstream " + n
				queue = append(queue, down)
			}
		}
	}
	if len(cause) == 0 {
		return nil, nil
	}

	// Validate first: every extra sink must be able to reset, and no table
	// may be protected from a refresh. A pipeline whose refresh already
	// started (it has a marker) must finish it, whatever its tables say
	// now: some of its data may already be gone.
	var errs []error
	for _, d := range defs {
		if _, ok := cause[d.name]; !ok {
			continue
		}
		sh, err := shapeOf(d.p)
		if err != nil {
			errs = append(errs, fmt.Errorf("engine: %w", err))
			continue
		}
		_, resuming := markers[d.name]
		for _, failure := range unresettable(d.name, cause[d.name], sh, resuming) {
			errs = append(errs, fmt.Errorf("engine: %w", failure))
		}
	}
	if len(errs) > 0 {
		return nil, errors.Join(errs...)
	}

	// Then mark.
	for _, d := range defs {
		c, ok := cause[d.name]
		if !ok {
			continue
		}
		if _, ok := markers[d.name]; ok {
			continue
		}
		ck := checkpoints{buckets[d.name]}
		base, err := ck.highest(ctx)
		if err != nil {
			return nil, fmt.Errorf("engine: pipeline %s: full refresh: %w", d.name, err)
		}
		m, err := ck.writeMarker(ctx, refreshMarker{Base: base, Cause: c, Time: time.Now().UTC()})
		if err != nil {
			return nil, fmt.Errorf("engine: pipeline %s: full refresh: %w", d.name, err)
		}
		markers[d.name] = m
	}
	return markers, nil
}

// unresettable returns an error for every sink, and every protected table,
// that keeps the pipeline from being refreshed. A refresh that is resuming
// ignores protection: it has already started to drop data.
func unresettable(name, cause string, shape shape, resuming bool) []error {
	var errs []error
	for _, table := range shape.tables {
		if table.protected && !resuming {
			errs = append(errs, fmt.Errorf("%w: full refresh of pipeline %s (%s): table %s sets %s = false, and a full refresh would drop "+
				"the history it keeps; remove the property from the table's definition to allow a full refresh",
				ErrRefreshRefused, name, cause, table.name, plan.ResetAllowedProperty))
		}
		for _, sink := range table.sinks {
			if sink.reset == nil {
				errs = append(errs, fmt.Errorf("full refresh of pipeline %s (%s): table %s: sink %s cannot be reset: implement stream.ResettableSink",
					name, cause, table.name, sink.name))
			}
		}
	}
	return errs
}

// waitRefreshes waits until every upstream that is refreshed in this Run
// has finished its refresh, so that this pipeline never reads an upstream
// table that is about to be dropped.
func (r *runner) waitRefreshes(ctx context.Context) error {
	for _, up := range r.upstreams {
		select {
		case <-ctx.Done():
			return context.Cause(ctx)
		case <-up.refreshDone:
		}
		if ctx.Err() != nil {
			return context.Cause(ctx)
		}
		if !up.refreshOK {
			return permanent(fmt.Errorf("%w: %s did not finish its full refresh", ErrUpstreamFailed, up.def.name))
		}
	}
	return nil
}

// markRefreshDone releases the pipelines that wait for this one's refresh.
func (r *runner) markRefreshDone(ok bool) {
	r.refreshOnce.Do(func() {
		r.refreshOK = ok
		close(r.refreshDone)
	})
}

// fullRefresh does the refresh in r.refresh: it resets the extra sinks,
// drops the tables, deletes the checkpoints and then the marker. Every step
// can be repeated, so a refresh interrupted at any point is finished by the
// next start.
func (r *runner) fullRefresh(ctx context.Context, sh shape) error {
	m := *r.refresh
	if err := r.ckpt.writeBase(ctx, m.Base); err != nil {
		return fmt.Errorf("full refresh: %w", err)
	}
	for _, t := range sh.tables {
		for _, k := range t.sinks {
			if k.reset == nil { // checked by planRefresh
				return permanent(fmt.Errorf("full refresh: table %s: sink %s cannot be reset: implement stream.ResettableSink", t.name, k.name))
			}
			if err := guard("sink "+k.name+": reset", func() error { return k.reset(ctx) }); err != nil {
				return fmt.Errorf("full refresh: table %s: reset sink %s: %w", t.name, k.name, err)
			}
		}
	}
	if err := r.hook(hookRefreshAfterSinks, m.Base); err != nil {
		return err
	}
	for _, t := range sh.tables {
		if err := r.e.cfg.tables.drop(ctx, t.location); err != nil {
			return fmt.Errorf("full refresh: drop table %s: %w", t.name, err)
		}
		// The quarantine table is part of the table: a refresh that kept
		// it would leave rows from epochs that no longer exist. Dropping
		// one that was never written is not an error.
		if location := QuarantineLocation(t.location); location != "" {
			if err := r.e.cfg.tables.drop(ctx, location); err != nil {
				return fmt.Errorf("full refresh: drop quarantine table %s: %w", QuarantineName(t.name), err)
			}
		}
	}
	r.quarantine = nil
	if err := r.hook(hookRefreshAfterDrop, m.Base); err != nil {
		return err
	}
	if err := r.ckpt.clear(ctx); err != nil {
		return fmt.Errorf("full refresh: delete checkpoints: %w", err)
	}
	if err := r.ckpt.deleteMarker(ctx); err != nil {
		return fmt.Errorf("full refresh: %w", err)
	}
	if r.def.fullRefresh {
		r.e.mu.Lock()
		r.def.refreshed = true // FullRefresh applies to one Run only
		r.e.mu.Unlock()
	}
	r.refresh = nil
	r.refreshCause, r.refreshedAt = m.Cause, m.Base
	r.ev.emit(Event{Type: EventFullRefresh, Epoch: m.Base, Cause: m.Cause,
		Message: fmt.Sprintf("sinks reset, tables dropped, checkpoints deleted; epochs continue after %d", m.Base)})
	return nil
}

// refreshDecisions turns the decisions of the tables a full refresh reset
// into full_refresh, with the refresh's cause ("requested" or
// "upstream <pipeline>") as the reason.
func refreshDecisions(ds []TableChange, cause string) []TableChange {
	reason := "full refresh requested"
	if up, ok := strings.CutPrefix(cause, "upstream "); ok {
		reason = "full refresh of upstream " + up
	}
	out := make([]TableChange, len(ds))
	for i, d := range ds {
		out[i] = TableChange{Table: d.Table, Decision: DecisionFullRefresh, Reason: reason, Action: ActionFullRefresh, Category: d.Category}
	}
	return out
}
