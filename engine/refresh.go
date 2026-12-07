package engine

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/uhstray-io/stream/internal/dataflow"
	"github.com/uhstray-io/stream/storage"
)

// planRefresh decides which pipelines are refreshed in this Run, checks that
// they can be, and writes their refresh markers. It returns the marker of
// each refreshed pipeline.
//
// A pipeline is refreshed when FullRefresh asked for it (on the first Run
// only), when it has a marker left by an unfinished refresh, or when one of
// its upstreams, direct or not, is refreshed (the cascade): a downstream
// pipeline's state and offsets describe the old upstream tables.
//
// The checks come before any marker is written, so a refresh that cannot be
// done touches nothing. All markers are written before any pipeline starts
// to destroy data, so after a crash every pipeline of the cascade finishes
// its refresh, even one that had not started yet.
func planRefresh(ctx context.Context, buckets map[string]storage.Bucket, defs []*pipelineDef, ups map[string][]string) (map[string]refreshMarker, error) {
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
		case d.fullRefresh && !d.refreshed:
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

	// Validate first: every extra sink must be able to reset.
	var errs []error
	for _, d := range defs {
		if _, ok := cause[d.name]; !ok {
			continue
		}
		g, err := d.p.Build()
		if err != nil {
			errs = append(errs, fmt.Errorf("engine: %w", err))
			continue
		}
		for _, t := range g.Tables() {
			for _, s := range t.Sinks() {
				if _, ok := s.(dataflow.Resetter); !ok {
					errs = append(errs, fmt.Errorf("engine: full refresh of pipeline %s (%s): table %s: sink %s cannot be reset: implement stream.ResettableSink",
						d.name, cause[d.name], t.Name(), s.Name()))
				}
			}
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
func (r *runner) fullRefresh(ctx context.Context, g *dataflow.Graph) error {
	m := *r.refresh
	if err := r.ckpt.writeBase(ctx, m.Base); err != nil {
		return fmt.Errorf("full refresh: %w", err)
	}
	for _, t := range g.Tables() {
		for _, s := range t.Sinks() {
			rs, ok := s.(dataflow.Resetter)
			if !ok { // checked by planRefresh
				return permanent(fmt.Errorf("full refresh: table %s: sink %s cannot be reset: implement stream.ResettableSink", t.Name(), s.Name()))
			}
			if err := guard("sink "+s.Name()+": reset", func() error { return rs.Reset(ctx) }); err != nil {
				return fmt.Errorf("full refresh: table %s: reset sink %s: %w", t.Name(), s.Name(), err)
			}
		}
	}
	if err := r.hook(hookRefreshAfterSinks, m.Base); err != nil {
		return err
	}
	for _, t := range g.Tables() {
		if err := r.e.cfg.tables.drop(ctx, t.Location()); err != nil {
			return fmt.Errorf("full refresh: drop table %s: %w", t.Name(), err)
		}
	}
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
		r.def.refreshed = true // FullRefresh applies to one Run only
	}
	r.refresh = nil
	r.ev.emit(Event{Type: EventFullRefresh, Epoch: m.Base, Cause: m.Cause,
		Message: fmt.Sprintf("sinks reset, tables dropped, checkpoints deleted; epochs continue after %d", m.Base)})
	return nil
}
