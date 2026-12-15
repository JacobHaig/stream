package engine

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"

	"github.com/uhstray-io/stream/plan"
	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/table"
)

// waitingError is returned by start when a dynamic pipeline cannot compile
// yet because its input is not there: a source or an upstream table has no
// data, or lacks a column the pipeline uses. The pipeline waits (it does
// not fail) and compiles again on the next poll.
type waitingError struct {
	reason string
	err    error
}

func (w *waitingError) Error() string { return w.reason }
func (w *waitingError) Unwrap() error { return w.err }

// inputProbe records the sources of a compile whose schema can grow.
type inputProbe struct {
	mu       sync.Mutex
	evolving []string
}

func (p *inputProbe) record(name string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if !slices.Contains(p.evolving, name) {
		p.evolving = append(p.evolving, name)
	}
}

func noColumns(s *row.Schema) bool { return s == nil || s.Len() == 0 }

// inputSchemas is the schema function of a compile. It binds each source
// against its schema at offsets (see sourceSchemas), with two additions
// for inputs that have no data yet:
//
//   - a source that can grow, with nothing committed and no columns in its
//     initial sample, is bound against the data there is now (the schema at
//     its latest offset);
//   - a table of another pipeline of this engine that has no commits is
//     bound against the schema that pipeline compiled for it.
//
// An input that still has no columns is bound as an empty schema, so that
// binding reports the missing columns.
func (r *runner) inputSchemas(offsets map[string][]byte, probe *inputProbe) sourceSchemaFunc {
	base := sourceSchemas(offsets)
	return func(ctx context.Context, src plan.Source) (*row.Schema, error) {
		sch, err := base(ctx, src)
		if err != nil {
			return nil, err
		}
		if s := r.seen[src.Name()]; s != nil {
			sch = s // read at run time, newer than the source's own answer
		}
		ss, evolving := src.(schemaSource)
		if evolving && noColumns(sch) && offsets[src.Name()] == nil {
			to, err := src.Latest(ctx, nil)
			if err != nil {
				return nil, err
			}
			if to != nil {
				if now, err := ss.SchemaAt(ctx, to); err != nil {
					return nil, err
				} else if !noColumns(now) {
					sch = now
				}
			}
		}
		if noColumns(sch) {
			if loc, ok := sourceTableLocation(src); ok {
				if h := r.e.hint(loc); h != nil {
					sch, evolving = h, true
				}
			}
		}
		if probe != nil && evolving {
			probe.record(src.Name())
		}
		if sch == nil && evolving {
			sch = row.MustSchema()
		}
		return sch, nil
	}
}

// latestSchemas is the schema function of the second try of a compile
// that has to wait. It binds every source that can grow against the data
// there is now, the schema at its latest offset, and leaves the rest to
// inputSchemas.
//
// The first try binds against the committed schema, so that the compiled
// tables describe the data the stored tables hold. A pipeline that cannot
// compile holds nothing it has to describe, and its committed offsets
// stay where they are for as long as it waits, so that schema is a moment
// of the past that never moves: binding against it is what made a
// pipeline wait forever for a column that had already arrived.
func (r *runner) latestSchemas(offsets map[string][]byte) sourceSchemaFunc {
	base := r.inputSchemas(offsets, nil)
	return func(ctx context.Context, src plan.Source) (*row.Schema, error) {
		grows, ok := src.(schemaSource)
		if !ok {
			return base(ctx, src)
		}
		// From the committed offset, so that this lists only the input
		// nobody has read. A service checks its sources this way at every
		// trigger anyway.
		latest, err := src.Latest(ctx, offsets[src.Name()])
		if err != nil {
			return nil, err
		}
		if latest != nil {
			now, err := grows.SchemaAt(ctx, latest)
			if err != nil {
				return nil, err
			}
			if !noColumns(now) {
				return now, nil
			}
		}
		return base(ctx, src)
	}
}

// compileWaiting is that second try. waitErr is the verdict of the first
// one: compileWaiting returns the program when the data there is now does
// compile, and leaves the verdict standing when it does not.
func (r *runner) compileWaiting(ctx context.Context, offsets map[string][]byte, meta map[string]tableMeta, waitErr error) (*program, error) {
	var waits *waitingError
	if !errors.As(waitErr, &waits) {
		return nil, waitErr
	}
	prog, err := compile(ctx, r.def.p, r.latestSchemas(offsets), meta)
	if err != nil {
		return nil, waitErr
	}
	return prog, nil
}

// compileError classifies an error of compile. A pipeline whose only
// problems are columns of inputs that have no columns yet waits for data
// (plan.ErrNoColumnsYet). A Continuous pipeline whose problems are all
// unknown columns of inputs that can still grow waits too, with the
// suggested name, since the column may arrive. Other binding errors are
// permanent; anything else (storage errors) is retried.
func (r *runner) compileError(err error, probe *inputProbe) error {
	if errors.Is(err, plan.ErrContract) {
		// A contract failure is deterministic: the same plan breaks the
		// same promise every time, so retrying only repeats it.
		return permanent(err)
	}
	bes := bindErrors(err)
	if len(bes) == 0 {
		return err
	}
	columns := !slices.ContainsFunc(bes, func(be *plan.BindError) bool { return be.Column == "" })
	switch {
	case errors.Is(err, plan.ErrNoColumnsYet),
		r.def.trigger.continuous && columns && len(probe.evolving) > 0:
		return &waitingError{waitingReason(bes), err}
	}
	return permanent(err)
}

// waitingReason words the binding errors of a waiting pipeline, such as
// "waiting for column user_id from source raw (table silver)" or
// "waiting: unknown column usr_id in table views (did you mean user_id?)".
func waitingReason(bes []*plan.BindError) string {
	var parts []string
	for _, be := range bes {
		var s string
		switch {
		case be.InputEmpty:
			s = fmt.Sprintf("waiting for column %s from source %s", be.Column, be.Input)
			if be.Table != "" {
				s += fmt.Sprintf(" (table %s)", be.Table)
			}
		case be.Column != "":
			s = "waiting: unknown column " + be.Column
			if be.Table != "" {
				s += " in table " + be.Table
			}
			if be.Input != "" {
				s += " from " + be.Input
			}
			if be.Suggestion != "" {
				s += fmt.Sprintf(" (did you mean %s?)", be.Suggestion)
			}
		default:
			s = "waiting: " + strings.TrimPrefix(be.Error(), "plan: ")
		}
		if !slices.Contains(parts, s) {
			parts = append(parts, s)
		}
	}
	return strings.Join(parts, "; ")
}

// bindErrors returns the binding errors in err's tree.
func bindErrors(err error) []*plan.BindError {
	var out []*plan.BindError
	var walk func(error)
	walk = func(e error) {
		if be, ok := e.(*plan.BindError); ok {
			out = append(out, be)
			return
		}
		switch u := e.(type) {
		case interface{ Unwrap() []error }:
			for _, x := range u.Unwrap() {
				walk(x)
			}
		case interface{ Unwrap() error }:
			if x := u.Unwrap(); x != nil {
				walk(x)
			}
		}
	}
	walk(err)
	return out
}

// setWaiting records why the pipeline waits ("" when it no longer does),
// with an event when the reason changes.
func (r *runner) setWaiting(reason string) {
	if reason == r.waiting {
		return
	}
	r.waiting = reason
	if reason == "" {
		r.ev.emit(Event{Type: EventWaiting, Message: "input is ready: compiled"})
	} else {
		r.ev.emit(Event{Type: EventWaiting, Message: reason})
	}
	r.e.setStatus(r.def, func(s *Status) {
		s.Waiting = reason
		if reason != "" {
			s.State = StateWaiting
		}
	})
}

// waitLog spaces out what a pipeline that keeps waiting writes to its
// event log. A waiting pipeline is asked again at every trigger, which is
// how it notices its input promptly, and each of those runs wrote its
// start and its end to the log, so a pipeline that waited a day left a
// day of identical runs behind it, one event file each.
//
// A run that waits is written when the wait starts, when its reason
// changes, and then at the 2nd, 4th, 8th, 16th … run of the same reason.
// A wait of n runs so costs log2(n) runs in the log, and the log still
// shows that the pipeline is alive and what it waits for. The runs in
// between write nothing at all: the status, which no log holds, is what
// says a pipeline waits right now.
type waitLog struct {
	reason string
	runs   uint64 // runs that ended in this wait, the current one included
	next   uint64 // the run of this wait to write
}

// quiet reports whether the run that is about to end waiting for reason
// writes nothing. repeat answers the same for the run that just did.
func (waits *waitLog) quiet(reason string) bool {
	return reason != "" && reason == waits.reason && waits.runs+1 < waits.next
}

// repeat counts a run that ended waiting for reason and reports whether
// it writes nothing.
func (waits *waitLog) repeat(reason string) bool {
	if reason != waits.reason {
		*waits = waitLog{reason: reason, next: 1}
	}
	waits.runs++
	if waits.runs < waits.next {
		return true
	}
	waits.next = 2 * waits.runs
	return false
}

// ended forgets the wait, so that the next one is written at once.
func (waits *waitLog) ended() { *waits = waitLog{} }

// hint returns the schema another pipeline of this engine compiled for
// the table at location, nil if none.
func (e *Engine) hint(location string) *row.Schema {
	e.hintMu.Lock()
	defer e.hintMu.Unlock()
	return e.hints[table.NormalizeLocation(location)]
}

// publish makes the compiled schemas of a pipeline's tables available to
// the pipelines that read them.
func (e *Engine) publish(tables []*plan.TableInfo) {
	e.hintMu.Lock()
	defer e.hintMu.Unlock()
	if e.hints == nil {
		e.hints = map[string]*row.Schema{}
	}
	for _, t := range tables {
		if t.Location != "" && t.Schema != nil {
			e.hints[table.NormalizeLocation(t.Location)] = t.Schema
		}
	}
}
