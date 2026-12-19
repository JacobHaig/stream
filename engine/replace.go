package engine

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"

	"github.com/uhstray-io/stream/storage"
	"github.com/uhstray-io/stream/table"
)

// topology is the pipelines of a serving engine and what each depends on.
// It never changes: Replace puts another one in its place, under
// Engine.mu. So two reads of the same topology agree, and a caller that
// waited can tell whether the pipelines changed meanwhile.
type topology struct {
	defs      []*pipelineDef
	upstreams map[string][]string
	// runners and buckets are those of the pipelines in defs. Replace
	// keeps them; Create gives the new topology copies with one more.
	runners map[string]*liveRunner
	buckets map[string]storage.Bucket
}

// downstream returns name and every pipeline that depends on it, directly
// or not.
func (topo *topology) downstream(name string) map[string]bool {
	found := map[string]bool{name: true}
	for grew := true; grew; {
		grew = false
		for down, ups := range topo.upstreams {
			if !found[down] && slices.ContainsFunc(ups, func(upstream string) bool { return found[upstream] }) {
				found[down], grew = true, true
			}
		}
	}
	return found
}

func (engine *Engine) topologyOf(group *live) *topology {
	engine.mu.Lock()
	defer engine.mu.Unlock()
	return group.topo
}

// takeTurns takes the turns of the named pipelines. Every caller that
// holds more than one turn takes them here, in the order the pipelines
// were added, so two callers never wait for each other. Create adds a
// pipeline at the end, so the order of the others never changes.
func (topo *topology) takeTurns(ctx context.Context, names map[string]bool) (turns, error) {
	var held turns
	for _, def := range topo.defs {
		if !names[def.name] {
			continue
		}
		if err := takeTurn(ctx, topo.runners[def.name]); err != nil {
			held.release()
			return nil, err
		}
		held = append(held, topo.runners[def.name])
	}
	return held, nil
}

// turns are the pipelines whose turn the caller holds.
type turns []*liveRunner

// keep releases every turn but that of the runner it is given.
func (held turns) keep(kept *liveRunner) turns {
	for _, one := range held {
		if one != kept {
			<-one.turn
		}
	}
	return turns{kept}
}

func (held turns) release() {
	for _, one := range held {
		<-one.turn
	}
}

// Replace gives a serving engine a new definition for the pipeline named
// name. The next update of the pipeline compiles it and decides per table
// what it means for the stored data, exactly as a restart of the process
// with the new definition would. Replace itself runs no update and writes
// nothing.
//
// It waits for the running update of the pipeline, of every pipeline that
// depends on it before or after the change, and of those the new
// definition reads from. So no update runs under two definitions. Those
// pipelines start no update while the definition is checked, which takes as
// long as compiling it. Updates of other pipelines go on. An update that
// was waiting for its turn runs under the new definition.
//
// The definition is checked first: that it builds, that its tables have
// their locations to themselves, that the dependencies between the
// pipelines have no cycle, and, once the running updates have ended, that
// its columns resolve against the sources as they are. On any error, and
// when ctx ends while Replace waits, nothing has changed and the old
// definition stays in use.
//
// Two results of the check are not errors, because the next update has an
// answer for them. A definition whose input has no data yet is taken, and
// its updates wait for the data. One that drops, renames or narrows a
// stored column is taken too, and its next update fails unless it is a full
// refresh: call PlanChange first to know.
//
// To return to the old definition, Replace it again. That is safe after a
// failed update too, whatever that update had already written.
//
// The pipeline keeps its name, its checkpoints, its trigger and the
// options it was added with. A budget and a lineage setting that come from
// the definition follow it. A table that the new definition does not have
// keeps its data. The engine cannot compare the definitions of typed
// pipelines, so one may only replace another typed one, and only where a
// restart with it would be right.
//
// The engine does not store definitions. A process that starts again must
// be given the new one. Do not call Replace from a callback of the engine:
// it would wait for the update that called it.
func (engine *Engine) Replace(ctx context.Context, name string, pipeline Pipeline) error {
	if err := engine.replace(ctx, name, pipeline); err != nil {
		return fmt.Errorf("replace pipeline %s: %w", name, err)
	}
	return nil
}

func (engine *Engine) replace(ctx context.Context, name string, pipeline Pipeline) error {
	if isNil(pipeline) {
		return errors.New("nil pipeline")
	}
	if pipeline.Name() != name {
		return fmt.Errorf("the new definition is named %q: a pipeline's checkpoints are kept under its name, so it cannot change", pipeline.Name())
	}
	group, runner, err := engine.enter(ctx, name)
	if err != nil {
		return err
	}
	defer engine.leave()
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	defer context.AfterFunc(group.stop, func() { cancel(context.Cause(group.stop)) })()

	for {
		topo := engine.topologyOf(group)
		next, created, err := engine.redefined(topo, name, pipeline)
		if err != nil {
			return err
		}
		affected := topo.downstream(name)
		maps.Copy(affected, created.downstream(name))
		// The check reads the tables of the upstreams, and a full refresh
		// of one would drop them meanwhile.
		for _, upstream := range created.upstreams[name] {
			affected[upstream] = true
		}
		held, err := topo.takeTurns(ctx, affected)
		if err != nil {
			return err
		}
		added := engine.newTableUses(ctx, runner.r.def, next)
		swapped, err := engine.swap(ctx, group, runner, topo, created, next)
		held.release()
		if err != nil {
			return err
		}
		if swapped {
			engine.warnOfDrives(ctx, added)
			return nil
		}
		// Another Replace was first. Check against what it left.
	}
}

// redefined returns the definition of the named pipeline with another in its
// place, and the topology with it.
func (engine *Engine) redefined(topo *topology, name string, pipeline Pipeline) (*pipelineDef, *topology, error) {
	index := slices.IndexFunc(topo.defs, func(def *pipelineDef) bool { return def.name == name })
	engine.mu.Lock()
	next := *topo.defs[index]
	engine.mu.Unlock()
	if kindOfPipeline(next.p) != kindOfPipeline(pipeline) {
		return nil, nil, fmt.Errorf("a %s definition cannot replace a %s one: the engine could not tell what changed in its tables",
			kindOfPipeline(pipeline), kindOfPipeline(next.p))
	}
	next.p = pipeline
	if err := next.resolve(engine.cfg.lineage); err != nil {
		return nil, nil, err
	}
	defs := slices.Clone(topo.defs)
	defs[index] = &next
	upstreams, err := planDAG(defs)
	if err != nil {
		return nil, nil, err
	}
	return &next, &topology{defs: defs, upstreams: upstreams, runners: topo.runners, buckets: topo.buckets}, nil
}

func kindOfPipeline(pipeline Pipeline) string {
	if _, typed := pipeline.(typedPipeline); typed {
		return "typed"
	}
	return "dynamic"
}

// checkCompiles compiles the definition as the next update would, against
// what the checkpoints in bucket hold, and returns the error that update
// would fail with. A definition that compiles only from nothing is taken
// too: its next update has to be a full refresh. The caller holds the turns
// of the pipeline and of its upstreams, and so the pipeline's part of the
// memory limit, which memory is.
func (engine *Engine) checkCompiles(ctx context.Context, bucket storage.Bucket, memory *pipelineMemory, refreshing bool, next *pipelineDef) error {
	ctx = engine.pipelineContext(ctx, next)
	// Compiling reads samples of the sources.
	if err := memory.admit(ctx, memory.need(1, false)); err != nil {
		return err
	}
	defer memory.release()
	ctx = memory.sharing(ctx, 1)
	trial := &runner{e: engine, def: next, ckpt: checkpoints{bucket}}
	fromNothing := func() error { return trial.compiles(ctx, checkpointState{}) }
	if refreshing {
		return fromNothing()
	}
	stored, err := trial.readCheckpoint(ctx)
	if err != nil {
		return err
	}
	refused := trial.compiles(ctx, stored)
	if refused == nil || ctx.Err() != nil || !stored.committed || fromNothing() != nil {
		return refused
	}
	return nil
}

// compiles returns the error that start would fail with when it compiles
// the definition on top of stored, nil if it would run or wait for input.
func (run *runner) compiles(ctx context.Context, stored checkpointState) error {
	probe := &inputProbe{}
	_, err := compile(ctx, run.def.p, run.inputSchemas(stored.offsets, probe), stored.meta)
	if err == nil {
		return nil
	}
	err = run.compileError(err, probe)
	var waits *waitingError
	if errors.As(err, &waits) {
		return nil
	}
	return err
}

// swap checks that the new definition can run and puts it in place. The
// caller holds the turns of every pipeline it affects. It reports false,
// having changed nothing, when the topology is no longer the one the
// definition was placed in.
func (engine *Engine) swap(ctx context.Context, group *live, runner *liveRunner, topo, created *topology, next *pipelineDef) (bool, error) {
	if engine.topologyOf(group) != topo {
		return false, nil
	}
	if err := engine.checkCompiles(ctx, topo.buckets[next.name], runner.r.memory, runner.r.refresh != nil, next); err != nil {
		// The tables of an upstream whose refresh failed may be gone.
		return false, errors.Join(err, engine.refreshPending(created, next.name))
	}
	if ctx.Err() != nil {
		return false, context.Cause(ctx)
	}
	shape, err := shapeOf(next.p)
	if err != nil {
		return false, err
	}
	if refresh := runner.r.refresh; refresh != nil {
		// A full refresh is due, and every sink has to take part in it.
		if err := errors.Join(unresettable(next.name, refresh.Cause, shape, true)...); err != nil {
			return false, err
		}
	}

	engine.mu.Lock()
	if group.topo != topo {
		engine.mu.Unlock()
		return false, nil
	}
	old := runner.r.def
	next.refreshed, next.status = old.refreshed, old.status
	next.status.describe(shape)
	group.topo = created
	engine.defs, engine.byName[next.name] = created.defs, next
	for _, def := range created.defs {
		def.status.Upstreams = created.upstreams[def.name]
	}
	engine.mu.Unlock()

	engine.forgetHints(old)
	runner.redefine(next)
	for down := range created.downstream(next.name) {
		// A pipeline with nothing committed may be compiled against the
		// schema the old definition had for its tables.
		if one := created.runners[down]; one.r.manifest == nil {
			one.ready = false
		}
	}
	engine.cfg.log.Info("engine: pipeline definition replaced", "pipeline", next.name)
	return true, nil
}

// redefine makes the runner start from the checkpoints with def at its
// next update. The caller holds its turn. What start does not set itself,
// and describes the old definition, is dropped here.
func (one *liveRunner) redefine(def *pipelineDef) {
	run := one.r
	one.ready = false
	run.replaceGraph(nil)
	if !run.def.budget.Equal(def.budget) {
		run.setBudgets(nil)
	}
	run.def = def
	run.seen, run.compileAt, run.quarantine = nil, nil, nil
	run.waiting, run.waitLog = "", waitLog{}
	run.pending, run.ingestion, run.reads, run.staged = nil, nil, nil, nil
}

// describe changes the status of a pipeline to that of a definition with
// these tables. A table that stays keeps its totals.
func (status *Status) describe(shape shape) {
	tables := make([]TableStatus, 0, len(shape.tables))
	for _, table := range shape.tables {
		described := TableStatus{Name: table.name, Location: table.location}
		if index := slices.IndexFunc(status.Tables, func(known TableStatus) bool {
			return known.Name == table.name && known.Location == table.location
		}); index >= 0 {
			described = status.Tables[index]
		}
		tables = append(tables, described)
	}
	status.Tables = tables
	if status.Waiting != "" {
		status.Waiting, status.State = "", StatePending
	}
}

// forgetHints drops the schemas a definition had compiled for its tables.
func (engine *Engine) forgetHints(def *pipelineDef) {
	shape, err := shapeOf(def.p)
	if err != nil {
		return // it built when it was added; a stale hint is only a hint
	}
	engine.hintMu.Lock()
	defer engine.hintMu.Unlock()
	for _, dropped := range shape.tables {
		delete(engine.hints, table.NormalizeLocation(dropped.location))
	}
}
