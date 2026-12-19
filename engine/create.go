package engine

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"

	"github.com/uhstray-io/stream/storage"
)

// ErrRestartNeeded means a pipeline cannot be added to the engine while it
// serves: the engine has to start again with the pipeline among those it
// is given.
var ErrRestartNeeded = errors.New("engine: a restart is needed to add the pipeline")

// Create adds a pipeline to an engine that serves updates with
// RunPipeline, as if the engine had started with it. It starts the engine,
// as RunPipeline does, if it has not started. Create runs no update and
// writes nothing: the first update of the pipeline compiles it and starts
// from its checkpoints, which exist when a pipeline of the same name ran
// before.
//
// The pipeline is checked first, as Add and Start check one: that it
// builds, that its name is new, that its tables have their locations to
// themselves, that the pipelines it depends on exist and that the
// dependencies have no cycle. Then, as for Replace, that its columns
// resolve against the sources as they are. On any error, and when ctx ends
// while Create waits, nothing has changed.
//
// Create waits for the running updates of the pipelines it reads from and
// of those that read its tables, and holds them back while it checks the
// definition. Updates of other pipelines go on.
//
// Create refuses, with ErrUpstreamRefreshPending, a pipeline that reads
// from one with a full refresh pending: run that update first. It refuses
// the FullRefresh option; run the first update with RunOptions.FullRefresh
// instead. A full refresh that a crash interrupted under the pipeline's
// name is finished by its first update, which Create refuses with
// ErrRestartNeeded when other pipelines already read the pipeline's tables,
// since they would have to refresh too. An engine with a MemoryLimit or
// StateOnDisk returns ErrRestartNeeded too, because the limit was divided
// among the pipelines it started with.
//
// The engine does not store definitions. A process that starts again must
// be given the pipeline. Do not call Create from a callback of the engine:
// it may wait for the update that called it.
func (engine *Engine) Create(ctx context.Context, pipeline Pipeline, opts ...PipelineOption) error {
	if isNil(pipeline) {
		return errors.New("engine: Create: nil pipeline")
	}
	if err := engine.create(ctx, pipeline, opts); err != nil {
		return fmt.Errorf("create pipeline %s: %w", pipeline.Name(), err)
	}
	return nil
}

func (engine *Engine) create(ctx context.Context, pipeline Pipeline, opts []PipelineOption) error {
	if engine.cfg.memoryLimit != 0 || engine.cfg.stateScratch != "" {
		return fmt.Errorf("%w: the engine's MemoryLimit was divided among the pipelines it started with. "+
			"Save the pipeline's definition and restart the engine to add it", ErrRestartNeeded)
	}
	def := &pipelineDef{name: pipeline.Name(), p: pipeline, trigger: Triggered()}
	for _, opt := range opts {
		opt(def)
	}
	if def.fullRefresh {
		return errors.New("FullRefresh cannot be given to a new pipeline: run its first update with RunOptions.FullRefresh")
	}
	if err := def.resolve(engine.cfg.lineage); err != nil {
		return err
	}
	shape, err := shapeOf(pipeline)
	if err != nil {
		return err
	}
	def.status = Status{Pipeline: def.name, Trigger: def.trigger.String(), State: StatePending}
	def.status.describe(shape)

	group, _, err := engine.enterFor(ctx, func(group *live) (*liveRunner, error) {
		if group.topo.runners[def.name] != nil {
			return nil, fmt.Errorf("a pipeline named %s was added already", def.name)
		}
		return nil, nil
	})
	if err != nil {
		return err
	}
	defer engine.leave()
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	defer context.AfterFunc(group.stop, func() { cancel(context.Cause(group.stop)) })()

	bucket, err := storage.Sub(group.root, def.name)
	if err != nil {
		return fmt.Errorf("checkpoints: %w", err)
	}
	marker, interrupted, err := checkpoints{bucket}.readMarker(ctx)
	if err != nil {
		return err
	}
	run := newRunner(engine, def, bucket, group.sem, group.runID)
	run.ev.history.held = group.hold.held
	run.markRefreshDone(true)
	runner := &liveRunner{r: run, turn: make(chan struct{}, 1)}
	if interrupted {
		run.refresh, runner.refreshPending = &marker, true
	}

	for {
		topo := engine.topologyOf(group)
		created, err := topo.with(runner, bucket)
		if err != nil {
			return err
		}
		affected := created.downstream(def.name)
		delete(affected, def.name)
		if interrupted && len(affected) > 0 {
			return fmt.Errorf("%w: a full refresh of the pipeline did not finish, and pipelines %v read its tables and would have to refresh too. "+
				"Restart the engine with the pipeline to finish it", ErrRestartNeeded, slices.Sorted(maps.Keys(affected)))
		}
		// The check reads the tables of the upstreams, and a full refresh
		// of one would drop them meanwhile.
		for _, upstream := range created.upstreams[def.name] {
			affected[upstream] = true
		}
		held, err := topo.takeTurns(ctx, affected)
		if err != nil {
			return err
		}
		placed, err := engine.place(ctx, group, topo, created, runner)
		held.release()
		if err != nil {
			return err
		}
		if placed {
			uses := make([]driveUse, 0, len(def.status.Tables))
			for _, written := range def.status.Tables {
				uses = append(uses, engine.tableUse(ctx, def, written.Name, written.Location))
			}
			engine.warnOfDrives(ctx, uses)
			return nil
		}
		// Another Create or a Replace was first. Check against what it
		// left.
	}
}

// with returns the topology with the pipeline of runner added at the end.
func (topo *topology) with(runner *liveRunner, bucket storage.Bucket) (*topology, error) {
	def := runner.r.def
	if topo.runners[def.name] != nil {
		return nil, fmt.Errorf("a pipeline named %s was added already", def.name)
	}
	defs := append(slices.Clone(topo.defs), def)
	upstreams, err := planDAG(defs)
	if err != nil {
		return nil, err
	}
	runners, buckets := maps.Clone(topo.runners), maps.Clone(topo.buckets)
	runners[def.name], buckets[def.name] = runner, bucket
	return &topology{defs: defs, upstreams: upstreams, runners: runners, buckets: buckets}, nil
}

// place checks that the new pipeline can run and puts created in place
// of topo. The caller holds the turns of every pipeline the new one reads
// from and of every one that reads it. It reports false, having changed
// nothing, when the topology is no longer topo.
func (engine *Engine) place(ctx context.Context, group *live, topo, created *topology, runner *liveRunner) (bool, error) {
	def := runner.r.def
	if engine.topologyOf(group) != topo {
		return false, nil
	}
	// The flags are set and cleared with the turns held, so this holds
	// until the turns are released, and after that the first update of
	// the new pipeline checks again.
	if err := engine.refreshPending(created, def.name); err != nil {
		return false, err
	}
	refresh := runner.r.refresh
	if err := engine.checkCompiles(ctx, created.buckets[def.name], runner.r.memory, refresh != nil, def); err != nil {
		return false, err
	}
	if ctx.Err() != nil {
		return false, context.Cause(ctx)
	}
	if refresh != nil {
		shape, err := shapeOf(def.p)
		if err != nil {
			return false, err
		}
		if err := errors.Join(unresettable(def.name, refresh.Cause, shape, true)...); err != nil {
			return false, err
		}
	}

	engine.mu.Lock()
	if group.topo != topo {
		engine.mu.Unlock()
		return false, nil
	}
	group.topo = created
	engine.defs = created.defs
	engine.byName[def.name] = def
	for _, one := range created.defs {
		one.status.Upstreams = created.upstreams[one.name]
	}
	engine.mu.Unlock()

	for down := range created.downstream(def.name) {
		// A pipeline with nothing committed may have been compiled
		// against the schema another writer had for these tables.
		if one := created.runners[down]; down != def.name && one.r.manifest == nil {
			one.ready = false
		}
	}
	engine.cfg.log.Info("engine: pipeline created", "pipeline", def.name)
	return true, nil
}
