package schedule

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strconv"
	"time"

	"github.com/uhstray-io/stream/engine"
	"github.com/uhstray-io/stream/observe"
)

// DefaultPool is the compute pool of a pipeline added without Compute.
const DefaultPool = "default"

// ComputePool declares a compute pool and how many updates of its
// pipelines run at once. 0 sets no limit beyond MaxConcurrentUpdates. A
// pipeline whose pool was never declared runs with no pool limit.
//
// An update takes a slot of its pool before it takes one of the service,
// so a full pool holds only its own pipelines back.
func ComputePool(name string, maxConcurrentUpdates int) Option {
	return func(cfg *config) {
		if cfg.pools == nil {
			cfg.pools = map[string]int{}
		}
		cfg.pools[name] = max(maxConcurrentUpdates, 0)
		if !slices.Contains(cfg.poolOrder, name) {
			cfg.poolOrder = append(cfg.poolOrder, name)
		}
	}
}

// Compute puts the pipeline in a compute pool. The default is DefaultPool.
func Compute(pool string) PipelineOption {
	return func(pipeline *pipe) { pipeline.compute = pool }
}

// definition is a pipeline's definition with what the service derives
// from it, kept while a run uses another one.
type definition struct {
	pipeline engine.Pipeline
	info     *observe.PipelineInfo
	trigger  Trigger
	deferred bool
}

// Change is a change of a pipeline's settings while the service runs. A
// field left at its zero value keeps that setting.
type Change struct {
	// Trigger is the pipeline's new trigger as configured. A freshness
	// mode that takes the triggering over still does, as it does at
	// start. A once trigger can neither be given nor replaced.
	Trigger *Trigger
	// Compute moves the pipeline to another compute pool. A running or
	// queued update keeps the slot it holds; the next one waits for a slot
	// of the new pool.
	Compute string
	// Policy is the pipeline's new update timeout, retries and priority.
	// A running update keeps the timeout it started with.
	Policy *Policy
	// Definition replaces the pipeline's definition, as Replace does,
	// and queues one update with Reason, a full refresh with FullRefresh.
	// It needs the pipeline idle: see Wait.
	Definition  engine.Pipeline
	Reason      string
	FullRefresh bool
	// Settings is the content hash of the pipeline's effective settings
	// after the change. Every later update records it
	// (observe.Update.SettingsHash), except a run with its own settings.
	Settings string
	// Actor names who asked for the change, such as the name of the API
	// token used. The change's events and its update record it.
	Actor string
	// Commit persists the change, such as the file of saved settings.
	// Change calls it when every check passed and, for a definition, the
	// engine has the new one, but before anything of the change is used
	// or shown. An error from Commit cancels the whole change. With a
	// definition, Commit runs under the reservation: no update can start
	// before it returns.
	Commit func() error
	// Wait makes a change of definition wait for the pipeline's next
	// idle point, until ctx ends, instead of returning ErrBusy at once.
	// While it waits, the pipeline starts no update of its own; a full
	// refresh, or an update a person queued, still goes first.
	Wait bool
}

// Change applies a change of a pipeline's settings: all of it or nothing.
// It returns the id of the update that applies a new definition, or 0.
// The trigger, the pool and the settings hash change together, after
// Commit, so a failure at any step leaves the pipeline as it was.
func (service *Service) Change(ctx context.Context, name string, change Change) (int64, error) {
	if change.Trigger != nil {
		if err := checkTrigger(name, *change.Trigger); err != nil {
			return 0, err
		}
	}
	if change.Definition == nil || reflect.ValueOf(change.Definition).Kind() == reflect.Pointer && reflect.ValueOf(change.Definition).IsNil() {
		return 0, service.changeSettings(name, change)
	}
	if change.Definition.Name() != name {
		return 0, fmt.Errorf("schedule: expected pipeline %q, got %q", name, change.Definition.Name())
	}
	var target *pipe
	var err error
	if change.Wait {
		target, err = service.reserveWait(ctx, name)
	} else {
		target, err = service.reserve(name, false)
	}
	if err != nil {
		return 0, err
	}
	defer service.unreserve(target)
	if err := context.Cause(ctx); err != nil {
		return 0, err
	}
	service.mu.Lock()
	configured := target.configured
	service.mu.Unlock()
	if configured.Kind() == "once" {
		return 0, errors.New("schedule: cannot change the trigger of a once pipeline")
	}
	if change.Trigger != nil {
		configured = *change.Trigger
	}
	swapped, err := service.swapReserved(ctx, target, change.Definition, configured, change.Commit)
	if err != nil {
		return 0, err
	}
	service.mu.Lock()
	service.install(target, swapped.next, swapped.graph, swapped.owner)
	target.configured = configured
	moved := change.Compute != "" && change.Compute != target.pool()
	if change.Compute != "" {
		target.compute = change.Compute
	}
	policyChanged := service.changePolicy(target, change.Policy)
	target.gaveUp = "" // a settings change starts a pipeline that stopped retrying
	if change.Settings != "" {
		target.settings = change.Settings
	}
	reason := change.Reason
	if reason == "" {
		reason = "settings changed"
	}
	updateID := service.queueReserved(target, reason, change.FullRefresh, change.Actor)
	service.rec.Register(target.info, target.trig.String())
	service.mu.Unlock()
	service.changed(name, change, moved, policyChanged)
	return updateID, nil
}

// checkTrigger checks a trigger given to a running pipeline.
func checkTrigger(name string, trigger Trigger) error {
	switch {
	case trigger.Kind() == "once":
		return errors.New("schedule: a once trigger cannot be set on a running pipeline")
	case trigger.kind == "every" && trigger.interval <= 0:
		return fmt.Errorf("schedule: pipeline %s: every needs a positive interval", name)
	case trigger.kind == "cron" && (trigger.cron == nil || trigger.cron.Next(time.Now()).IsZero()):
		return fmt.Errorf("schedule: pipeline %s: the cron trigger matches no time in the next five years, so it would never run", name)
	}
	return nil
}

// changeSettings applies a change that keeps the definition: no update
// needs to run, so the pipeline need not be idle.
func (service *Service) changeSettings(name string, change Change) error {
	// adjust gives the trigger its freshness adjustment against the
	// definition installed now (with Service.mu held).
	adjust := func(target *pipe) (*pipe, error) {
		next := &pipe{name: name, info: target.info, configured: *change.Trigger, trig: *change.Trigger,
			fresh: target.fresh, dependsOn: target.dependsOn}
		return next, next.applyFreshness()
	}
	service.mu.Lock()
	target, err := service.get(name)
	if err != nil {
		service.mu.Unlock()
		return err
	}
	var graph *Service
	if change.Trigger != nil {
		if target.configured.Kind() == "once" {
			service.mu.Unlock()
			return errors.New("schedule: cannot change the trigger of a once pipeline")
		}
		next, err := adjust(target)
		if err == nil {
			graph, _, err = service.replan(next)
		}
		if err != nil {
			service.mu.Unlock()
			return err
		}
	}
	generation := target.generation
	service.mu.Unlock()
	if graph != nil && service.cfg.validateFreshnessOnReplace {
		warnings, err := graph.CheckFreshness()
		for _, warning := range warnings {
			service.cfg.log.Warn(warning)
		}
		if err != nil {
			return err
		}
	}
	if change.Commit != nil {
		if err := change.Commit(); err != nil {
			return err
		}
	}

	service.mu.Lock()
	if change.Trigger != nil {
		next, err := adjust(target)
		if err != nil && target.generation != generation {
			// A deploy installed another definition since the check, and
			// its freshness declarations refuse the trigger.
			service.mu.Unlock()
			return err
		}
		target.configured = *change.Trigger
		target.trig, target.deferred = next.trig, next.deferred
		if target.base != nil {
			// The definition a run uses for itself keeps the new trigger
			// when the pipeline's own comes back.
			target.base.trigger, target.base.deferred = next.trig, next.deferred
		}
		service.rec.Register(target.info, target.trig.String())
	}
	moved := change.Compute != "" && change.Compute != target.pool()
	if change.Compute != "" {
		target.compute = change.Compute
	}
	policyChanged := service.changePolicy(target, change.Policy)
	target.gaveUp = "" // a settings change starts a pipeline that stopped retrying
	if change.Settings != "" {
		target.settings = change.Settings
	}
	service.wakeLocked(target)
	service.mu.Unlock()
	service.changed(name, change, moved, policyChanged)
	return nil
}

// changePolicy gives the pipeline a new policy (with Service.mu held) and
// reports whether it changed.
func (service *Service) changePolicy(target *pipe, policy *Policy) bool {
	if policy == nil || target.policy.Equal(*policy) {
		return false
	}
	target.policy = policy.clone()
	return true
}

// changed records the events of a change.
func (service *Service) changed(name string, change Change, moved, policyChanged bool) {
	if change.Trigger != nil {
		service.rec.ActionEvent(name, change.Actor, "settings_changed", "info", "trigger set to "+change.Trigger.String())
	}
	if moved {
		service.rec.ActionEvent(name, change.Actor, "settings_changed", "info", "compute pool set to "+change.Compute)
	}
	if policyChanged {
		service.rec.ServiceEvent(name, "settings_changed", "info", "policy set to "+change.Policy.String())
	}
}

// reserveWait takes the reservation of the pipeline at its next idle
// point, or returns ErrBusy when ctx ends first. While it waits, the
// pipeline starts no update of its own (see pipe.yielding).
func (service *Service) reserveWait(ctx context.Context, name string) (*pipe, error) {
	service.mu.Lock()
	target, err := service.get(name)
	if err != nil {
		service.mu.Unlock()
		return nil, err
	}
	target.wanted++
	if target.yield != nil {
		// An update of its own runs: end it at the next epoch boundary.
		close(target.yield)
		target.yield = nil
	}
	service.mu.Unlock()
	defer func() {
		service.mu.Lock()
		target.wanted--
		service.wakeLocked(target)
		service.mu.Unlock()
	}()
	ticker := time.NewTicker(20 * time.Millisecond)
	defer ticker.Stop()
	for {
		reserved, err := service.reserve(name, true)
		if !errors.Is(err, ErrBusy) {
			return reserved, err
		}
		select {
		case <-ctx.Done():
			return nil, fmt.Errorf("%w: %w", err, context.Cause(ctx))
		case <-ticker.C:
		}
	}
}

// yielding reports whether the pipeline holds back its next update for a
// change that waits for its idle point (with Service.mu held). A full
// refresh and an update a person queued go first.
func (pipeline *pipe) yielding() bool {
	return pipeline.wanted > 0 && (pipeline.request == nil || pipeline.request.updateID == 0 && !pipeline.request.fullRefresh)
}

// Pools returns each compute pool with the pipelines in it: the declared
// pools in the order they were declared, then the pools that pipelines
// name without a declaration.
func (service *Service) Pools() []observe.ComputePool {
	service.mu.Lock()
	defer service.mu.Unlock()
	byName := map[string]*observe.ComputePool{}
	var out []*observe.ComputePool
	add := func(name string) *observe.ComputePool {
		if pool, ok := byName[name]; ok {
			return pool
		}
		pool := &observe.ComputePool{Name: name, MaxConcurrentUpdates: service.cfg.pools[name], Running: service.poolRunning[name],
			Pipelines: []string{}}
		if queue := service.poolSlots[name]; queue != nil {
			pool.Queued = len(queue.waiters)
		}
		pool.Maintenance = service.poolMaintenance(name)
		byName[name] = pool
		out = append(out, pool)
		return pool
	}
	for _, name := range service.cfg.poolOrder {
		add(name)
	}
	for _, pipeline := range service.pipes {
		pool := add(pipeline.pool())
		pool.Pipelines = append(pool.Pipelines, pipeline.name)
	}
	result := make([]observe.ComputePool, len(out))
	for i, pool := range out {
		result[i] = *pool
	}
	return result
}

// pool returns the pipeline's compute pool (with Service.mu held).
func (pipeline *pipe) pool() string {
	if pipeline.compute == "" {
		return DefaultPool
	}
	return pipeline.compute
}

// RunOptions say how RunWith runs its update.
type RunOptions struct {
	// Reason says what the run changes, for the history and the
	// dashboard, such as "parameters region=eu".
	Reason string
	// FullRefresh makes the update a full refresh, which cascades
	// downstream as FullRefresh does (the downstream pipelines refresh
	// under their own definitions).
	FullRefresh bool
	// Compute runs the update in another compute pool: it waits for a
	// slot of that pool. Empty keeps the pipeline's own.
	Compute string
	// Settings is the content hash of the run's effective settings, which
	// its update records (observe.Update.SettingsHash). Empty records the
	// pipeline's own.
	Settings string
	// Actor names who asked for the run, such as the name of the API
	// token used. Its update records it.
	Actor string
	// Backfill marks the definition as a backfill (stream.Backfill,
	// ADR-0031): it may read sources the pipeline does not have, and need
	// not have the pipeline's own, but a source it shares with the
	// pipeline must read the same place. A backfill is never a full
	// refresh.
	Backfill bool
}

// RunWith runs one update of the pipeline with settings given for that
// update alone: another definition, such as the same SQL with other
// parameter values (prepare builds it; nil keeps the definition), and
// another compute pool.
//
// The definition is installed only when the update has its slots, and the
// pipeline's own is put back as soon as the update ends, whatever its
// outcome. While the run waits, and after it, the pipeline checks its own
// sources. A queued run that is canceled, or that the service drops when
// it stops, never installs anything. A run whose pipeline got another
// definition while it waited (a deploy or a settings change) fails
// without running.
//
// Each change of definition is a change the engine sees: a table whose
// definition differs is handled by its refresh policy, on the way in and
// again on the way back. Call engine.PlanRoundTrip first to know what the
// run and the update after it will recompute.
//
// The definition must keep the pipeline's name and budget, its sources (each
// under its name, from the same place), and the pipelines it reads and
// feeds: a run cannot change the dependency graph.
// The reservation rules are those of Replace.
func (service *Service) RunWith(ctx context.Context, name string, run RunOptions, prepare func() (engine.Pipeline, error)) (int64, error) {
	if run.Backfill && (run.FullRefresh || prepare == nil) {
		return 0, errors.New("schedule: a backfill needs a definition of its own and cannot be a full refresh")
	}
	target, err := service.reserve(name, false)
	if err != nil {
		return 0, err
	}
	defer service.unreserve(target)
	if err := context.Cause(ctx); err != nil {
		return 0, err
	}
	var candidate *definition
	if prepare != nil {
		if candidate, err = service.runDefinition(ctx, target, prepare); err != nil {
			return 0, err
		}
		service.mu.Lock()
		own := target.info
		service.mu.Unlock()
		check := sameSources
		if run.Backfill {
			check = backfillSources
		}
		if err := check(name, own, candidate.info); err != nil {
			return 0, err
		}
	}

	service.mu.Lock()
	defer service.mu.Unlock()
	if service.stopped || service.runCtx.Err() != nil {
		return 0, ErrStopped
	}
	if candidate != nil {
		next := &pipe{name: name, p: candidate.pipeline, info: candidate.info, configured: target.configured,
			fresh: target.fresh, dependsOn: target.dependsOn}
		graph, _, err := service.replan(next)
		if err == nil {
			for _, node := range graph.pipes {
				current := service.byName[node.name]
				if !slices.Equal(current.upstreams, node.upstreams) || !slices.Equal(current.downstreams, node.downstreams) {
					err = fmt.Errorf("schedule: a run of %s with its own settings cannot change which pipelines it reads or feeds (%s would change); change the pipeline's settings instead", name, node.name)
					break
				}
			}
		}
		if err != nil {
			return 0, err
		}
	}
	reason := run.Reason
	if reason == "" {
		reason = "run with its own settings"
	}
	req := &request{cause: observe.CauseManual, reason: reason, since: time.Now(), definition: candidate,
		generation: target.generation, pool: run.Compute, settings: run.Settings, actor: run.Actor}
	if run.FullRefresh {
		req.cause, req.fullRefresh = observe.CauseFullRefresh, true
	}
	req.updateID = service.rec.Begin(name, req.cause, req.reason, req.fullRefresh)
	target.request = req
	target.queued = &observe.Queued{Reason: req.reason, Since: req.since.UTC()}
	service.setState(target, observe.PipelineQueued)
	if run.FullRefresh {
		service.refreshDownstream(target)
	}
	return req.updateID, nil
}

// installRun installs the definition of a run with its own settings, for
// its update, which holds its slots. It keeps the pipeline's own
// definition to put back.
func (service *Service) installRun(ctx context.Context, target *pipe, req *request) error {
	target.restoring.Lock()
	defer target.restoring.Unlock()
	service.mu.Lock()
	if target.generation != req.generation {
		service.mu.Unlock()
		return errors.New("the pipeline's definition changed while this run waited (a deploy or a settings change); ask for the run again")
	}
	own := &definition{pipeline: target.p, info: target.info, trigger: target.trig, deferred: target.deferred}
	eng := service.eng
	service.mu.Unlock()
	if err := eng.Replace(ctx, target.name, req.definition.pipeline); err != nil {
		return fmt.Errorf("install the run's own settings: %w", err)
	}
	service.mu.Lock()
	service.swapDefinition(target, req.definition)
	service.announce(target)
	target.base = own
	target.override = &observe.RunOverride{UpdateID: strconv.FormatInt(req.updateID, 10), Reason: req.reason, Since: req.since.UTC(),
		SettingsHash: req.settings}
	service.mu.Unlock()
	return nil
}

// runDefinition builds and checks the definition of a run with its own
// settings.
func (service *Service) runDefinition(ctx context.Context, target *pipe, prepare func() (engine.Pipeline, error)) (*definition, error) {
	candidate, err := prepare()
	if err != nil {
		return nil, err
	}
	if candidate == nil || reflect.ValueOf(candidate).Kind() == reflect.Pointer && reflect.ValueOf(candidate).IsNil() {
		return nil, errors.New("schedule: missing run definition")
	}
	if candidate.Name() != target.name {
		return nil, fmt.Errorf("schedule: expected pipeline %q, got %q", target.name, candidate.Name())
	}
	if !target.budget.Equal(engine.BudgetOf(candidate)) {
		return nil, fmt.Errorf("schedule: a run of %s cannot change its budget", target.name)
	}
	info, err := observe.Describe(ctx, candidate)
	if err != nil {
		return nil, err
	}
	service.mu.Lock()
	info.Origin, info.Path = target.origin, target.path
	next := &pipe{name: target.name, p: candidate, info: info, configured: target.configured,
		trig: target.configured, fresh: target.fresh, dependsOn: target.dependsOn}
	service.mu.Unlock()
	if err := next.applyFreshness(); err != nil {
		return nil, err
	}
	return &definition{pipeline: candidate, info: info, trigger: next.trig, deferred: next.deferred}, nil
}

// sameSources refuses a run definition that reads other sources than the
// pipeline's own. The engine keeps a source's progress under its name: a
// run that read another folder under the same name would start from the
// offsets of the pipeline's folder, and the tables it feeds would have to
// replay a history that the other folder does not have. To read another
// folder, change the pipeline's settings, or add a pipeline.
func sameSources(name string, own, run *observe.PipelineInfo) error {
	where := func(info *observe.PipelineInfo) map[string]string {
		found := make(map[string]string, len(info.Sources))
		for _, source := range info.Sources {
			found[source.Name] = source.Kind + " " + source.Path + " " + source.TableLocation
		}
		return found
	}
	before, after := where(own), where(run)
	for source, place := range after {
		if was, ok := before[source]; !ok {
			return fmt.Errorf("schedule: a run of %s with its own settings cannot add the source %s; change the pipeline's settings instead", name, source)
		} else if was != place {
			return fmt.Errorf("schedule: a run of %s with its own settings cannot read source %s from another place; change the pipeline's settings instead", name, source)
		}
	}
	for source := range before {
		if _, ok := after[source]; !ok {
			return fmt.Errorf("schedule: a run of %s with its own settings cannot drop the source %s; change the pipeline's settings instead", name, source)
		}
	}
	return nil
}

// backfillSources refuses a backfill definition that reads a source of the
// pipeline from another place under the source's own name. A backfill
// reads its own input under names of its own (ADR-0031), and the engine
// holds every source it shares with the pipeline.
func backfillSources(name string, own, run *observe.PipelineInfo) error {
	places := make(map[string]string, len(own.Sources))
	for _, source := range own.Sources {
		places[source.Name] = source.Kind + " " + source.Path + " " + source.TableLocation
	}
	for _, source := range run.Sources {
		if place, ok := places[source.Name]; ok && place != source.Kind+" "+source.Path+" "+source.TableLocation {
			return fmt.Errorf("schedule: a backfill of %s reads source %s from another place under its own name; a backfill reads its input under a name of its own", name, source.Name)
		}
	}
	return nil
}

// refreshDownstream marks the target's queued full refresh and queues one
// for every pipeline downstream of it (with Service.mu held), as
// FullRefresh does. A pipeline with a deployment of its own queued keeps
// it: that update goes first.
func (service *Service) refreshDownstream(target *pipe) {
	target.refreshing = true
	set := []*pipe{target}
	for i := 0; i < len(set); i++ {
		for _, downstream := range set[i].downstreams {
			if other := service.byName[downstream]; !slices.Contains(set, other) {
				set = append(set, other)
			}
		}
	}
	for _, other := range set[1:] {
		if other.request != nil && other.request.updateID != 0 {
			continue
		}
		other.refreshing = true
		other.request = &request{cause: observe.CauseFullRefresh, reason: "full refresh of upstream " + target.name,
			fullRefresh: true, since: time.Now()}
		service.wakeLocked(other)
	}
}

// restore puts back the definition a run with its own settings replaced.
// That run's update calls it when it ends, and every update calls it before
// it starts, in case the first call failed. It does nothing when the
// pipeline's own definition is installed.
func (service *Service) restore(ctx context.Context, target *pipe) error {
	target.restoring.Lock()
	defer target.restoring.Unlock()
	service.mu.Lock()
	base := target.base
	eng := service.eng
	service.mu.Unlock()
	if base == nil {
		return nil
	}
	if err := eng.Replace(ctx, target.name, base.pipeline); err != nil {
		return fmt.Errorf("put back the pipeline's own settings: %w", err)
	}
	service.mu.Lock()
	if target.base == base {
		service.swapDefinition(target, base)
		service.announce(target)
		target.base, target.override = nil, nil
	}
	service.mu.Unlock()
	service.rec.ServiceEvent(target.name, "settings_restored", "info", "the pipeline's own settings are back after a run with its own")
	return nil
}

// swapDefinition installs a definition whose dependencies are those of the
// one it replaces (with Service.mu held), and drops the observations that
// belonged to the old sources.
func (service *Service) swapDefinition(target *pipe, next *definition) {
	target.p, target.info = next.pipeline, next.info
	target.trig, target.deferred = next.trigger, next.deferred
	target.generation++
	target.forgetArrival()
	target.waiting, target.lastErr, target.failures = "", "", 0
	target.planned, target.next = nil, time.Time{}
	if service.met != nil {
		for name := range target.sources {
			service.met.SourceBacklog.Delete(target.name, name)
		}
	}
	target.sources = make(map[string]*observe.SourceStatus)
	for _, source := range next.info.Sources {
		target.sources[source.Name] = &observe.SourceStatus{Name: source.Name, Kind: source.Kind, Path: source.Path}
	}
}

// announce registers the pipeline's definition with the recorder and the
// freshness checker (with Service.mu held), after swapDefinition and any
// change to the dependencies.
func (service *Service) announce(target *pipe) {
	service.rec.Register(target.info, target.trig.String())
	service.replaceFreshness(target)
}
