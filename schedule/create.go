package schedule

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"time"

	"github.com/uhstray-io/stream/engine"
	"github.com/uhstray-io/stream/observe"
)

// ErrExists means a pipeline of that name is in the service or is being
// created.
var ErrExists = errors.New("schedule: pipeline already exists")

// Create adds a pipeline to the running service, installs the definition
// returned by prepare and queues one manual update. It returns the
// recorder ID of that update. It is Replace for a pipeline that is not
// there yet, and keeps the same promises.
//
// Before prepare runs, Create refuses a name that the service has or is
// creating with ErrExists, a service that is not ready or has stopped with
// ErrStopped, and with ErrBusy a Replace or another Create that is in
// progress or a full refresh that is pending or running. A Once trigger
// cannot be created. The options are those of Add, and
// ValidateFreshnessOnReplace checks the new graph too.
//
// prepare runs without the service lock. It must persist the definition
// and return it with the name and a revision. The caller serializes
// document writes. If Create returns an error, nothing is installed and the
// caller can roll back any files prepare wrote. On success the pipeline
// stays installed even if the update fails, is canceled or the service
// stops. Canceling ctx after the engine took the pipeline does not cancel
// the update. Use Cancel for that.
//
// A pipeline that ran under the name before continues from its
// checkpoints, its update history and its budget, as after a restart: a
// budget that held it holds it again, though the manual update still
// runs, as RunNow would. The engine refuses a pipeline it cannot add while
// it runs (engine.ErrRestartNeeded): save the definition and restart the
// service to add it.
func (service *Service) Create(ctx context.Context, name string, trigger Trigger, prepare func() (engine.Pipeline, string, error), opts ...PipelineOption) (int64, error) {
	if err := service.reserveName(name); err != nil {
		return 0, err
	}
	defer func() {
		service.mu.Lock()
		service.replacing = nil
		if service.swapDone != nil {
			close(service.swapDone)
			service.swapDone = nil
		}
		service.mu.Unlock()
	}()
	if err := context.Cause(ctx); err != nil {
		return 0, err
	}
	if prepare == nil {
		return 0, errors.New("schedule: missing creation callback")
	}
	if trigger.Kind() == "once" {
		return 0, errors.New("schedule: cannot create a once pipeline in a running service")
	}
	definition, revision, err := prepare()
	if err != nil {
		return 0, err
	}
	if err := context.Cause(ctx); err != nil {
		return 0, err
	}
	if definition == nil || reflect.ValueOf(definition).Kind() == reflect.Pointer && reflect.ValueOf(definition).IsNil() {
		return 0, errors.New("schedule: missing definition")
	}
	if definition.Name() != name || revision == "" {
		return 0, fmt.Errorf("schedule: expected pipeline %q with a revision", name)
	}
	next, err := service.newPipe(ctx, definition, trigger, opts)
	if err != nil {
		return 0, err
	}
	if next.info.Name != name {
		return 0, fmt.Errorf("schedule: the plan is named %q, expected %q", next.info.Name, name)
	}
	if next.trig.Kind() == "once" {
		return 0, errors.New("schedule: cannot create a once pipeline in a running service")
	}
	var held *engine.BudgetState
	if !next.budget.IsZero() {
		// As at a restart, a log that cannot be read holds nothing.
		if state, err := engine.ReadBudgetState(ctx, service.cfg.checkpoints, name, next.budget); err != nil {
			service.cfg.log.Warn("schedule: read the budget state", "pipeline", name, "error", err)
		} else {
			held = &state
		}
	}

	service.mu.Lock()
	if service.stopped || service.runCtx.Err() != nil {
		service.mu.Unlock()
		return 0, ErrStopped
	}
	graph, owner, err := service.replan(next)
	if err != nil {
		service.mu.Unlock()
		return 0, err
	}
	service.swapDone = make(chan struct{})
	eng, events := service.eng, service.events
	service.mu.Unlock()
	if service.cfg.validateFreshnessOnReplace {
		warnings, err := graph.CheckFreshness()
		for _, warning := range warnings {
			service.cfg.log.Warn(warning)
		}
		if err != nil {
			return 0, err
		}
	}
	add, cancel := context.WithCancel(ctx)
	defer cancel()
	defer context.AfterFunc(service.runCtx, cancel)()
	if err := eng.Create(add, definition); err != nil {
		return 0, err
	}

	// The engine has the pipeline. Read what a restart would read before
	// the loop starts, and before Begin, which would take over an update
	// that a process left open in the log.
	load := context.WithoutCancel(add)
	load, stopLoad := context.WithCancel(load)
	defer stopLoad()
	defer context.AfterFunc(service.runCtx, stopLoad)()
	if err := service.rec.Load(load, name); err != nil {
		service.cfg.log.Warn("schedule: load update history", "pipeline", name, "error", err)
	}
	if err := events.Add(load, name); err != nil {
		service.cfg.log.Warn("schedule: open the event log", "pipeline", name, "error", err)
	}
	if err := events.Sync(load); err != nil {
		service.cfg.log.Warn("schedule: read the event log", "error", err)
	}
	if _, open := service.rec.CurrentSummary(name); open {
		service.rec.Cancel(name, observe.UpdateCanceled, "the service stopped before this update finished")
	}
	if checkpoint, err := engine.ReadCheckpoint(load, service.cfg.checkpoints, name); err == nil {
		service.setStateBytes(next, checkpoint)
	}

	service.mu.Lock()
	defer service.mu.Unlock()
	if service.stopped || service.runCtx.Err() != nil {
		return 0, ErrStopped
	}
	service.add(next, graph, owner)
	if held != nil {
		service.applyBudgetState(next, *held)
	}
	req := &request{cause: observe.CauseManual, reason: "deploy revision " + revision, since: time.Now()}
	req.updateID = service.rec.Begin(name, req.cause, req.reason, false)
	next.request = req
	next.queued = &observe.Queued{Reason: req.reason, Since: req.since.UTC()}
	service.setState(next, observe.PipelineQueued)
	service.startLoop(next, false)
	if held != nil && (held.Paused || held.Failed) {
		service.rec.ServiceEvent(name, "budget_paused", "warn",
			fmt.Sprintf("still held by its %s budget from before: %s", held.Limit.Dimension, held.Limit))
	}
	return req.updateID, nil
}

// reserveName takes the one slot for topology changes for a new name.
func (service *Service) reserveName(name string) error {
	service.mu.Lock()
	defer service.mu.Unlock()
	if !service.ready || service.stopped || service.runCtx.Err() != nil {
		return ErrStopped
	}
	if service.byName[name] != nil {
		return fmt.Errorf("%w: %s", ErrExists, name)
	}
	if service.replacing != nil {
		if service.replacing.name == name {
			return fmt.Errorf("%w: %s is being created", ErrExists, name)
		}
		return ErrBusy
	}
	for _, pipeline := range service.pipes {
		if pipeline.refreshing || pipeline.request != nil && pipeline.request.fullRefresh {
			return fmt.Errorf("%w: %s is refreshing", ErrBusy, pipeline.name)
		}
	}
	// Not in byName, so no loop, control call or dashboard sees it.
	service.replacing = &pipe{name: name}
	return nil
}

// add publishes a new pipeline with the validated graph (with service.mu
// held). The dependency edges of the others change only where they read
// the new pipeline or it reads them.
func (service *Service) add(next *pipe, graph *Service, owner map[string]string) {
	service.pipes = append(service.pipes, next)
	service.byName[next.name] = next
	for _, node := range graph.pipes {
		current := service.byName[node.name]
		if current == next {
			continue
		}
		if !slices.Equal(current.upstreams, node.upstreams) || !slices.Equal(current.downstreams, node.downstreams) {
			current.upstreams, current.downstreams = node.upstreams, node.downstreams
			service.wakeLocked(current)
		}
	}
	service.rec.Register(next.info, next.trig.String())
	service.setLayers(owner)
	service.replaceFreshness(next)
}
