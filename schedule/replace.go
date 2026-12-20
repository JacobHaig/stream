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

// ErrBusy means the scheduler could not reserve the pipeline or a control
// request would displace a reserved update.
var ErrBusy = errors.New("schedule: pipeline busy")

// ValidateFreshnessOnReplace checks the proposed graph with the same
// freshness policy as Service.CheckFreshness before installing a revision.
// Services that only monitor lag can leave the check off.
func ValidateFreshnessOnReplace() Option {
	return func(cfg *config) { cfg.validateFreshnessOnReplace = true }
}

// Replace reserves an idle pipeline, installs the definition returned by
// prepare and queues one manual update. It returns the recorder ID of that
// update. The update runs even while manually paused, without resuming the
// pipeline. A budget hold, a check or update in progress, a queued request,
// a full refresh or another replacement refuses the reservation before
// prepare runs. A Once pipeline cannot be replaced.
//
// prepare runs without the service lock. It must check compatibility with
// engine.PlanChange, persist the revision and return its immutable definition
// with the same name and budget. The caller serializes document writes. If
// Replace returns an error the old definition is still installed and the
// caller can roll back any files prepare wrote. On success the definition
// stays installed even if the update fails, is canceled or the service stops.
// Canceling ctx after the swap does not cancel the update. Use Cancel for that.
//
// With RefreshAfterReplace, the queued update is a full refresh, which
// cascades downstream as FullRefresh does.
func (service *Service) Replace(ctx context.Context, name string, prepare func() (engine.Pipeline, string, error), opts ...ReplaceOption) (int64, error) {
	var options replaceOptions
	for _, option := range opts {
		option(&options)
	}
	target, err := service.reserve(name, false)
	if err != nil {
		return 0, err
	}
	defer service.unreserve(target)
	if err := context.Cause(ctx); err != nil {
		return 0, err
	}
	if prepare == nil {
		return 0, errors.New("schedule: missing replacement callback")
	}
	definition, revision, err := prepare()
	if err != nil {
		return 0, err
	}
	if err := context.Cause(ctx); err != nil {
		return 0, err
	}
	if definition == nil || reflect.ValueOf(definition).Kind() == reflect.Pointer && reflect.ValueOf(definition).IsNil() {
		return 0, errors.New("schedule: missing replacement definition")
	}
	if definition.Name() != name || revision == "" {
		return 0, fmt.Errorf("schedule: expected pipeline %q with a revision", name)
	}
	service.mu.Lock()
	configured := target.configured
	service.mu.Unlock()
	swapped, err := service.swapReserved(ctx, target, definition, configured, nil)
	if err != nil {
		return 0, err
	}
	service.mu.Lock()
	defer service.mu.Unlock()
	service.install(target, swapped.next, swapped.graph, swapped.owner)
	reason := "deploy revision " + revision
	if options.reason != "" {
		reason = options.reason
	}
	return service.queueReserved(target, reason, options.fullRefresh, options.actor), nil
}

// swapped is a definition the engine runs now, with the graph checked for
// it, for the caller to install.
type swapped struct {
	next  *pipe
	graph *Service
	owner map[string]string
}

// swapReserved checks definition for the reserved target, with configured
// as its trigger, and gives it to the engine. commit, when set, runs after
// the engine took the definition: when it fails, the engine gets the old
// definition back and nothing is changed. The caller installs the result
// with Service.mu held, before it releases the reservation.
func (service *Service) swapReserved(ctx context.Context, target *pipe, definition engine.Pipeline, configured Trigger, commit func() error) (*swapped, error) {
	name := target.name
	if !target.budget.Equal(engine.BudgetOf(definition)) {
		return nil, fmt.Errorf("schedule: replacing %s cannot change its budget", name)
	}
	info, err := observe.Describe(ctx, definition)
	if err != nil {
		return nil, err
	}
	if info.Name != name {
		return nil, fmt.Errorf("schedule: replacement plan is named %q, expected %q", info.Name, name)
	}
	info.Origin, info.Path = target.origin, target.path
	next := &pipe{name: name, p: definition, info: info, configured: configured,
		trig: configured, fresh: target.fresh, dependsOn: target.dependsOn}
	if err := next.applyFreshness(); err != nil {
		return nil, err
	}
	if next.trig.Kind() == "once" {
		return nil, errors.New("schedule: cannot replace with a once trigger")
	}

	// Check the scheduler's own edges (including DependsOn) before the
	// irreversible step. Engine callbacks need service.mu while Replace
	// waits for other pipelines, so never hold it across the engine call.
	service.mu.Lock()
	if service.stopped || service.runCtx.Err() != nil {
		service.mu.Unlock()
		return nil, ErrStopped
	}
	graph, owner, err := service.replan(next)
	if err != nil {
		service.mu.Unlock()
		return nil, err
	}
	service.swapDone = make(chan struct{})
	own := target.p
	service.mu.Unlock()
	// The snapshot includes unchanged consumers. Their promises may no
	// longer hold after this pipeline changes its bound or adds a table.
	if service.cfg.validateFreshnessOnReplace {
		warnings, err := graph.CheckFreshness()
		for _, warning := range warnings {
			service.cfg.log.Warn(warning)
		}
		if err != nil {
			return nil, err
		}
	}
	swap, cancel := context.WithCancel(ctx)
	defer cancel()
	defer context.AfterFunc(service.runCtx, cancel)()
	if err := service.eng.Replace(swap, name, definition); err != nil {
		return nil, err
	}
	if commit != nil {
		if err := commit(); err != nil {
			// Nothing else saw the new definition: the reservation kept
			// every update away. Give the engine the old one back.
			if back := service.eng.Replace(context.WithoutCancel(ctx), name, own); back != nil {
				err = errors.Join(err, fmt.Errorf("and the engine could not take the old definition back: %w", back))
			}
			return nil, err
		}
	}
	return &swapped{next: next, graph: graph, owner: owner}, nil
}

// queueReserved queues the manual update that applies a new definition on
// the reserved target (with Service.mu held) and returns its id. A full
// refresh cascades downstream as FullRefresh does.
func (service *Service) queueReserved(target *pipe, reason string, fullRefresh bool, actor string) int64 {
	req := &request{cause: observe.CauseManual, reason: reason, since: time.Now(), actor: actor}
	if fullRefresh {
		req.cause, req.fullRefresh = observe.CauseFullRefresh, true
	}
	req.updateID = service.rec.Begin(target.name, req.cause, req.reason, req.fullRefresh)
	target.request = req
	target.queued = &observe.Queued{Reason: req.reason, Since: req.since.UTC()}
	service.setState(target, observe.PipelineQueued)
	if req.fullRefresh {
		service.refreshDownstream(target)
	}
	return req.updateID
}

// unreserve ends a reservation that reserve took.
func (service *Service) unreserve(target *pipe) {
	service.mu.Lock()
	defer service.mu.Unlock()
	service.replacing = nil
	if service.swapDone != nil {
		close(service.swapDone)
		service.swapDone = nil
	}
	service.wakeLocked(target)
}

// ReplaceOption changes what Replace queues.
type ReplaceOption func(*replaceOptions)

type replaceOptions struct {
	fullRefresh bool
	reason      string
	actor       string
}

// ReplacedBy names who asked for the replacement, such as the name of the
// API token used to deploy. The update Replace queues records it.
func ReplacedBy(actor string) ReplaceOption {
	return func(options *replaceOptions) { options.actor = actor }
}

// RefreshAfterReplace makes the update that Replace queues a full refresh.
func RefreshAfterReplace() ReplaceOption {
	return func(options *replaceOptions) { options.fullRefresh = true }
}

// ReplaceReason sets the reason of the update that Replace queues. The
// default reason names the revision: "deploy revision <revision>".
func ReplaceReason(reason string) ReplaceOption {
	return func(options *replaceOptions) { options.reason = reason }
}

// reserve takes the reservation of an idle pipeline, or returns ErrBusy.
// waiting is set for a caller that waits for the pipeline's idle point
// (reserveWait): the pipeline then holds back the request it would run
// next, unless it is a full refresh or an update a person queued, and the
// reservation takes the pipeline with that request still queued.
func (service *Service) reserve(name string, waiting bool) (*pipe, error) {
	service.mu.Lock()
	defer service.mu.Unlock()
	if !service.ready || service.stopped || service.runCtx.Err() != nil {
		return nil, ErrStopped
	}
	target, err := service.get(name)
	if err != nil {
		return nil, err
	}
	if target.trig.Kind() == "once" {
		return nil, errors.New("schedule: cannot replace a once pipeline")
	}
	if target.budgetHeld {
		return nil, fmt.Errorf("%w: %s is held by its budget", ErrBusy, name)
	}
	queued := target.request != nil && (!waiting || target.request.updateID != 0 || target.request.fullRefresh)
	if service.replacing != nil || target.working || target.measuring || queued {
		return nil, ErrBusy
	}
	for _, pipeline := range service.pipes {
		if pipeline.refreshing || pipeline.request != nil && pipeline.request.fullRefresh {
			return nil, fmt.Errorf("%w: %s is refreshing", ErrBusy, pipeline.name)
		}
	}
	if _, open := service.rec.CurrentSummary(name); open {
		return nil, ErrBusy
	}
	service.replacing = target
	return target, nil
}

// replan copies the dependencies and freshness settings needed for
// validation, with next in place of the pipeline of its name or, for
// Create, added at the end. It cannot publish speculative layers or leave
// the running graph half changed on a cycle.
func (service *Service) replan(next *pipe) (*Service, map[string]string, error) {
	graph := &Service{byName: make(map[string]*pipe), cfg: config{idle: service.cfg.idle}}
	for _, current := range service.pipes {
		node := &pipe{name: current.name, info: current.info, dependsOn: current.dependsOn,
			configured: current.configured, fresh: current.fresh}
		if current.name == next.name {
			node = next
		}
		graph.pipes = append(graph.pipes, node)
		graph.byName[node.name] = node
	}
	if graph.byName[next.name] == nil {
		graph.pipes = append(graph.pipes, next)
		graph.byName[next.name] = next
	}
	owner, err := graph.plan()
	return graph, owner, err
}

// install publishes the validated graph and drops observations that belonged
// to the old sources. An upstream wake during prepare is covered by the
// manual update. On refusal the loop instead handles that wake as usual.
func (service *Service) install(target, next *pipe, graph *Service, owner map[string]string) {
	// The new definition is the pipeline's own: a run with its own
	// settings that installed another one has nothing left to put back.
	target.base, target.override = nil, nil
	service.swapDefinition(target, &definition{pipeline: next.p, info: next.info, trigger: next.trig, deferred: next.deferred})
	for _, node := range graph.pipes {
		current := service.byName[node.name]
		if !slices.Equal(current.upstreams, node.upstreams) || !slices.Equal(current.downstreams, node.downstreams) {
			current.upstreams, current.downstreams = node.upstreams, node.downstreams
			service.wakeLocked(current)
		}
	}
	service.setLayers(owner)
	service.announce(target)
}
