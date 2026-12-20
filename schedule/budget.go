package schedule

import (
	"context"
	"fmt"
	"time"

	"github.com/uhstray-io/stream/budget"
	"github.com/uhstray-io/stream/engine"
	"github.com/uhstray-io/stream/notify"
	"github.com/uhstray-io/stream/observe"
)

// Cost budgets in the service
//
// The engine measures and decides; the service is what a decision reaches.
// A pipeline a budget pauses is paused the way Pause pauses one, so there
// is one paused state and not two, and a throttled pipeline simply waits
// longer between checks.
//
// The pause outlives the process because it is not held here. The engine
// writes budget_paused to the pipeline's event log and the service reads
// the log at start (engine.ReadBudgetState), so a restart finds the same
// pause and the same window totals. Nothing durable had to be invented for
// it, and a pause cannot drift from the usage that caused it.

// throttleFactor is how much longer a throttled pipeline waits between
// checks. Four is enough to be felt within one window and small enough
// that a pipeline keeps up with a modest backlog.
const throttleFactor = 4

// minThrottleInterval is the floor for a trigger with no interval of its
// own (continuous, on_arrival, cron, manual).
const minThrottleInterval = 30 * time.Second

// loadBudgetState reads where each pipeline's budget stands from its event
// log, before any update runs. A pipeline a budget held when the service
// last stopped is held now.
//
// It runs before the pipelines' loops start, so the budget fields are
// nobody else's yet; the lock below is for the readers of the snapshot.
func (service *Service) loadBudgetState(ctx context.Context, pipes []*pipe) {
	for _, pipeline := range pipes {
		declared := pipeline.budget
		if declared.IsZero() {
			continue
		}
		state, err := engine.ReadBudgetState(ctx, service.cfg.checkpoints, pipeline.name, declared)
		if err != nil {
			service.cfg.log.Warn("schedule: read the budget state", "pipeline", pipeline.name, "error", err)
			continue
		}
		service.mu.Lock()
		service.applyBudgetState(pipeline, state)
		service.mu.Unlock()
		if state.Paused || state.Failed {
			service.rec.ServiceEvent(pipeline.name, "budget_paused", "warn",
				fmt.Sprintf("still held by its %s budget after the restart: %s", state.Limit.Dimension, state.Limit))
		}
	}
}

// applyBudgetState puts a read state onto a pipeline (with service.mu held).
func (service *Service) applyBudgetState(pipeline *pipe, state engine.BudgetState) {
	pipeline.budgetStatus, pipeline.budgetState = state.Status, state.State
	switch {
	case state.Failed, state.Paused:
		pipeline.budgetHeld = true
		pipeline.budgetLimit = state.Limit
		pipeline.paused = true
		pipeline.budgetAuto = state.Limit.AutoResume && !state.Failed
		pipeline.budgetUntil = windowEnd(state.Limit, time.Now())
		if pipeline.state == observe.PipelineIdle {
			service.setState(pipeline, observe.PipelinePaused)
		}
	default:
		pipeline.budgetHeld = false
		pipeline.budgetAuto, pipeline.budgetUntil = false, time.Time{}
	}
	service.setBudgetMetrics(pipeline)
}

// windowEnd is when a limit's window resets, zero for the epoch window.
func windowEnd(limit budget.Limit, now time.Time) time.Time {
	if limit.Window == budget.Epoch {
		return time.Time{}
	}
	return limit.Window.End(now.UTC())
}

// handleBudgetEvent follows the engine's budget decisions while the
// service runs. It is called from handleEvent, on the pipeline's own
// goroutine.
func (service *Service) handleBudgetEvent(pipeline *pipe, event engine.Event) {
	if event.Budget == nil {
		return
	}
	service.mu.Lock()
	if len(event.Budget.Status) > 0 {
		pipeline.budgetStatus = event.Budget.Status
		pipeline.budgetState = worstBudgetState(event.Budget.Status)
	}
	limit := event.Budget.Limit
	if event.Budget.OverLimit && event.Budget.Action != "" {
		service.met.CountBudgetBreach(pipeline.name, limit.Dimension, event.Budget.Action)
	}
	switch event.Type {
	case engine.EventBudgetThrottled:
		pipeline.throttled = true
		pipeline.throttleUntil = event.Budget.WindowEnd
	case engine.EventBudgetPaused, engine.EventBudgetFailed:
		pipeline.budgetHeld = true
		pipeline.budgetLimit = limit
		pipeline.paused = true
		pipeline.budgetAuto = limit.AutoResume && event.Type == engine.EventBudgetPaused
		pipeline.budgetUntil = event.Budget.WindowEnd
		if pipeline.state == observe.PipelineIdle || pipeline.state == observe.PipelineRunning {
			service.setState(pipeline, observe.PipelinePaused)
		}
	case engine.EventBudgetResumed:
		pipeline.budgetHeld, pipeline.budgetAuto = false, false
		pipeline.budgetUntil = time.Time{}
		pipeline.throttled = false
	}
	service.setBudgetMetrics(pipeline)
	service.publish(pipeline)
	service.mu.Unlock()
	if event.Type == engine.EventBudgetPaused || event.Type == engine.EventBudgetFailed {
		level := "warn"
		if event.Type == engine.EventBudgetFailed {
			level = "error"
		}
		service.rec.ServiceEvent(pipeline.name, string(event.Type), level, event.Message)
		service.cfg.notifier.Send(notify.Notice{Event: notify.BudgetHeld, Level: level, Pipeline: pipeline.name,
			Message: event.Message, Details: map[string]any{"dimension": string(limit.Dimension), "action": string(event.Budget.Action),
				"used": event.Budget.Used, "limit": limit.Value, "window_end": event.Budget.WindowEnd,
				"auto_resume": limit.AutoResume && event.Type == engine.EventBudgetPaused}})
		service.wake(pipeline)
	}
}

// worstBudgetState is the most severe state of a budget's limits.
func worstBudgetState(status []budget.Status) budget.State {
	worst := budget.StateOK
	for _, one := range status {
		if one.State.Severity() > worst.Severity() {
			worst = one.State
		}
	}
	return worst
}

func (service *Service) wake(pipeline *pipe) {
	service.mu.Lock()
	service.wakeLocked(pipeline)
	service.mu.Unlock()
}

// throttleDelay is how long a throttled pipeline waits between checks.
func (one *pipe) throttleDelay(idle time.Duration) time.Duration {
	base := one.trig.interval
	if base <= 0 {
		base = idle
	}
	return max(base*throttleFactor, minThrottleInterval)
}

// budgetWake returns when the pipeline's loop should wake for its budget:
// the window reset of a limit that resumes by itself, or the zero time.
// A limit that needs a person never wakes the loop.
func (one *pipe) budgetWake() time.Time {
	if !one.budgetHeld || !one.budgetAuto || one.budgetUntil.IsZero() {
		return time.Time{}
	}
	return one.budgetUntil
}

// liftBudgetPause lets a pipeline whose window has reset run again, when
// its limit said it may. It returns whether it lifted one.
func (service *Service) liftBudgetPause(ctx context.Context, pipeline *pipe) bool {
	service.mu.Lock()
	due := pipeline.budgetHeld && pipeline.budgetAuto && !pipeline.budgetUntil.IsZero() &&
		!time.Now().UTC().Before(pipeline.budgetUntil)
	limit := pipeline.budgetLimit
	service.mu.Unlock()
	if !due {
		return false
	}
	if err := service.resumeBudget(ctx, pipeline); err != nil {
		service.cfg.log.Warn("schedule: resume after the budget window reset", "pipeline", pipeline.name, "error", err)
		return false
	}
	service.rec.ServiceEvent(pipeline.name, "budget_resumed", "info",
		fmt.Sprintf("the %s window of the %s budget reset: running again", limit.Window, limit.Dimension))
	return true
}

// resumeBudget tells the engine the pipeline may run again and clears the
// hold here. The engine writes the resume to the event log, so a restart
// does not pause the pipeline a second time.
func (service *Service) resumeBudget(ctx context.Context, pipeline *pipe) error {
	service.mu.Lock()
	eng, held := service.eng, pipeline.budgetHeld
	service.mu.Unlock()
	if !held {
		return nil
	}
	if eng != nil {
		resume, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
		defer cancel()
		if err := eng.ResumeBudget(resume, pipeline.name); err != nil {
			return err
		}
	}
	service.mu.Lock()
	pipeline.budgetHeld, pipeline.budgetAuto, pipeline.throttled = false, false, false
	pipeline.budgetUntil, pipeline.throttleUntil = time.Time{}, time.Time{}
	pipeline.paused = false
	if pipeline.state == observe.PipelinePaused {
		service.setState(pipeline, observe.PipelineIdle)
	}
	pipeline.budgetState = budget.StateOK
	for i := range pipeline.budgetStatus {
		if pipeline.budgetStatus[i].State.Severity() > budget.StateWarned.Severity() {
			pipeline.budgetStatus[i].State = budget.StateWarned
		}
	}
	service.setBudgetMetrics(pipeline)
	service.wakeLocked(pipeline)
	service.mu.Unlock()
	return nil
}

// setBudgetMetrics publishes a pipeline's budget to Prometheus (with service.mu
// held).
func (service *Service) setBudgetMetrics(pipeline *pipe) {
	if service.met == nil {
		return
	}
	service.met.SetBudget(pipeline.name, pipeline.budgetStatus, pipeline.budgetState)
}

// BudgetStatus returns where a pipeline's budget stands.
func (service *Service) BudgetStatus(name string) ([]budget.Status, bool) {
	service.mu.Lock()
	defer service.mu.Unlock()
	pipeline, ok := service.byName[name]
	if !ok || pipeline.budget.IsZero() {
		return nil, false
	}
	return append([]budget.Status(nil), pipeline.budgetStatus...), true
}

// budgetView is the dashboard's view of a pipeline's budget (with service.mu
// held).
func (one *pipe) budgetView() *observe.Budget {
	if one.budget.IsZero() {
		return nil
	}
	view := &observe.Budget{State: string(one.budgetState), Limits: []observe.BudgetLimit{}}
	for _, status := range one.budgetStatus {
		view.Limits = append(view.Limits, observe.BudgetLimit{
			Dimension: string(status.Dimension), Window: string(status.Window), Action: string(status.Action),
			Unit: string(status.Unit), Limit: status.Limit, Used: status.Used, Ratio: status.Ratio,
			State: string(status.State), Estimated: status.Estimated, WindowEnd: status.WindowEnd,
		})
	}
	if one.budgetHeld {
		view.Held = true
		view.HeldBy = string(one.budgetLimit.Dimension)
		view.AutoResume = one.budgetAuto
		if !one.budgetUntil.IsZero() {
			until := one.budgetUntil
			view.ResumesAt = &until
		}
	}
	view.Throttled = one.throttled
	return view
}
