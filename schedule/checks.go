package schedule

import (
	"context"

	"github.com/uhstray-io/stream/engine"
	"github.com/uhstray-io/stream/observe"
)

// handleGatePause pauses a pipeline that a gate asked to pause (a PAUSE
// PIPELINE level). The epoch that reached the level has committed, and
// the engine plans no other until Resume, so the pause is the service's
// own pause: it shows on the pipeline, and Resume lifts both.
func (service *Service) handleGatePause(pipeline *pipe, event engine.Event) {
	service.mu.Lock()
	pipeline.paused = true
	pipeline.gatePaused = event.Message
	if pipeline.state == observe.PipelineIdle || pipeline.state == observe.PipelineRunning {
		service.setState(pipeline, observe.PipelinePaused)
	}
	service.publish(pipeline)
	service.mu.Unlock()
	service.rec.ServiceEvent(pipeline.name, string(engine.EventGatePaused), "warn", event.Message)
	service.wake(pipeline)
}

// resumeGates lets the engine plan epochs of a pipeline that a gate
// paused. It does nothing for a pipeline no gate paused, and before the
// service runs.
func (service *Service) resumeGates(ctx context.Context, name string) error {
	service.mu.Lock()
	eng := service.eng
	service.mu.Unlock()
	if eng == nil || eng.GatePaused(name) == "" {
		return nil
	}
	return eng.ResumeGates(ctx, name)
}

// RunChecks measures every gate of a pipeline again over its stored
// tables, with nothing recomputed (engine.CheckPipeline). It waits for a
// running update of the pipeline to end. The run is recorded in the
// pipeline's event log, so the run model shows it.
func (service *Service) RunChecks(ctx context.Context, name string, opts ...ControlOption) (engine.ChecksRun, error) {
	service.mu.Lock()
	eng := service.eng
	_, err := service.get(name)
	running := service.running && !service.stopped
	service.mu.Unlock()
	if err != nil {
		return engine.ChecksRun{}, err
	}
	if !running || eng == nil {
		return engine.ChecksRun{}, ErrStopped
	}
	checks, err := eng.CheckPipeline(ctx, name, engine.CheckOptions{Actor: actorOf(opts), Tables: tablesOf(opts)})
	if err != nil {
		return checks, err
	}
	service.rec.ActionEvent(name, actorOf(opts), "checks_run", "info", "checks run over the stored tables")
	return checks, nil
}
