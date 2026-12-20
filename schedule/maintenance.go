package schedule

import (
	"context"
	"fmt"
	"time"

	"github.com/uhstray-io/stream/notify"
	"github.com/uhstray-io/stream/observe"
)

// DefaultMaintenanceCheck is how often the service looks at its
// maintenance windows when no window opens or closes sooner.
const DefaultMaintenanceCheck = 30 * time.Second

// MaintenanceWindow holds a compute pool or one pipeline on a schedule: a
// window opens each time Cron matches and stays open for Duration.
//
// While a window is open, the pipelines it holds start no update by
// themselves: requests (from a trigger or an upstream) wait, and run when
// it closes. An update that already runs or holds a queue place when the
// window opens finishes. A person can still run an update (RunNow,
// FullRefresh), as for a paused pipeline.
type MaintenanceWindow struct {
	// Pool or Pipeline names what the window holds. Set one.
	Pool     string
	Pipeline string
	// Cron is when each window opens, in its zone (see ParseCronIn).
	Cron     *Cron
	Duration time.Duration
	// Reason says why, for the dashboard and the notices.
	Reason string
}

// Maintenance gives the service its maintenance windows.
func Maintenance(windows ...MaintenanceWindow) Option {
	return func(cfg *config) { cfg.windows = append(cfg.windows, windows...) }
}

// MaintenanceCheck sets how often the service looks at its maintenance
// windows, at the most. It also looks when a window opens or closes, by
// its clock (Clock). The default is DefaultMaintenanceCheck.
func MaintenanceCheck(interval time.Duration) Option {
	return func(cfg *config) { cfg.maintCheck = max(interval, time.Millisecond) }
}

// window is a maintenance window and where it stands, guarded by
// Service.mu.
type window struct {
	MaintenanceWindow
	since, until time.Time // the open window; zero while closed
	next         time.Time // when the next window opens; zero for never
}

func (win *window) open() bool { return !win.since.IsZero() }

// holds reports whether the window is for the pipeline or its pool.
func (win *window) holds(pipeline *pipe) bool {
	if win.Pool != "" {
		return win.Pool == pipeline.pool()
	}
	return win.Pipeline == pipeline.name
}

// what names what the window holds, such as "pool large".
func (win *window) what() string {
	if win.Pool != "" {
		return "pool " + win.Pool
	}
	return "pipeline " + win.Pipeline
}

// at sets where the window stands at now. A window is open when it
// opened less than Duration ago. When windows overlap, it stays open until
// the last of them closes.
func (win *window) at(now time.Time) {
	win.since, win.until, win.next = time.Time{}, time.Time{}, time.Time{}
	if win.Cron == nil || win.Duration <= 0 {
		return // Run refuses it (checkWindows)
	}
	start := win.Cron.Next(now.Add(-win.Duration))
	for steps := 0; !start.IsZero() && !start.After(now) && steps < 10_000; steps++ {
		if win.since.IsZero() {
			win.since = start
		}
		win.until = start.Add(win.Duration)
		start = win.Cron.Next(start)
	}
	win.next = start
}

// checkWindows checks that each window says what it holds, when it opens
// and for how long (with Service.mu held).
func (service *Service) checkWindows() error {
	for i, win := range service.windows {
		switch {
		case (win.Pool == "") == (win.Pipeline == ""):
			return fmt.Errorf("schedule: maintenance window %d: set one of Pool and Pipeline", i)
		case win.Cron == nil:
			return fmt.Errorf("schedule: maintenance window %d (%s): no Cron", i, win.what())
		case win.Duration <= 0:
			return fmt.Errorf("schedule: maintenance window %d (%s): the Duration must be more than 0", i, win.what())
		}
	}
	return nil
}

// view is the window for the API.
func (win *window) view() *observe.Maintenance {
	out := &observe.Maintenance{Pool: win.Pool, Pipeline: win.Pipeline, DurationSeconds: win.Duration.Seconds(),
		Reason: win.Reason, Open: win.open()}
	if win.Cron != nil {
		out.Cron = win.Cron.String()
		if loc := win.Cron.Location(); loc != nil {
			out.Timezone = loc.String()
		}
	}
	stamp := func(moment time.Time) *time.Time {
		if moment.IsZero() {
			return nil
		}
		utc := moment.UTC()
		return &utc
	}
	out.Since, out.Until, out.Next = stamp(win.since), stamp(win.until), stamp(win.next)
	return out
}

// holder returns the open window that holds the pipeline longest, or nil
// (with Service.mu held).
func (service *Service) holder(pipeline *pipe) *window {
	var found *window
	for _, win := range service.windows {
		if win.open() && win.holds(pipeline) && (found == nil || win.until.After(found.until)) {
			found = win
		}
	}
	return found
}

// maintenanceEvent is an event or a notice the maintenance check sends
// once Service.mu is free.
type maintenanceEvent struct {
	pipeline, kind, message string
	notice                  *notify.Notice
}

// checkMaintenance moves each window to the service's clock and holds or
// frees the pipelines (with Service.mu held). It returns the events to
// send and when the next window opens or closes.
func (service *Service) checkMaintenance() (events []maintenanceEvent, wake time.Time) {
	now := service.cfg.now()
	for _, win := range service.windows {
		was := win.open()
		win.at(now)
		change := win.next
		if win.open() {
			change = win.until
		}
		if !change.IsZero() && (wake.IsZero() || change.Before(wake)) {
			wake = change
		}
		if win.open() == was {
			continue
		}
		var held []string
		for _, pipeline := range service.pipes {
			if win.holds(pipeline) {
				held = append(held, pipeline.name)
			}
		}
		notice := &notify.Notice{Event: notify.MaintenanceStarted, Level: "info", Pipeline: win.Pipeline, Pool: win.Pool, Time: now,
			Details: map[string]any{"cron": win.Cron.String(), "duration_seconds": win.Duration.Seconds(), "pipelines": held}}
		if win.Reason != "" {
			notice.Details["reason"] = win.Reason
		}
		if win.open() {
			notice.Message = fmt.Sprintf("the maintenance of %s started; it ends at %s", win.what(), win.until.UTC().Format(time.RFC3339))
			notice.Details["until"] = win.until.UTC()
		} else {
			notice.Event = notify.MaintenanceEnded
			notice.Message = fmt.Sprintf("the maintenance of %s ended", win.what())
		}
		if win.Reason != "" {
			notice.Message += " (" + win.Reason + ")"
		}
		events = append(events, maintenanceEvent{notice: notice})
	}
	for _, pipeline := range service.pipes {
		found := service.holder(pipeline)
		was := pipeline.maintenance
		pipeline.maintenance = found
		if (found == nil) == (was == nil) {
			if found != was {
				service.publish(pipeline)
			}
			continue
		}
		if found != nil {
			message := fmt.Sprintf("held by the maintenance of %s until %s", found.what(), found.until.UTC().Format(time.RFC3339))
			if found.Reason != "" {
				message += " (" + found.Reason + ")"
			}
			events = append(events, maintenanceEvent{pipeline: pipeline.name, kind: "maintenance_started", message: message})
		} else {
			events = append(events, maintenanceEvent{pipeline: pipeline.name, kind: "maintenance_ended",
				message: "the maintenance of " + was.what() + " ended"})
		}
		service.publish(pipeline)
		service.wakeLocked(pipeline)
	}
	return events, wake
}

// sendMaintenance sends the events of a maintenance check (without
// Service.mu).
func (service *Service) sendMaintenance(events []maintenanceEvent) {
	for _, event := range events {
		if event.notice != nil {
			service.cfg.notifier.Send(*event.notice)
			continue
		}
		service.rec.ServiceEvent(event.pipeline, event.kind, "info", event.message)
	}
}

// startMaintenance starts the maintenance watch if the service has a
// window (with Service.mu held).
func (service *Service) startMaintenance() {
	if len(service.windows) == 0 {
		return
	}
	ctx, cancel := context.WithCancel(service.runCtx)
	service.maintStop = cancel
	service.freshWG.Go(func() { service.watchMaintenance(ctx) })
}

// watchMaintenance checks the windows until ctx ends: when one opens or
// closes, and at least every MaintenanceCheck.
func (service *Service) watchMaintenance(ctx context.Context) {
	for {
		service.mu.Lock()
		events, wake := service.checkMaintenance()
		service.mu.Unlock()
		service.sendMaintenance(events)
		delay := service.cfg.maintCheck
		if !wake.IsZero() {
			delay = min(delay, max(wake.Sub(service.cfg.now()), time.Millisecond))
		}
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
	}
}

// Maintenance returns the service's maintenance windows and where each
// stands.
func (service *Service) Maintenance() []observe.Maintenance {
	service.mu.Lock()
	defer service.mu.Unlock()
	out := make([]observe.Maintenance, 0, len(service.windows))
	for _, win := range service.windows {
		if !service.running {
			// Before Run the windows have not been checked yet: look at
			// a copy, so Run's first check still sees each one open.
			copied := *win
			copied.at(service.cfg.now())
			win = &copied
		}
		out = append(out, *win.view())
	}
	return out
}

// poolMaintenance returns the open window of a pool, or nil (with
// Service.mu held).
func (service *Service) poolMaintenance(pool string) *observe.Maintenance {
	var found *window
	for _, win := range service.windows {
		if win.open() && win.Pool == pool && (found == nil || win.until.After(found.until)) {
			found = win
		}
	}
	if found == nil {
		return nil
	}
	return found.view()
}
