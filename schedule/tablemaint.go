package schedule

import (
	"context"
	"fmt"
	"time"

	"github.com/uhstray-io/stream/plan"
	"github.com/uhstray-io/stream/table"
)

// Table maintenance. A table opts in to maintenance with its
// pipelines.maintenance.* properties: one per tier (table.Tiers), each
// 'off', an interval such as '6 hours', or 'window' (see plan.Maintenance).
// The service runs a due tier while the table's pipeline is idle: no
// update is running or waiting for its turn. A tier with an interval is
// due once that long has passed since its last run (a tier that never ran
// is due at once). A 'window' tier is due once in each maintenance window
// that holds the pipeline, and only while the window is open, which is
// also when the pipeline starts no update of its own.
//
// One goroutine does the work for the whole service, one tier of one
// table at a time, so the cost stays bounded. Each run is recorded in the
// table location (table.RunTier) and as a table_maintenance event of the
// pipeline. Maintenance is safe beside an update that starts meanwhile:
// every operation it is made of is.

// DefaultTableMaintenanceCheck is how often the service looks for table
// maintenance that is due, besides the moment a pipeline goes idle.
const DefaultTableMaintenanceCheck = time.Minute

// TableMaintenanceCheck sets how often the service looks for table
// maintenance that is due. The default is DefaultTableMaintenanceCheck.
func TableMaintenanceCheck(interval time.Duration) Option {
	return func(cfg *config) { cfg.tableCheck = max(interval, time.Millisecond) }
}

// tierJob is one tier of one table that may be due.
type tierJob struct {
	pipeline, table, location string
	tier                      table.Tier
	schedule                  plan.MaintenanceSchedule
	history                   table.History
	generation                uint64
	// windowSince is when the open window that holds the pipeline opened;
	// zero when none is open.
	windowSince time.Time
}

func (job tierJob) key() string { return job.location + "\x00" + string(job.tier) }

// tableMaintainer is the state of the table maintenance watch, touched
// only by its goroutine.
type tableMaintainer struct {
	service *Service
	// last is when each tier of each table last ran (tierJob.key), by the
	// service clock, or by the time in the table's record after a restart.
	last map[string]time.Time
	// loaded is set for a table location whose records were read.
	loaded map[string]bool
}

// startTableMaintenance starts the table maintenance watch (with
// Service.mu held).
func (service *Service) startTableMaintenance() {
	ctx, cancel := context.WithCancel(service.runCtx)
	service.tableStop = cancel
	service.tableWake = make(chan struct{}, 1)
	maintainer := &tableMaintainer{service: service, last: map[string]time.Time{}, loaded: map[string]bool{}}
	service.freshWG.Go(func() { maintainer.watch(ctx) })
}

// wakeTableMaintenance asks the watch to look now, as a pipeline went
// idle (with Service.mu held, or not).
func (service *Service) wakeTableMaintenance() {
	if service.tableWake == nil {
		return
	}
	select {
	case service.tableWake <- struct{}{}:
	default:
	}
}

// watch runs due tiers until ctx ends: when a pipeline goes idle, and at
// least every TableMaintenanceCheck.
func (maintainer *tableMaintainer) watch(ctx context.Context) {
	service := maintainer.service
	for {
		for _, job := range maintainer.due(ctx) {
			if ctx.Err() != nil {
				return
			}
			maintainer.run(ctx, job)
		}
		timer := time.NewTimer(service.cfg.tableCheck)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		case <-service.tableWake:
			timer.Stop()
		}
	}
}

// idleForMaintenance reports whether the pipeline runs nothing and is not
// about to (with Service.mu held). An update that waits for a held
// pipeline (paused, or in a maintenance window) does not count: it starts
// only once the hold ends.
func (pipeline *pipe) idleForMaintenance() bool {
	return !pipeline.working && !pipeline.measuring && (pipeline.request == nil || pipeline.held()) && pipeline.queued == nil &&
		!pipeline.refreshing && pipeline.s.replacing != pipeline && pipeline.info != nil
}

// due returns the tiers that are due on the tables of idle pipelines.
func (maintainer *tableMaintainer) due(ctx context.Context) []tierJob {
	service := maintainer.service
	var jobs []tierJob
	service.mu.Lock()
	now := service.cfg.now()
	for _, pipeline := range service.pipes {
		if !pipeline.idleForMaintenance() {
			continue
		}
		var since time.Time
		if open := service.holder(pipeline); open != nil {
			since = open.since
		}
		for _, info := range pipeline.info.Tables {
			settings, err := plan.Maintenance(info.Properties)
			if err != nil || len(settings.Tiers) == 0 || info.Location == "" {
				continue // a bad value fails the pipeline's own check
			}
			for _, tier := range table.Tiers() {
				schedule, ok := settings.Tiers[tier]
				if !ok {
					continue
				}
				jobs = append(jobs, tierJob{pipeline: pipeline.name, table: info.Name, location: info.Location, tier: tier,
					schedule: schedule, history: settings.History, generation: pipeline.generation, windowSince: since})
			}
		}
	}
	service.mu.Unlock()
	var out []tierJob
	for _, job := range jobs {
		maintainer.load(ctx, job.location)
		last, ran := maintainer.last[job.key()]
		switch {
		case job.schedule.Window:
			if !job.windowSince.IsZero() && (!ran || last.Before(job.windowSince)) {
				out = append(out, job)
			}
		case job.schedule.Every > 0:
			if !ran || !now.Before(last.Add(job.schedule.Every)) {
				out = append(out, job)
			}
		}
	}
	return out
}

// load reads the last runs recorded in a table location, once.
func (maintainer *tableMaintainer) load(ctx context.Context, location string) {
	if maintainer.loaded[location] {
		return
	}
	runs, err := table.LastRuns(ctx, location)
	if err != nil {
		return // try again next time
	}
	maintainer.loaded[location] = true
	for _, run := range runs {
		maintainer.last[tierJob{location: location, tier: run.Tier}.key()] = run.Started
	}
}

// run runs one due tier, if its pipeline is still idle and still has the
// definition it was planned from.
func (maintainer *tableMaintainer) run(ctx context.Context, job tierJob) {
	service := maintainer.service
	service.mu.Lock()
	pipeline := service.byName[job.pipeline]
	ready := pipeline != nil && pipeline.generation == job.generation && pipeline.idleForMaintenance()
	now := service.cfg.now()
	service.mu.Unlock()
	if !ready {
		return
	}
	maintainer.last[job.key()] = now
	run, err := table.RunTier(ctx, job.location, job.tier, job.history)
	if err != nil && ctx.Err() != nil {
		return
	}
	when := "every " + job.schedule.String()
	if job.schedule.Window {
		when = "in the maintenance window"
	}
	message := fmt.Sprintf("table %s: %s (%s) %s", job.table, job.tier, when, run.Summary)
	level := "info"
	if err != nil {
		level = "warn"
		message = fmt.Sprintf("table %s: %s (%s) failed: %v", job.table, job.tier, when, err)
		service.cfg.log.Warn("schedule: table maintenance", "pipeline", job.pipeline, "table", job.table, "tier", job.tier, "error", err)
	}
	service.rec.ServiceEvent(job.pipeline, "table_maintenance", level, message)
}
