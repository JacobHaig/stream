package engine

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/uhstray-io/stream/internal/dataflow"
	"github.com/uhstray-io/stream/table"
)

// Managed tables
//
// A table the engine manages keeps itself small and quick to read: it
// packs its small files, writes a log checkpoint so that opening it reads
// few entries, and deletes what no retained version needs. The engine
// decides from numbers it measured — the live file count, the share of
// them that are small, the length of the log, and the share of the stored
// bytes no live version reads — never from a guess (see table.Policy).
//
// The work runs on its own goroutine, away from the epoch's sync group. It
// never blocks a pipeline commit and never reorders one: a maintenance
// commit claims its version with PutIfAbsent exactly as a writer does, and
// a writer that loses that race takes the next version, which is what it
// does when another writer beats it. Nothing it does changes the contents
// of a table or the change feed of a version inside the retention window.
//
// It is off unless asked for, with ManagedTables for the engine or
// ManageTable for one table. Two reasons: a vacuum deletes data, and the
// order of the rows in a snapshot depends on the order of the live files,
// which maintenance changes.
//
// A table that sets the pipelines.retention.* properties drops its old
// history after its writes, at most once per HistoryInterval, whatever
// the policy: it expires the versions the properties no longer keep and
// deletes the data files no kept version reads (table.RunTier with
// TierExpireSnapshots and TierRemoveOrphans). A tag still pins its
// version.

// maintainer runs table maintenance for one pipeline, off the commit path.
// One goroutine does the work, so two tables are never maintained at the
// same time and the cost stays bounded.
type maintainer struct {
	run *runner
	// ctx is the run's context, not an epoch's: maintenance outlives the
	// epoch that queued it, and stops when the run does.
	ctx context.Context

	// history is the history each table's properties keep, for the
	// tables that set one.
	history map[string]table.History

	lock    sync.Mutex
	cond    *sync.Cond
	pending map[string]string // table name -> location
	times   maintenanceTimes
	busy    bool
	closed  bool
	working bool
}

// maintenanceTimes keeps, for each table, when it was last maintained
// and when it last dropped its old history. A run keeps one across its
// updates, so that the intervals hold between updates too.
type maintenanceTimes struct {
	last     map[string]time.Time
	lastDrop map[string]time.Time
}

func newMaintainer(ctx context.Context, run *runner, history map[string]table.History) *maintainer {
	if run.maintTimes.last == nil {
		run.maintTimes = maintenanceTimes{last: map[string]time.Time{}, lastDrop: map[string]time.Time{}}
	}
	maint := &maintainer{run: run, ctx: ctx, history: history, pending: map[string]string{}, times: run.maintTimes}
	maint.cond = sync.NewCond(&maint.lock)
	return maint
}

// startMaintainer starts the maintainer of a run or an update, when a
// table of the pipeline is managed or keeps a history of its own. The
// maintainer before it, if any, was closed by finish.
func (run *runner) startMaintainer(ctx context.Context) {
	run.maint = nil
	if history := run.tableHistories(); run.managesAnyTable() || len(history) > 0 {
		run.maint = newMaintainer(ctx, run, history)
	}
}

// tableHistories returns the history that each table of the pipeline
// keeps, for the tables whose properties set one. It works it out once
// per definition.
func (run *runner) tableHistories() map[string]table.History {
	if run.historyDef == run.def {
		return run.histories
	}
	run.histories, run.historyDef = nil, run.def
	shape, err := shapeOf(run.def.p)
	if err != nil {
		return nil // the run reports the error itself
	}
	for _, one := range shape.tables {
		if one.history.IsZero() {
			continue
		}
		if run.histories == nil {
			run.histories = map[string]table.History{}
		}
		run.histories[one.name] = one.history
	}
	return run.histories
}

// managesAnyTable reports whether a policy is on for any table the
// pipeline writes.
func (run *runner) managesAnyTable() bool {
	if run.e.cfg.tablePolicy.Enabled {
		return true
	}
	for _, policy := range run.def.tablePolicies {
		if policy.Enabled {
			return true
		}
	}
	return false
}

// policyFor returns the policy of one table: the pipeline's own setting
// for it, else the engine's default.
func (maint *maintainer) policyFor(name string) table.Policy {
	if policy, ok := maint.run.def.tablePolicies[name]; ok {
		return policy
	}
	return maint.run.e.cfg.tablePolicy
}

// after queues the tables of a committed epoch. It takes no lock the
// commit path waits on and starts no work on the caller's goroutine, so an
// epoch never waits for maintenance.
func (maint *maintainer) after(tables []dataflow.Table) {
	queued := false
	maint.lock.Lock()
	for _, writtenTable := range tables {
		if !maint.policyFor(writtenTable.Name()).Enabled && maint.history[writtenTable.Name()].IsZero() || writtenTable.Location() == "" {
			continue
		}
		maint.pending[writtenTable.Name()] = writtenTable.Location()
		queued = true
	}
	if queued && !maint.working && !maint.closed {
		maint.working = true
		go maint.work()
	}
	maint.cond.Broadcast()
	maint.lock.Unlock()
}

// work maintains queued tables until the queue is empty and the maintainer
// is closed.
func (maint *maintainer) work() {
	for {
		maint.lock.Lock()
		for len(maint.pending) == 0 && !maint.closed {
			maint.cond.Wait()
		}
		if len(maint.pending) == 0 {
			maint.working = false
			maint.cond.Broadcast()
			maint.lock.Unlock()
			return
		}
		// Take the lowest name, so that the order of the work does not
		// depend on map iteration.
		name := slices.Min(slices.Collect(maps.Keys(maint.pending)))
		location := maint.pending[name]
		delete(maint.pending, name)
		// Too soon since the last run: the measurement costs a listing,
		// so it stays off the path of a pipeline that commits often.
		policy := maint.policyFor(name)
		if wait := policy.MinInterval; !policy.Enabled || wait > 0 && time.Since(maint.times.last[name]) < wait {
			policy = table.Policy{}
		}
		history := maint.history[name]
		if history.IsZero() || time.Since(maint.times.lastDrop[name]) < maint.run.e.cfg.historyEvery {
			history = table.History{}
		}
		if !policy.Enabled && history.IsZero() {
			maint.cond.Broadcast()
			maint.lock.Unlock()
			continue
		}
		if policy.Enabled {
			maint.times.last[name] = time.Now()
		}
		if !history.IsZero() {
			maint.times.lastDrop[name] = time.Now()
		}
		maint.busy = true
		maint.lock.Unlock()

		if policy.Enabled {
			maint.maintain(name, location, policy)
		}
		if !history.IsZero() {
			maint.dropHistory(name, location, history)
		}

		maint.lock.Lock()
		maint.busy = false
		maint.cond.Broadcast()
		maint.lock.Unlock()
	}
}

// maintain runs one table's maintenance and records what it did. A failure
// never fails the pipeline: the table is still correct, only larger, and
// the next epoch tries again.
func (maint *maintainer) maintain(name, location string, policy table.Policy) {
	result, err := table.Maintain(maint.ctx, location, policy)
	if err != nil {
		if maint.ctx.Err() != nil {
			return // the run stopped; the next one picks it up
		}
		maint.run.log.Warn("engine: table maintenance", "pipeline", maint.run.def.name, "table", name, "error", err)
		maint.run.ev.emit(Event{Type: EventTableMaintenance, Table: name,
			Measured: &result.Stats, Error: err.Error()})
		return
	}
	if len(result.Actions) == 0 {
		return
	}
	done := Event{Type: EventTableMaintenance, Table: name, Measured: &result.Stats,
		Message: maintenanceMessage(result)}
	for _, action := range result.Actions {
		done.Maintenance = append(done.Maintenance, MaintenanceEvent{
			Action: string(action.Action), Version: action.Version, Files: action.Files,
			Bytes: action.Bytes, Entries: action.Entries,
			DurationMS: action.Duration.Milliseconds(),
		})
		done.DurationMS += action.Duration.Milliseconds()
	}
	maint.run.ev.emit(done)
}

// dropHistory expires the versions that history no longer keeps and
// deletes the data files no kept version reads, and records what it did.
// A failure never fails the pipeline, as for maintain.
func (maint *maintainer) dropHistory(name, location string, history table.History) {
	for _, tier := range []table.Tier{table.TierExpireSnapshots, table.TierRemoveOrphans} {
		run, err := table.RunTier(maint.ctx, location, tier, history)
		if err != nil && maint.ctx.Err() != nil {
			return // the run stopped; the next one picks it up
		}
		event := Event{Type: EventTableMaintenance, Table: name, Message: string(tier) + ": " + run.Summary,
			DurationMS: run.Ended.Sub(run.Started).Milliseconds(),
			Maintenance: []MaintenanceEvent{{Action: string(tier), Version: run.Version, Files: run.FilesDeleted,
				Bytes: run.BytesFreed, Entries: run.EntriesDeleted, DurationMS: run.Ended.Sub(run.Started).Milliseconds()}}}
		if err != nil {
			maint.run.log.Warn("engine: drop old table history", "pipeline", maint.run.def.name, "table", name, "error", err)
			event.Error = err.Error()
			maint.run.ev.emit(event)
			return
		}
		maint.run.ev.emit(event)
	}
}

// maintenanceMessage sums up a run in one line.
func maintenanceMessage(result table.MaintainResult) string {
	var parts []string
	for _, action := range result.Actions {
		switch action.Action {
		case table.ActionOptimize:
			parts = append(parts, fmt.Sprintf("optimized %d small files of %d into %d files",
				result.Stats.SmallFiles, result.Stats.LiveFiles, action.Files))
		case table.ActionCheckpoint:
			parts = append(parts, fmt.Sprintf("checkpointed %d live files after %d log entries",
				action.Files, result.Stats.EntriesSinceCheckpoint))
		case table.ActionCleanLog:
			parts = append(parts, fmt.Sprintf("deleted %d log entries of %d", action.Entries, result.Stats.LogEntries))
		case table.ActionVacuum:
			parts = append(parts, fmt.Sprintf("vacuumed %d files, %d bytes of %d dead",
				action.Files, action.Bytes, result.Stats.DeadBytes))
		}
	}
	return strings.Join(parts, "; ")
}

// wait blocks until nothing is queued or running.
func (maint *maintainer) wait() {
	maint.lock.Lock()
	defer maint.lock.Unlock()
	for len(maint.pending) > 0 || maint.busy {
		maint.cond.Wait()
	}
}

// close drains the queue and ends the worker.
func (maint *maintainer) close() {
	maint.lock.Lock()
	maint.closed = true
	maint.cond.Broadcast()
	for maint.working {
		maint.cond.Wait()
	}
	maint.lock.Unlock()
}
