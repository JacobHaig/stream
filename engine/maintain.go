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

// maintainer runs table maintenance for one pipeline, off the commit path.
// One goroutine does the work, so two tables are never maintained at the
// same time and the cost stays bounded.
type maintainer struct {
	run *runner
	// ctx is the run's context, not an epoch's: maintenance outlives the
	// epoch that queued it, and stops when the run does.
	ctx context.Context

	lock    sync.Mutex
	cond    *sync.Cond
	pending map[string]string    // table name -> location
	last    map[string]time.Time // when each table was last maintained
	busy    bool
	closed  bool
	working bool
}

func newMaintainer(ctx context.Context, run *runner) *maintainer {
	maint := &maintainer{run: run, ctx: ctx, pending: map[string]string{}, last: map[string]time.Time{}}
	maint.cond = sync.NewCond(&maint.lock)
	return maint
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
		if !maint.policyFor(writtenTable.Name()).Enabled || writtenTable.Location() == "" {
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
		policy := maint.policyFor(name)
		if wait := policy.MinInterval; wait > 0 && time.Since(maint.last[name]) < wait {
			// Too soon since the last run: the measurement costs a
			// listing, so it stays off the path of a pipeline that
			// commits often.
			maint.cond.Broadcast()
			maint.lock.Unlock()
			continue
		}
		maint.last[name] = time.Now()
		maint.busy = true
		maint.lock.Unlock()

		maint.maintain(name, location, policy)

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
