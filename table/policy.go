package table

import (
	"context"
	"errors"
	"time"
)

// Stats is the measured size of a table: what its latest version reads,
// what is stored under it, and how long its log is. Measure reads it.
type Stats struct {
	// Version is the latest version, 0 for a table with no commits.
	Version int64
	// LiveFiles and LiveBytes are the data files the latest version reads.
	LiveFiles int
	LiveBytes int64
	// SmallFiles counts the live files below the size Measure was given.
	SmallFiles int
	// StoredFiles and StoredBytes count every data file under the
	// location, live or not. DeadBytes is what the latest version does
	// not read: files that Optimize or Compact replaced, and orphans left
	// by an interrupted write. Vacuum frees them once they are past the
	// retention period.
	StoredFiles int
	StoredBytes int64
	DeadBytes   int64
	// LogEntries is how many versions the log still holds, and
	// EntriesSinceCheckpoint how many of those come after its latest
	// checkpoint. The second is what opening the table has to read.
	LogEntries             int64
	EntriesSinceCheckpoint int64
	// OldestVersion is the oldest version still in the log.
	OldestVersion int64
}

// SmallFileRatio is the share of the live files that are small, 0 for a
// table with no live files.
func (stats Stats) SmallFileRatio() float64 {
	if stats.LiveFiles == 0 {
		return 0
	}
	return float64(stats.SmallFiles) / float64(stats.LiveFiles)
}

// DeadByteRatio is the share of the stored bytes no live version reads, 0
// for a table with no stored bytes.
func (stats Stats) DeadByteRatio() float64 {
	if stats.StoredBytes == 0 {
		return 0
	}
	return float64(stats.DeadBytes) / float64(stats.StoredBytes)
}

// Measure reads the size of the table at location. A live file below
// smallFileSize counts as small; 0 means DefaultTargetFileSize.
//
// It reads the log entries it needs and lists the data files; it reads no
// data file. The listing is why it is not free: run it on a timer, not
// after every commit.
func Measure(ctx context.Context, location string, smallFileSize int64) (Stats, error) {
	if smallFileSize <= 0 {
		smallFileSize = DefaultTargetFileSize
	}
	store, err := openStore(ctx, location)
	if err != nil {
		return Stats{}, err
	}
	var stats Stats
	if stats.Version, err = store.latest(ctx); err != nil {
		return Stats{}, err
	}
	if stats.Version == 0 {
		return stats, nil
	}
	current, err := store.stateAt(ctx, stats.Version)
	if err != nil {
		return Stats{}, err
	}
	live := map[string]struct{}{}
	for _, file := range current.live {
		live[file.Path] = struct{}{}
		stats.LiveFiles++
		stats.LiveBytes += file.Bytes
		if file.Bytes > 0 && file.Bytes < smallFileSize {
			stats.SmallFiles++
		}
	}
	for info, err := range store.b.List(ctx, dataPrefix) {
		if err != nil {
			return Stats{}, store.errorf("measure: list data files: %w", err)
		}
		stats.StoredFiles++
		stats.StoredBytes += info.Size
		if _, ok := live[info.Key]; !ok {
			stats.DeadBytes += info.Size
		}
	}
	if stats.OldestVersion, err = store.logStart(ctx); err != nil {
		return Stats{}, err
	}
	stats.OldestVersion = max(stats.OldestVersion, 1)
	stats.LogEntries = stats.Version - stats.OldestVersion + 1
	if stats.EntriesSinceCheckpoint, err = store.sinceCheckpoint(ctx, stats.Version); err != nil {
		return Stats{}, err
	}
	return stats, nil
}

// Action is one maintenance action a Policy can ask for.
type Action string

// The actions, in the order Maintain runs them.
const (
	// ActionOptimize packs the small live files into larger ones.
	ActionOptimize Action = "optimize"
	// ActionCheckpoint writes the live file set into the log.
	ActionCheckpoint Action = "checkpoint"
	// ActionCleanLog deletes log entries past the retention period.
	ActionCleanLog Action = "clean_log"
	// ActionVacuum deletes data files past the retention period.
	ActionVacuum Action = "vacuum"
)

// Policy says when a table's maintenance runs. The zero Policy does
// nothing; DefaultPolicy returns the settings a managed table uses.
//
// Every threshold is measured, not guessed: Decide takes a Stats that
// Measure read from the table, so the same numbers decide the same way
// wherever the table lives and however many cores ran the pipeline.
type Policy struct {
	// Enabled turns the policy on. The zero Policy is off, so a table is
	// managed only when something says it should be.
	Enabled bool
	// TargetFileSize is the size Optimize packs small files toward, and
	// the size below which a live file counts as small. 0 means
	// DefaultTargetFileSize.
	TargetFileSize int64
	// MinSmallFiles is how many small live files a table needs before it
	// is worth optimizing, and MinSmallFileRatio what share of its live
	// files they must be. Both must hold.
	MinSmallFiles     int
	MinSmallFileRatio float64
	// MaxEntriesSinceCheckpoint is how many log entries may follow the
	// latest checkpoint before a new one is written. It bounds what
	// opening the table reads.
	MaxEntriesSinceCheckpoint int64
	// MaxLogEntries is how long the log may grow before old entries are
	// deleted.
	MaxLogEntries int64
	// MinDeadByteRatio is the share of the stored bytes that no live
	// version reads at which a vacuum runs.
	MinDeadByteRatio float64
	// Retention is how far back the table stays readable. 0 means
	// DefaultRetention. A period below MinRetention needs
	// AllowShortRetention.
	// ShortRetentionAllowed lets Retention go below MinRetention; see
	// AllowShortRetention for why that is unsafe in general.
	Retention             time.Duration
	ShortRetentionAllowed bool
	// MinInterval is the shortest time between two runs of Maintain on one
	// table. It keeps the listing that Measure makes off the path of a
	// pipeline that commits often. 0 means no limit.
	MinInterval time.Duration
}

// DefaultPolicy returns the settings a managed table uses: optimize once
// at least 16 small files make up half the live files, checkpoint every
// 100 log entries, clean the log past 1000 entries, vacuum once a third of
// the stored bytes is dead, a week of retention, and at most one run a
// minute.
func DefaultPolicy() Policy {
	return Policy{
		Enabled:                   true,
		TargetFileSize:            DefaultTargetFileSize,
		MinSmallFiles:             16,
		MinSmallFileRatio:         0.5,
		MaxEntriesSinceCheckpoint: 100,
		MaxLogEntries:             1000,
		MinDeadByteRatio:          0.33,
		Retention:                 DefaultRetention,
		MinInterval:               time.Minute,
	}
}

// maintenanceOrder is the order the actions run in: optimize first,
// because it is what makes files dead; then a checkpoint, which gives the
// log cleanup a boundary to stop at; then the two deletions.
var maintenanceOrder = []Action{ActionOptimize, ActionCheckpoint, ActionCleanLog, ActionVacuum}

// Decide returns the actions the policy asks for from stats, in the order
// to run them.
func (policy Policy) Decide(stats Stats) []Action {
	var actions []Action
	for _, action := range maintenanceOrder {
		if policy.wants(action, stats) {
			actions = append(actions, action)
		}
	}
	return actions
}

// wants reports whether the policy asks for one action from stats.
func (policy Policy) wants(action Action, stats Stats) bool {
	if !policy.Enabled || stats.Version == 0 {
		return false
	}
	switch action {
	case ActionOptimize:
		return policy.MinSmallFiles > 0 && stats.SmallFiles >= policy.MinSmallFiles &&
			stats.SmallFileRatio() >= policy.MinSmallFileRatio
	case ActionCheckpoint:
		return policy.MaxEntriesSinceCheckpoint > 0 && stats.EntriesSinceCheckpoint >= policy.MaxEntriesSinceCheckpoint
	case ActionCleanLog:
		return policy.MaxLogEntries > 0 && stats.LogEntries > policy.MaxLogEntries
	case ActionVacuum:
		return policy.MinDeadByteRatio > 0 && stats.DeadByteRatio() >= policy.MinDeadByteRatio
	}
	return false
}

// apply updates stats with what an action did, so that the actions after
// it in one run decide from the table as it is now. An optimize is what
// makes a vacuum worth running, and both happen in the same run.
func (stats Stats) apply(action ActionResult) Stats {
	switch action.Action {
	case ActionOptimize:
		stats.LiveFiles += action.Files - action.Replaced
		stats.LiveBytes += action.Bytes - action.ReplacedBytes
		stats.SmallFiles = 0
		stats.StoredFiles += action.Files
		stats.StoredBytes += action.Bytes
		stats.DeadBytes += action.ReplacedBytes
	case ActionCheckpoint:
		stats.EntriesSinceCheckpoint = 0
	case ActionCleanLog:
		stats.LogEntries -= int64(action.Entries)
		stats.OldestVersion += int64(action.Entries)
	case ActionVacuum:
		stats.StoredFiles -= action.Files
		stats.StoredBytes -= action.Bytes
		stats.DeadBytes -= action.Bytes
	}
	if action.Version > 0 {
		stats.Version = action.Version
		stats.LogEntries++
		if action.Action != ActionCheckpoint {
			stats.EntriesSinceCheckpoint++
		}
	}
	return stats
}

// ActionResult is what one action of Maintain did.
type ActionResult struct {
	Action Action
	// Version is the version the action wrote, 0 when it wrote none.
	Version int64
	// Files is how many files it wrote (optimize), recorded
	// (checkpoint) or deleted (vacuum), and Bytes how many bytes it wrote
	// or freed.
	Files int
	Bytes int64
	// Entries is how many log entries a clean log deleted.
	Entries int
	// Replaced and ReplacedBytes are the live files an optimize took out
	// of the live set, which a vacuum can free once they are past the
	// retention period.
	Replaced      int
	ReplacedBytes int64
	// Duration is how long the action took.
	Duration time.Duration
}

// Changed reports whether the action did anything.
func (result ActionResult) Changed() bool {
	return result.Version > 0 || result.Files > 0 || result.Entries > 0
}

// MaintainResult is what one Maintain run did.
type MaintainResult struct {
	Stats   Stats
	Actions []ActionResult
}

// Maintain measures the table at location, asks policy what to do, and
// does it. It returns the measurements and what each action did; a policy
// that is off, or a table that crosses no threshold, does nothing and
// returns an empty result.
//
// Nothing it runs writes to the table's data: optimize and checkpoint
// claim a version with PutIfAbsent, as a writer does, so a writer never
// waits for them, and vacuum and the log cleanup only delete what no
// retained version needs. Run it on its own goroutine, away from the
// pipeline's sync group, so that its writes are durable on their own and
// settle nothing of the epoch's.
func Maintain(ctx context.Context, location string, policy Policy) (MaintainResult, error) {
	if !policy.Enabled {
		return MaintainResult{}, nil
	}
	stats, err := Measure(ctx, location, policy.TargetFileSize)
	if err != nil {
		return MaintainResult{}, err
	}
	result := MaintainResult{Stats: stats}
	working := stats
	for _, action := range maintenanceOrder {
		if !policy.wants(action, working) {
			continue
		}
		if err := ctx.Err(); err != nil {
			return result, err
		}
		done, err := policy.run(ctx, location, action)
		if err != nil {
			return result, err
		}
		working = working.apply(done)
		result.Actions = append(result.Actions, done)
	}
	return result, nil
}

// run does one action and times it.
func (policy Policy) run(ctx context.Context, location string, action Action) (ActionResult, error) {
	started := time.Now()
	result := ActionResult{Action: action}
	var err error
	switch action {
	case ActionOptimize:
		var optimized OptimizeResult
		optimized, err = Optimize(ctx, location, TargetFileSize(policy.TargetFileSize))
		result.Version, result.Files, result.Bytes = optimized.Version, optimized.FilesWritten, optimized.BytesWritten
		result.Replaced, result.ReplacedBytes = optimized.FilesRewritten, optimized.BytesRewritten
	case ActionCheckpoint:
		var written CheckpointResult
		written, err = Checkpoint(ctx, location)
		result.Version, result.Files = written.Version, written.Files
	case ActionCleanLog:
		var cleaned CleanLogResult
		cleaned, err = CleanLog(ctx, location, policy.retentionOptions()...)
		result.Entries = cleaned.EntriesDeleted
	case ActionVacuum:
		var vacuumed VacuumResult
		vacuumed, err = Vacuum(ctx, location, policy.retentionOptions()...)
		result.Files, result.Bytes = vacuumed.FilesDeleted, vacuumed.BytesFreed
	default:
		err = errors.New("table: unknown maintenance action " + string(action))
	}
	result.Duration = time.Since(started)
	if err != nil {
		return ActionResult{}, err
	}
	return result, nil
}

func (policy Policy) retentionOptions() []VacuumOption {
	opts := []VacuumOption{}
	if policy.Retention > 0 || policy.ShortRetentionAllowed {
		opts = append(opts, Retention(policy.Retention))
	}
	if policy.ShortRetentionAllowed {
		opts = append(opts, AllowShortRetention())
	}
	return opts
}
