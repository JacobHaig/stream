package table

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/uhstray-io/stream/storage"
)

// Retention periods for Vacuum and CleanLog.
const (
	// DefaultRetention is how far back a table stays readable when nothing
	// asks for another period: a week. Within it, every version's snapshot
	// and change feed can still be read.
	DefaultRetention = 7 * 24 * time.Hour
	// MinRetention is the shortest retention Vacuum and CleanLog accept
	// without AllowShortRetention. It is the floor that keeps a running
	// writer's data file, written but not yet committed, from being taken
	// for an orphan and deleted.
	MinRetention = time.Hour
)

// ErrRetentionTooShort is the error (wrapped) of a Vacuum or CleanLog asked
// for a retention below MinRetention without AllowShortRetention.
var ErrRetentionTooShort = errors.New("table: retention is below the minimum")

// VacuumOption configures Vacuum and CleanLog.
type VacuumOption func(*vacuumConfig)

type vacuumConfig struct {
	retention  time.Duration
	hasPeriod  bool
	allowShort bool
	dryRun     bool
}

// Retention sets how far back the table stays readable. Files and log
// entries that only a version older than it needs are deleted. The default
// is DefaultRetention; a period below MinRetention needs
// AllowShortRetention as well.
func Retention(period time.Duration) VacuumOption {
	return func(cfg *vacuumConfig) { cfg.retention, cfg.hasPeriod = period, true }
}

// AllowShortRetention lets Retention go below MinRetention.
//
// It is unsafe in general: a writer that has written its data file but not
// yet its log entry looks exactly like an orphan, and a reader that is part
// way through a snapshot still needs the files of the version it started
// at. Use it only when no writer and no reader is running, or in a test.
func AllowShortRetention() VacuumOption {
	return func(cfg *vacuumConfig) { cfg.allowShort = true }
}

// DryRun makes Vacuum and CleanLog report what they would delete and delete
// nothing.
func DryRun() VacuumOption {
	return func(cfg *vacuumConfig) { cfg.dryRun = true }
}

func (cfg *vacuumConfig) apply(opts []VacuumOption) error {
	for _, option := range opts {
		option(cfg)
	}
	if !cfg.hasPeriod {
		cfg.retention = DefaultRetention
	}
	if cfg.retention < MinRetention && !cfg.allowShort {
		return fmt.Errorf("%w: %v is below %v; pass AllowShortRetention to use it anyway",
			ErrRetentionTooShort, cfg.retention, MinRetention)
	}
	return nil
}

// VacuumResult says what one Vacuum run did.
type VacuumResult struct {
	// FilesDeleted and BytesFreed count the data files the run deleted.
	FilesDeleted int
	BytesFreed   int64
	// FilesKept and BytesKept count the data files it kept: those a
	// retained version still needs, and those too young to be sure of.
	FilesKept int
	BytesKept int64
	// Cutoff is the time the run measured against: a file is deleted only
	// when no version at or after it needs the file, and the file itself
	// was last written at or before it.
	Cutoff time.Time
	// OldestRetainedVersion is the oldest version whose files were kept, or
	// the latest version when no older one is inside the window.
	OldestRetainedVersion int64
	// DryRun reports whether the files were counted but not deleted.
	DryRun bool
}

// Vacuum deletes the data files of the table at location that no retained
// version needs: files that fell out of the live set longer ago than the
// retention period, and orphans left by a writer or an Optimize that was
// interrupted between writing a file and committing it.
//
// A version is retained when it is the latest one, when its commit is no
// older than the retention period, or when a tag pins it (see CreateTag). Every file any retained version reads —
// the live files of each one, and the files each of their commits added for
// the change feed — is kept. Reading a version older than the window fails
// after a Vacuum, which is what the window is for: pick a retention longer
// than the longest reader and the longest gap between runs of a pipeline
// that reads the table's change feed.
//
// Safety. Vacuum never writes to the log, so it never competes with a
// writer for a version, and it never makes a writer wait. It works out
// everything it may delete before it deletes anything, and every file it
// deletes was already unreachable from a retained version, so a crash part
// way through leaves a table that reads exactly as it did before: the files
// that are gone were not needed, and the ones left are still there. A file
// written since Vacuum listed the location is not a candidate at all. A
// file an uncommitted writer holds is kept by its age, which is why
// retention has a floor (MinRetention). An epoch that stages many files
// before it commits them can run for longer than any retention, so it marks
// them, and a marked file is kept whatever its age (see Writer.Stage).
func Vacuum(ctx context.Context, location string, opts ...VacuumOption) (VacuumResult, error) {
	var cfg vacuumConfig
	if err := cfg.apply(opts); err != nil {
		return VacuumResult{}, err
	}
	store, err := openStore(ctx, location)
	if err != nil {
		return VacuumResult{}, err
	}
	result := VacuumResult{Cutoff: time.Now().UTC().Add(-cfg.retention), DryRun: cfg.dryRun}
	// The markers are read before the log. A staged epoch that commits in
	// between removes its marker after its log entry is there, so its files
	// are found by the one or by the other.
	staging, lapsed, err := store.stagingMarkers(ctx)
	if err != nil {
		return VacuumResult{}, store.errorf("vacuum: %w", err)
	}
	needed, oldest, err := store.neededFiles(ctx, result.Cutoff)
	if err != nil {
		return VacuumResult{}, err
	}
	// A lapsed marker goes before its files do: an epoch that comes back to
	// life looks for its marker before it commits.
	for _, key := range lapsed {
		if cfg.dryRun {
			break
		}
		if err := store.b.Delete(ctx, key); err != nil {
			return VacuumResult{}, store.errorf("vacuum: delete %s: %w", key, err)
		}
	}
	result.OldestRetainedVersion = oldest
	for info, err := range store.b.List(ctx, dataPrefix) {
		if err != nil {
			return VacuumResult{}, store.errorf("vacuum: list data files: %w", err)
		}
		if _, ok := needed[info.Key]; ok || staging[stagedTxn(info.Key)] || info.ModTime.IsZero() || info.ModTime.After(result.Cutoff) {
			result.FilesKept++
			result.BytesKept += info.Size
			continue
		}
		if !cfg.dryRun {
			if err := store.b.Delete(ctx, info.Key); err != nil {
				return VacuumResult{}, store.errorf("vacuum: delete %s: %w", info.Key, err)
			}
		}
		result.FilesDeleted++
		result.BytesFreed += info.Size
	}
	return result, nil
}

// neededFiles returns the paths of every data file a version at or after
// cutoff or a tagged version reads, and the oldest version it looked at
// inside the window. It walks the log back
// from the latest version until it reaches a commit older than cutoff, or
// the start of the log, and keeps:
//
//   - the live files of the latest version, which a snapshot reads;
//   - the files each retained commit added, which the change feed of that
//     version reads;
//   - the files the commit one version newer removed, because those were
//     live at the retained version. Together with the live files of the
//     latest version that covers every file that was live at any retained
//     version: one that is not live at the latest version was removed by
//     some commit after it, and every commit in between is retained too.
func (store *store) neededFiles(ctx context.Context, cutoff time.Time) (map[string]struct{}, int64, error) {
	latest, err := store.latest(ctx)
	if err != nil {
		return nil, 0, err
	}
	needed := map[string]struct{}{}
	if latest == 0 {
		return needed, 0, nil
	}
	current, err := store.stateAt(ctx, latest)
	if err != nil {
		return nil, 0, err
	}
	for _, file := range current.live {
		needed[file.Path] = struct{}{}
	}
	// A tagged version keeps its live files, however old it is.
	pinned, err := store.pinned(ctx, current.tableID, latest)
	if err != nil {
		return nil, 0, err
	}
	for _, version := range pinned {
		then, err := store.stateAt(ctx, version)
		if errors.Is(err, storage.ErrNotExist) {
			continue // its log entry is gone: nothing reads it any more
		}
		if err != nil {
			return nil, 0, err
		}
		for _, file := range then.live {
			needed[file.Path] = struct{}{}
		}
	}
	oldest := latest
	var removedByNewer []string
	for version := latest; version >= 1; version-- {
		commit, err := store.readCommit(ctx, version)
		if errors.Is(err, storage.ErrNotExist) {
			break // the log was cleaned up to here
		}
		if err != nil {
			return nil, 0, err
		}
		if version != latest && commit.Timestamp.Before(cutoff) {
			break
		}
		oldest = version
		for _, path := range removedByNewer {
			needed[path] = struct{}{}
		}
		removedByNewer = commit.Removes
		for _, file := range commit.Adds {
			needed[file.Path] = struct{}{}
		}
	}
	return needed, oldest, nil
}
