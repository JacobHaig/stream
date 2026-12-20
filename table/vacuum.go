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
	// retention is the time rule for versions: a version committed within
	// it is kept. fileAge is the age below which Vacuum keeps any data
	// file, the floor that protects a writer's uncommitted file.
	retention  time.Duration
	fileAge    time.Duration
	hasPeriod  bool
	versions   int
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

// KeepVersions keeps the latest count versions readable, however old they
// are. Together with Retention, a version is kept when either rule keeps
// it. Without Retention, the count is the only rule for versions: an
// older version's log entry goes at once, while a data file stays until
// it is MinRetention old, which protects a writer's file that is not
// committed yet. A reader part way through a version that falls out of
// the count can fail, so keep at least two. A count below 1 keeps no
// version by count.
func KeepVersions(count int) VacuumOption {
	return func(cfg *vacuumConfig) { cfg.versions = max(count, 0) }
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
	switch {
	case cfg.hasPeriod:
		cfg.fileAge = cfg.retention
	case cfg.versions > 0:
		cfg.retention, cfg.fileAge = 0, MinRetention
	default:
		cfg.retention, cfg.fileAge = DefaultRetention, DefaultRetention
	}
	if cfg.fileAge < MinRetention && !cfg.allowShort {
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
	// Cutoff is the time the run measured files against: a file is
	// deleted only when no retained version needs it, and the file itself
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
// older than the retention period, when it is one of the latest versions
// KeepVersions asks for, or when a tag pins it (see CreateTag). Every file
// any retained version reads —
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
// them, and a marked file is kept whatever its age (see Writer.Stage). A
// tag created while Vacuum runs is either kept or refused: Vacuum writes a
// claim before it reads the tags (see cleanup.go).
func Vacuum(ctx context.Context, location string, opts ...VacuumOption) (VacuumResult, error) {
	var cfg vacuumConfig
	if err := cfg.apply(opts); err != nil {
		return VacuumResult{}, err
	}
	store, err := openStore(ctx, location)
	if err != nil {
		return VacuumResult{}, err
	}
	now := time.Now().UTC()
	result := VacuumResult{Cutoff: now.Add(-cfg.fileAge), DryRun: cfg.dryRun}
	// The markers are read before the log. A staged epoch that commits in
	// between removes its marker after its log entry is there, so its files
	// are found by the one or by the other.
	staging, lapsed, err := store.stagingMarkers(ctx)
	if err != nil {
		return VacuumResult{}, store.errorf("vacuum: %w", err)
	}
	latest, err := store.latest(ctx)
	if err != nil {
		return VacuumResult{}, err
	}
	oldest := latest
	if latest > 0 {
		if oldest, err = store.oldestKeptVersion(ctx, latest, now.Add(-cfg.retention), cfg.versions); err != nil {
			return VacuumResult{}, err
		}
	}
	// The claim goes before the tags are read (see cleanup.go): a tag
	// created from here on either is read below or sees the claim.
	var claim *cleanUpClaim
	if !cfg.dryRun && latest > 0 {
		if claim, err = store.claimCleanUp(ctx, "vacuum", oldest); err != nil {
			return VacuumResult{}, err
		}
		defer claim.release(ctx)
	}
	needed, err := store.neededFiles(ctx, latest, oldest)
	if err != nil {
		return VacuumResult{}, err
	}
	// A lapsed marker goes before its files do: an epoch that comes back to
	// life looks for its marker before it commits.
	for _, key := range lapsed {
		if cfg.dryRun {
			break
		}
		if err := store.claimedDelete(ctx, claim, key); err != nil {
			return VacuumResult{}, store.errorf("vacuum: %w", err)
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
			if err := store.claimedDelete(ctx, claim, info.Key); err != nil {
				return VacuumResult{}, store.errorf("vacuum: %w", err)
			}
		}
		result.FilesDeleted++
		result.BytesFreed += info.Size
	}
	return result, nil
}

// neededFiles returns the paths of every data file that a version from
// oldest to latest or a tagged version reads. oldest is the oldest version
// the retention keeps (oldestKeptVersion). It keeps:
//
//   - the live files of the latest version, which a snapshot reads;
//   - the live files of each tagged version;
//   - the files each retained commit added, which the change feed of that
//     version reads;
//   - the files the commit one version newer removed, because those were
//     live at the retained version. Together with the live files of the
//     latest version that covers every file that was live at any retained
//     version: one that is not live at the latest version was removed by
//     some commit after it, and every commit in between is retained too.
func (store *store) neededFiles(ctx context.Context, latest, oldest int64) (map[string]struct{}, error) {
	needed := map[string]struct{}{}
	if latest == 0 {
		return needed, nil
	}
	current, err := store.stateAt(ctx, latest)
	if err != nil {
		return nil, err
	}
	for _, file := range current.live {
		needed[file.Path] = struct{}{}
	}
	// A tagged version keeps its live files, however old it is.
	pinned, err := store.pinned(ctx, current.tableID, latest)
	if err != nil {
		return nil, err
	}
	for _, version := range pinned {
		then, err := store.stateAt(ctx, version)
		if errors.Is(err, storage.ErrNotExist) {
			continue // its log entry is gone: nothing reads it any more
		}
		if err != nil {
			return nil, err
		}
		for _, file := range then.live {
			needed[file.Path] = struct{}{}
		}
	}
	var removedByNewer []string
	for version := latest; version >= oldest && version >= 1; version-- {
		commit, err := store.readCommit(ctx, version)
		if errors.Is(err, storage.ErrNotExist) {
			break // the log was cleaned up to here
		}
		if err != nil {
			return nil, err
		}
		for _, path := range removedByNewer {
			needed[path] = struct{}{}
		}
		removedByNewer = commit.Removes
		for _, file := range commit.Adds {
			needed[file.Path] = struct{}{}
		}
	}
	return needed, nil
}
