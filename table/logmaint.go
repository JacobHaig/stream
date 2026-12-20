package table

import (
	"cmp"
	"context"
	"errors"
	"maps"
	"slices"
	"time"

	"github.com/uhstray-io/stream/storage"
)

// CheckpointResult says what one Checkpoint run did.
type CheckpointResult struct {
	// Version is the version the run wrote, or 0 when the latest version
	// was already a checkpoint.
	Version int64
	// Files is the number of live files the checkpoint records.
	Files int
	// EntriesSkipped is how many log entries a reader of the new version
	// no longer has to read: the versions between the previous checkpoint
	// (or the start of the log) and this one.
	EntriesSkipped int64
}

// Checkpoint writes the live file set of the table at location into the
// log, with no change to the files themselves.
//
// Opening a table reads the log backwards from the latest version to the
// latest checkpoint, because a checkpoint says the live files are exactly
// the ones it lists. This bounds the work of opening a table independently
// of how often Optimize packs its files.
//
// The commit it writes changes no data, so the contents and the change
// feed do not change. It is safe beside writers and readers, and does
// nothing when the latest version is already a checkpoint.
func Checkpoint(ctx context.Context, location string) (CheckpointResult, error) {
	store, err := openStore(ctx, location)
	if err != nil {
		return CheckpointResult{}, err
	}
	var result CheckpointResult
	err = store.retryMaintenance(ctx, OperationCheckpoint, func(ctx context.Context, current state) (bool, error) {
		result = CheckpointResult{}
		if current.version == 0 {
			return false, nil
		}
		latestCommit, err := store.mustReadCommit(ctx, current.version)
		if err != nil {
			return false, err
		}
		if latestCommit.Checkpoint {
			return false, nil
		}
		since, err := store.sinceCheckpoint(ctx, current.version)
		if err != nil {
			return false, err
		}
		commit, err := store.maintenanceCommit(ctx, current, OperationCheckpoint)
		if err != nil {
			return false, err
		}
		commit.Adds = slices.Clone(current.live)
		commit.Checkpoint = true
		commit.Retractions = !current.noRemovals
		commit.Writers = slices.SortedFunc(maps.Values(current.writers), func(left, right WriterEpoch) int {
			return cmp.Or(cmp.Compare(left.Pipeline, right.Pipeline), cmp.Compare(left.Table, right.Table))
		})
		// A dynamic table's checkpoint repeats its schema, so that a reader
		// that stops at the checkpoint still finds one.
		commit.Schema = current.schema
		again, err := store.claimMaintenance(ctx, commit, current.versions)
		if err != nil || again {
			return again, err
		}
		result = CheckpointResult{Version: commit.Version, Files: len(commit.Adds), EntriesSkipped: since}
		return false, nil
	})
	if err != nil {
		return CheckpointResult{}, err
	}
	return result, nil
}

// sinceCheckpoint returns how many versions at or below version come after
// the latest checkpoint below it (every surviving version, when there is
// none).
func (store *store) sinceCheckpoint(ctx context.Context, version int64) (int64, error) {
	var since int64
	for walk := version; walk >= 1; walk-- {
		commit, err := store.readCommit(ctx, walk)
		if errors.Is(err, storage.ErrNotExist) {
			break
		}
		if err != nil {
			return 0, err
		}
		if commit.Checkpoint {
			break
		}
		since++
	}
	return since, nil
}

// CleanLogResult says what one CleanLog run did.
type CleanLogResult struct {
	// EntriesDeleted is the number of log entries the run deleted.
	EntriesDeleted int
	// OldestVersion is the oldest version left in the log. It is always a
	// checkpoint when the run deleted anything, so the table still opens.
	OldestVersion int64
	// Cutoff is the time the run measured against: a log entry is deleted
	// only when every version at or after it is outside the window.
	Cutoff time.Time
	// LineageDeleted is the number of lineage records the run deleted
	// with those entries: a version whose commit is gone cannot be given
	// the epochs that produced it, so its lineage describes nothing. This
	// is what keeps lineage retention in step with the log's.
	LineageDeleted int
	// DryRun reports whether the entries were counted but not deleted.
	DryRun bool
}

// CleanLog deletes the log entries of the table at location that no
// retained version needs.
//
// It keeps every version whose commit is no older than the retention
// period, the latest versions KeepVersions asks for, and every tagged
// version (see CreateTag), and it keeps enough
// history below them that the table still opens: the log always starts at a checkpoint, because a reader rebuilds
// the live file set by reading backwards to one. So it deletes the entries
// below the newest checkpoint that is at or below the oldest version
// inside the window, and nothing else.
//
// After it, reading a version older than the surviving log fails: its
// entry is gone. A source whose offset is that old has to be run again
// from the beginning, which is what the retention period is there to
// prevent — set it longer than the longest gap between runs of a pipeline
// that reads the table's change feed.
//
// Safety. CleanLog deletes oldest first, so what survives is always a
// stretch of versions ending at the latest one: a crash part way through
// leaves a shorter log, never one with a hole in it. It writes nothing, so
// it never competes with a writer for a version. A tag created while it
// runs is either kept or refused: CleanLog writes a claim before it reads
// the tags (see cleanup.go).
func CleanLog(ctx context.Context, location string, opts ...VacuumOption) (CleanLogResult, error) {
	var cfg vacuumConfig
	if err := cfg.apply(opts); err != nil {
		return CleanLogResult{}, err
	}
	store, err := openStore(ctx, location)
	if err != nil {
		return CleanLogResult{}, err
	}
	result := CleanLogResult{Cutoff: time.Now().UTC().Add(-cfg.retention), DryRun: cfg.dryRun}
	latest, err := store.latest(ctx)
	if err != nil {
		return CleanLogResult{}, err
	}
	if latest == 0 {
		return result, nil
	}
	oldest, err := store.logStart(ctx)
	if err != nil {
		return CleanLogResult{}, err
	}
	result.OldestVersion = oldest
	keepFrom, err := store.oldestKeptVersion(ctx, latest, result.Cutoff, cfg.versions)
	if err != nil {
		return CleanLogResult{}, err
	}
	cut, err := store.checkpointAtOrBelow(ctx, keepFrom, oldest)
	if err != nil || cut == 0 {
		return result, err
	}
	// The claim goes before the tags are read (see cleanup.go): a tag
	// created from here on either is read below or sees the claim.
	var claim *cleanUpClaim
	if !cfg.dryRun {
		if claim, err = store.claimCleanUp(ctx, "log clean-up", cut); err != nil {
			return CleanLogResult{}, err
		}
		defer claim.release(ctx)
	}
	// A tagged version keeps its log entry and those a reader of it
	// reads: back to the checkpoint at or below it.
	latestCommit, err := store.mustReadCommit(ctx, latest)
	if err != nil {
		return CleanLogResult{}, err
	}
	pinned, err := store.pinned(ctx, latestCommit.TableID, latest)
	if err != nil {
		return CleanLogResult{}, err
	}
	if len(pinned) > 0 && pinned[0] < keepFrom {
		if cut, err = store.checkpointAtOrBelow(ctx, pinned[0], oldest); err != nil || cut == 0 {
			return result, err
		}
	}
	// Delete oldest first, so that what is left is always the newest
	// stretch of versions.
	for gone := oldest; gone < cut; gone++ {
		if !cfg.dryRun {
			if err := store.claimedDelete(ctx, claim, logKey(gone)); err != nil {
				return CleanLogResult{}, store.errorf("clean log: version %d: %w", gone, err)
			}
		}
		result.EntriesDeleted++
	}
	result.OldestVersion = cut
	if !cfg.dryRun {
		if result.LineageDeleted, err = store.expireLineageBelow(ctx, cut); err != nil {
			return CleanLogResult{}, err
		}
	}
	return result, nil
}

// checkpointAtOrBelow returns the newest checkpoint above oldest and at or
// below version: where the log can start so that version still opens. It
// returns 0 when there is none, or when the log has a hole, which clean-up
// leaves alone.
func (store *store) checkpointAtOrBelow(ctx context.Context, version, oldest int64) (int64, error) {
	for walk := version; walk > oldest; walk-- {
		commit, err := store.readCommit(ctx, walk)
		if errors.Is(err, storage.ErrNotExist) {
			return 0, nil
		}
		if err != nil {
			return 0, err
		}
		if commit.Checkpoint {
			return walk, nil
		}
	}
	return 0, nil
}

// oldestKeptVersion returns the oldest version the retention keeps: every
// version back from latest whose commit is no older than cutoff or that is
// one of the latest versions (when versions is above 0). It returns latest
// when no older version is kept.
func (store *store) oldestKeptVersion(ctx context.Context, latest int64, cutoff time.Time, versions int) (int64, error) {
	keepFrom := latest
	for version := latest - 1; version >= 1; version-- {
		if latest-version >= int64(versions) {
			commit, err := store.readCommit(ctx, version)
			if errors.Is(err, storage.ErrNotExist) {
				break
			}
			if err != nil {
				return 0, err
			}
			if commit.Timestamp.Before(cutoff) {
				break
			}
		} else if found, err := store.exists(ctx, logKey(version)); err != nil {
			return 0, err
		} else if !found {
			break
		}
		keepFrom = version
	}
	return keepFrom, nil
}

// logStart returns the oldest version still in the log, or 0 for a table
// with no commits. CleanLog deletes oldest first, so the log is always a
// stretch of versions from here to the latest one.
func (store *store) logStart(ctx context.Context) (int64, error) {
	var oldest int64
	for info, err := range store.b.List(ctx, logPrefix) {
		if err != nil {
			return 0, store.errorf("list log: %w", err)
		}
		if version, isEntry := parseLogKey(info.Key); isEntry && (oldest == 0 || version < oldest) {
			oldest = version
		}
	}
	return oldest, nil
}
