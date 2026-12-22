package deltacopy

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/uhstray-io/stream/storage"
)

// # Clean-up
//
// A version is kept while a reader may still read it:
//
//   - its files, while it was the latest version less than FileRetention
//     ago. A data file is deleted only when it is not live in the latest
//     version, no commit less than FileRetention ago removed it, and it
//     was written more than FileRetention ago. The last rule also deletes
//     a file that no commit ever named (an attempt that a crash cut
//     short and whose epoch then wrote other rows), and keeps a file of
//     a commit still being written, which is new.
//   - its log entry, while it is less than LogRetention old, by the
//     entry's modification time as Delta has it. The log must start at a
//     checkpoint, so the entries below the newest checkpoint that is at
//     or below the oldest kept version are deleted, oldest first, so that
//     a crash part way leaves a shorter log, never one with a hole.
//
// Durability (ADR-0011). Nothing is deleted on the strength of a write
// of the same commit. A file the commit being written removed is
// protected by the retention, which is at least MinRetention. The log is
// cut only at a checkpoint that an earlier commit wrote, that
// _last_checkpoint named before this commit began, and whose snapshot an
// earlier commit wrote too: an epoch begins only after the one before it
// is durable, so the cut never depends on a write a crash can still take
// back. The checkpoint the cut keeps is never deleted, and neither is the
// one _last_checkpoint names, so a reader that starts from the hint finds
// it.

// maintain writes the checkpoint of the copy's latest version, then
// deletes what no kept version needs. hint is the version
// _last_checkpoint named before this commit began.
func (sink *Sink) maintain(ctx context.Context, bucket storage.Bucket, current copyState, hint int64) error {
	settings := sink.config.Maintenance
	now := sink.config.now()
	fileCutoff := now.Add(-settings.FileRetention)
	listed, err := listLog(ctx, bucket)
	if err != nil {
		return err
	}
	snapshots, err := listSnapshots(ctx, bucket)
	if err != nil {
		return err
	}
	cutoff := fileCutoff.UnixMilli()
	base, err := buildSnapshot(ctx, bucket, snapshots, current.version, cutoff)
	if err != nil {
		return err
	}
	stats, err := sink.writeCheckpoint(ctx, bucket, current.version, cutoff)
	if err != nil {
		return err
	}
	// The clean-up deletes what the snapshot does not name, so it must
	// name every live file the copy holds. The checkpoint read all of it.
	if stats.live != liveDigest(current) {
		return fmt.Errorf("the replay of the log to version %d does not hold the %d live files the copy holds; nothing is deleted: delete the copy and stream writes it again",
			current.version, len(current.files))
	}
	// Only what an earlier commit wrote counts: the checkpoint the hint
	// named before this commit, and the snapshot this run started from.
	settled := min(hint, base)
	if err := expireLog(ctx, bucket, listed, settled, now.Add(-settings.LogRetention).UnixMilli()); err != nil {
		return err
	}
	// The snapshots below the settled one are not needed: the next run
	// starts from this run's, or, if a crash took that back, from the
	// settled one, and the log entries after it are all still there.
	for _, version := range snapshots {
		if version >= settled {
			break
		}
		if err := bucket.Delete(ctx, snapshotKey(version)); err != nil {
			return fmt.Errorf("delete %s: %w", snapshotKey(version), err)
		}
	}
	return deleteDataFiles(ctx, bucket, current.version, cutoff)
}

// expireLog deletes the log entries and checkpoints below the cut: the
// newest checkpoint at or below both the oldest version the log retention
// keeps and limit. listed is the log as it was before this commit's
// checkpoint, so the cut is always at a checkpoint an earlier commit
// wrote.
func expireLog(ctx context.Context, bucket storage.Bucket, listed listedLog, limit, cutoff int64) error {
	latest := int64(-1)
	for version := range listed.commits {
		latest = max(latest, version)
	}
	if latest < 0 || limit < 0 {
		return nil
	}
	keepFrom := latest
	for version := latest - 1; version >= 0; version-- {
		info, ok := listed.commits[version]
		if !ok || info.ModTime.UnixMilli() < cutoff {
			break
		}
		keepFrom = version
	}
	cut := int64(-1)
	for _, version := range listed.checkpoints {
		if version <= keepFrom && version <= limit {
			cut = version
		}
	}
	if cut <= 0 {
		return nil
	}
	var gone []int64
	for version := range listed.commits {
		if version < cut {
			gone = append(gone, version)
		}
	}
	slices.Sort(gone)
	checkpoints := listed.checkpoints
	for _, version := range gone {
		// A checkpoint below the cut goes with the entry of its version
		// or before, so the log stays a stretch that starts at a
		// checkpoint.
		for len(checkpoints) > 0 && checkpoints[0] <= version {
			if err := bucket.Delete(ctx, checkpointKey(checkpoints[0])); err != nil {
				return fmt.Errorf("delete %s: %w", checkpointKey(checkpoints[0]), err)
			}
			checkpoints = checkpoints[1:]
		}
		if err := bucket.Delete(ctx, logKey(version)); err != nil {
			return fmt.Errorf("delete %s: %w", logKey(version), err)
		}
	}
	for len(checkpoints) > 0 && checkpoints[0] < cut {
		if err := bucket.Delete(ctx, checkpointKey(checkpoints[0])); err != nil {
			return fmt.Errorf("delete %s: %w", checkpointKey(checkpoints[0]), err)
		}
		checkpoints = checkpoints[1:]
	}
	return nil
}

// deleteDataFiles deletes the data files that no kept version reads: not
// live in the latest version, not removed after cutoff (Unix
// milliseconds), and written before it. The snapshot of version names
// the files that are kept, sorted by path, as the listing is sorted by
// key, so the two are compared as they are read, and no list of files is
// held: a file is deleted as soon as the listing yields it, in key order
// as before. Every backend of the storage package yields objects it has
// already read (a folder's entries, a page, a copy of a map), so
// deleting what a listing has yielded does not disturb it.
//
// The checkpoint of the same maintenance read the same snapshot to its
// end line just before, so it names every file the replay keeps, and the
// live files in it are the ones the copy holds (maintain).
func deleteDataFiles(ctx context.Context, bucket storage.Bucket, version, cutoff int64) error {
	snapshot, err := openSnapshot(ctx, bucket, version, cutoff)
	if err != nil {
		return err
	}
	defer snapshot.Close()
	names := &keptNames{snapshot: snapshot, more: true}
	for info, err := range bucket.List(ctx, dataPrefix) {
		if err != nil {
			return fmt.Errorf("list the data files: %w", err)
		}
		if !isDataFile(info.Key) || info.ModTime.UnixMilli() >= cutoff {
			continue
		}
		kept, err := names.has(info.Key)
		if err != nil {
			return err
		}
		if kept {
			continue
		}
		if err := bucket.Delete(ctx, info.Key); err != nil {
			return fmt.Errorf("delete %s: %w", info.Key, err)
		}
	}
	return nil
}

// keptNames says which keys the snapshot names, asked in increasing
// order of key.
type keptNames struct {
	snapshot *snapshotReader
	named    []byte // the snapshot's path read last
	more     bool   // whether the snapshot has paths after named
}

func (names *keptNames) has(key string) (bool, error) {
	for names.more && string(names.named) < key {
		file, more, err := names.snapshot.next()
		if err != nil {
			return false, err
		}
		if names.more = more; more {
			names.named = append(names.named[:0], file.path...)
		}
	}
	return names.more && string(names.named) == key, nil
}

// dataPrefix starts the name of every data file of the copy.
const dataPrefix = "part-"

// isDataFile reports whether key is a data file the copy wrote: only
// those are ever deleted.
func isDataFile(key string) bool {
	return strings.HasPrefix(key, dataPrefix) && strings.HasSuffix(key, ".parquet") && !strings.Contains(key, "/")
}
