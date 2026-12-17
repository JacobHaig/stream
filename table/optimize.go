package table

import (
	"context"
	"strconv"

	"github.com/uhstray-io/stream/storage"
	"github.com/uhstray-io/stream/zset"
)

// DefaultTargetFileSize is the file size Optimize packs small files toward.
const DefaultTargetFileSize = 32 << 20

// OptimizeOption configures Optimize.
type OptimizeOption func(*optimizeConfig)

type optimizeConfig struct{ targetBytes int64 }

// TargetFileSize sets the size Optimize packs small live files toward. A
// live file at or above it is already big enough and is left alone. A size
// below 1 means DefaultTargetFileSize.
func TargetFileSize(bytes int64) OptimizeOption {
	return func(cfg *optimizeConfig) { cfg.targetBytes = bytes }
}

// OptimizeResult says what one Optimize run did. A run that found nothing
// to do returns the zero value.
type OptimizeResult struct {
	// Version is the version the run wrote, or 0 when it wrote none.
	Version int64
	// FilesRewritten and BytesRewritten count the live files the run
	// replaced, FilesWritten and BytesWritten what it wrote in their
	// place. The difference is what Vacuum can later free.
	FilesRewritten int
	FilesWritten   int
	BytesRewritten int64
	BytesWritten   int64
	// ChangesRemoved is how many fewer changes the new files hold than the
	// ones they replace: rows that cancelled out, and repeats of one row
	// merged into a single weight.
	ChangesRemoved int64
}

// Optimize packs the small live files of the table at location into fewer,
// larger ones, and consolidates their weights so that rows which cancelled
// out across them disappear.
//
// It rewrites only the files that need it: live files below the target size
// (TargetFileSize, by default DefaultTargetFileSize) are grouped, in the
// order they became live, into runs that each fit one file of about the
// target size. A run of a single file is left alone, because rewriting one
// file on its own moves bytes without making the table quicker to read. A
// file whose commit records no size (a table written before the log
// recorded sizes) is left alone too.
//
// The commit it writes adds the new files, removes the ones they replace
// and sets dataChange=false, so the table's contents and its change feed do
// not change: the change feed reads the files each commit added, and those
// files stay where they are. Vacuum deletes them once no retained version
// needs them.
//
// Optimize is safe beside writers and readers. It claims its version with
// PutIfAbsent; if a writer takes that version first, Optimize starts again
// from the new one. If it is interrupted, the files it had written are
// orphans that no commit names, which readers never see and Vacuum collects.
func Optimize(ctx context.Context, location string, opts ...OptimizeOption) (OptimizeResult, error) {
	cfg := optimizeConfig{}
	for _, option := range opts {
		option(&cfg)
	}
	if cfg.targetBytes < 1 {
		cfg.targetBytes = DefaultTargetFileSize
	}
	store, err := openStore(ctx, location)
	if err != nil {
		return OptimizeResult{}, err
	}
	var result OptimizeResult
	err = store.retryMaintenance(ctx, OperationOptimize, func(ctx context.Context, current state) (bool, error) {
		result = OptimizeResult{}
		groups := packSmallFiles(current.live, cfg.targetBytes)
		if len(groups) == 0 {
			return false, nil
		}
		commit, err := store.maintenanceCommit(ctx, current, OperationOptimize)
		if err != nil {
			return false, err
		}
		var changesBefore int64
		for groupIndex, group := range groups {
			for _, file := range group {
				commit.Removes = append(commit.Removes, file.Path)
				result.FilesRewritten++
				result.BytesRewritten += file.Bytes
				changesBefore += file.Rows
			}
			// In a sync group the data file need not be ordered on its own:
			// only the log entry names it, and that entry is an ordered
			// write made after it.
			rows, err := readRowFiles(ctx, store, current.schema, group, nil)
			if err != nil {
				return false, err
			}
			merged := zset.Consolidate(rows)
			// Only a group covering the whole table must balance on its own.
			if len(group) == len(current.live) {
				for _, change := range merged {
					if change.Weight < 0 {
						return false, store.errorf("optimize version %d: row %v has negative total weight %d (corrupt table)", current.version, change.Row, change.Weight)
					}
				}
			}
			written, weights, err := store.writeRowsFile(storage.Defer(ctx), dataPath(commit.Version, commit.Txn+"-"+strconv.Itoa(groupIndex)), nil, merged)
			if err != nil {
				return false, err
			}
			if written.Rows == 0 {
				continue // every row in the group cancelled out
			}
			commit.Adds = append(commit.Adds, written)
			commit.RowsAdded += weights.added
			commit.RowsRemoved += weights.removed
			result.FilesWritten++
			result.BytesWritten += written.Bytes
		}
		result.ChangesRemoved = changesBefore - totalRows(commit.Adds)
		again, err := store.claimMaintenance(ctx, commit, current.versions)
		if err != nil || again {
			return again, err
		}
		result.Version = commit.Version
		return false, nil
	})
	if err != nil {
		return OptimizeResult{}, err
	}
	return result, nil
}

// packSmallFiles groups the files below target into runs that each fit one
// file of about target bytes. Files at or above target, and files whose
// size is unknown (0, from a commit written before the log recorded sizes),
// are left out, and so is a run of a single file. The files keep their live
// order, so the rows of the table keep theirs as far as a rewrite allows.
func packSmallFiles(live []AddFile, target int64) [][]AddFile {
	var groups [][]AddFile
	var group []AddFile
	var groupBytes int64
	closeGroup := func() {
		if len(group) > 1 {
			groups = append(groups, group)
		}
		group, groupBytes = nil, 0
	}
	for _, file := range live {
		if file.Bytes <= 0 || file.Bytes >= target {
			continue
		}
		if groupBytes+file.Bytes > target {
			closeGroup()
		}
		group = append(group, file)
		groupBytes += file.Bytes
	}
	closeGroup()
	return groups
}

// totalRows sums the changes of files.
func totalRows(files []AddFile) int64 {
	var total int64
	for _, file := range files {
		total += file.Rows
	}
	return total
}
