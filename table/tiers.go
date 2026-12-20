package table

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/uhstray-io/stream/storage"
)

// Maintenance tiers. A tier is one kind of maintenance that a schedule
// runs on its own, from cheap and frequent to costly and rare:
//
//   - TierLightCompaction packs small files and writes a checkpoint, but
//     only when the table crosses the thresholds of DefaultPolicy. Most
//     runs only measure the table.
//   - TierFullCompaction packs every run of small files and writes a
//     checkpoint, whatever the thresholds.
//   - TierExpireSnapshots writes a checkpoint and deletes the log entries
//     of the versions the history setting no longer keeps (CleanLog).
//   - TierRemoveOrphans deletes the data files that no kept version reads:
//     those of expired versions, and those a crashed writer left (Vacuum).
//
// RunTier records each run under _maintenance/<tier>.json in the table
// location, so the last run of each tier is there for the dashboard and
// for the scheduler after a restart.

// Tier is one kind of table maintenance.
type Tier string

// The tiers, in the order a run of several does them.
const (
	TierLightCompaction Tier = "compact_light"
	TierFullCompaction  Tier = "compact_full"
	TierExpireSnapshots Tier = "expire_snapshots"
	TierRemoveOrphans   Tier = "remove_orphans"
)

// Tiers returns every tier, in the order a run of several does them.
func Tiers() []Tier {
	return []Tier{TierLightCompaction, TierFullCompaction, TierExpireSnapshots, TierRemoveOrphans}
}

// Known reports whether tier is one of Tiers.
func (tier Tier) Known() bool { return slices.Contains(Tiers(), tier) }

// History says how much of a table's history clean-up keeps. A version
// is kept when it is one of the latest Versions versions, or when it was
// committed within Period; a tag keeps its version too. The zero History
// keeps DefaultRetention.
type History struct {
	// Versions is how many of the latest versions to keep, however old.
	// 0 sets no count.
	Versions int
	// Period is how far back to keep every version. 0 means
	// DefaultRetention when Versions is 0, and no time rule when it is
	// not (see KeepVersions). A period below MinRetention is refused.
	Period time.Duration
}

// IsZero reports whether the history is the default one.
func (history History) IsZero() bool { return history.Versions == 0 && history.Period == 0 }

// Options returns the clean-up options that keep this history.
func (history History) Options() []VacuumOption {
	var opts []VacuumOption
	if history.Versions > 0 {
		opts = append(opts, KeepVersions(history.Versions))
	}
	if history.Period > 0 {
		opts = append(opts, Retention(history.Period))
	}
	return opts
}

// String says what the history keeps, such as "the latest 10 versions
// and 2 days".
func (history History) String() string {
	var parts []string
	switch {
	case history.Versions == 1:
		parts = append(parts, "the latest version")
	case history.Versions > 1:
		parts = append(parts, fmt.Sprintf("the latest %d versions", history.Versions))
	}
	if history.Period > 0 {
		parts = append(parts, "every version of the last "+lengthText(history.Period))
	}
	if len(parts) == 0 {
		return "every version of the last " + lengthText(DefaultRetention)
	}
	return strings.Join(parts, " and ")
}

// lengthText writes a length of time in the largest whole unit, such as
// "2 days" or "90 minutes".
func lengthText(length time.Duration) string {
	for _, unit := range []struct {
		name   string
		length time.Duration
	}{{"day", 24 * time.Hour}, {"hour", time.Hour}, {"minute", time.Minute}, {"second", time.Second}} {
		if length%unit.length != 0 {
			continue
		}
		count := int64(length / unit.length)
		if count == 1 {
			return "1 " + unit.name
		}
		return fmt.Sprintf("%d %ss", count, unit.name)
	}
	return length.String()
}

// maintenancePrefix is where a table records the last run of each tier.
const maintenancePrefix = "_maintenance/"

// MaintenanceRunFormat is the version of the run record's format.
const MaintenanceRunFormat = 1

// MaintenanceRun is the record of one run of a tier.
type MaintenanceRun struct {
	Format  int       `json:"format"`
	Tier    Tier      `json:"tier"`
	Started time.Time `json:"started"`
	Ended   time.Time `json:"ended"`
	// Error is why the run failed; empty when it did not.
	Error string `json:"error,omitempty"`
	// Version is the last version the run wrote (a compaction or a
	// checkpoint), 0 when it wrote none.
	Version int64 `json:"version,omitempty"`
	// FilesWritten counts the files a compaction wrote, FilesDeleted and
	// BytesFreed the data files a clean-up deleted, EntriesDeleted the
	// log entries.
	FilesWritten   int   `json:"filesWritten,omitempty"`
	FilesDeleted   int   `json:"filesDeleted,omitempty"`
	BytesFreed     int64 `json:"bytesFreed,omitempty"`
	EntriesDeleted int   `json:"entriesDeleted,omitempty"`
	// Summary says what the run did in one line.
	Summary string `json:"summary"`
}

// RunTier runs one maintenance tier on the table at location, keeping
// history, and records the run, failed or not. Like the operations it is
// made of, it is safe beside writers, readers and tag writes. A record
// that cannot be written is an error only when the run itself did not
// fail.
func RunTier(ctx context.Context, location string, tier Tier, history History) (MaintenanceRun, error) {
	if !tier.Known() {
		return MaintenanceRun{}, fmt.Errorf("table %s: unknown maintenance tier %q", location, tier)
	}
	run := MaintenanceRun{Format: MaintenanceRunFormat, Tier: tier, Started: time.Now().UTC()}
	err := run.do(ctx, location, history)
	run.Ended = time.Now().UTC()
	if err != nil {
		run.Error = err.Error()
		run.Summary = "failed: " + err.Error()
	}
	if recordErr := recordRun(ctx, location, run); recordErr != nil && err == nil {
		err = recordErr
	}
	return run, err
}

func (run *MaintenanceRun) do(ctx context.Context, location string, history History) error {
	var parts []string
	compact := func(always bool) error {
		if always {
			optimized, err := Optimize(ctx, location)
			if err != nil {
				return err
			}
			run.Version = max(run.Version, optimized.Version)
			run.FilesWritten += optimized.FilesWritten
			if optimized.FilesRewritten > 0 {
				parts = append(parts, fmt.Sprintf("packed %d files into %d", optimized.FilesRewritten, optimized.FilesWritten))
			} else {
				parts = append(parts, "no small files to pack")
			}
			written, err := Checkpoint(ctx, location)
			if err != nil {
				return err
			}
			run.Version = max(run.Version, written.Version)
			if written.Version > 0 {
				parts = append(parts, fmt.Sprintf("wrote a checkpoint of %d files", written.Files))
			} else {
				parts = append(parts, "the latest version is a checkpoint already")
			}
			return nil
		}
		policy := DefaultPolicy()
		policy.MaxLogEntries, policy.MinDeadByteRatio, policy.MinInterval = 0, 0, 0
		result, err := Maintain(ctx, location, policy)
		if err != nil {
			return err
		}
		for _, action := range result.Actions {
			run.Version = max(run.Version, action.Version)
			switch action.Action {
			case ActionOptimize:
				run.FilesWritten += action.Files
				parts = append(parts, fmt.Sprintf("packed %d files into %d", action.Replaced, action.Files))
			case ActionCheckpoint:
				parts = append(parts, fmt.Sprintf("wrote a checkpoint of %d files", action.Files))
			}
		}
		if len(result.Actions) == 0 {
			parts = append(parts, fmt.Sprintf("nothing to do: %d of %d live files are small, %d log entries since the checkpoint",
				result.Stats.SmallFiles, result.Stats.LiveFiles, result.Stats.EntriesSinceCheckpoint))
		}
		return nil
	}
	var err error
	switch run.Tier {
	case TierLightCompaction:
		err = compact(false)
	case TierFullCompaction:
		err = compact(true)
	case TierExpireSnapshots:
		var written CheckpointResult
		if written, err = Checkpoint(ctx, location); err != nil {
			break
		}
		run.Version = written.Version
		var cleaned CleanLogResult
		if cleaned, err = CleanLog(ctx, location, history.Options()...); err != nil {
			break
		}
		run.EntriesDeleted = cleaned.EntriesDeleted
		parts = append(parts, fmt.Sprintf("deleted %d log entries; the history starts at version %d (keeps %s)",
			cleaned.EntriesDeleted, cleaned.OldestVersion, history))
	case TierRemoveOrphans:
		var vacuumed VacuumResult
		if vacuumed, err = Vacuum(ctx, location, history.Options()...); err != nil {
			break
		}
		run.FilesDeleted, run.BytesFreed = vacuumed.FilesDeleted, vacuumed.BytesFreed
		parts = append(parts, fmt.Sprintf("deleted %d data files (%d bytes); kept %d (keeps %s)",
			vacuumed.FilesDeleted, vacuumed.BytesFreed, vacuumed.FilesKept, history))
	}
	run.Summary = strings.Join(parts, "; ")
	return err
}

func recordRun(ctx context.Context, location string, run MaintenanceRun) error {
	store, err := openStore(ctx, location)
	if err != nil {
		return err
	}
	data, err := json.Marshal(run)
	if err != nil {
		return store.errorf("encode the maintenance record: %w", err)
	}
	if err := store.b.Put(context.WithoutCancel(ctx), maintenancePrefix+string(run.Tier)+".json", bytes.NewReader(data)); err != nil {
		return store.errorf("record the %s run: %w", run.Tier, err)
	}
	return nil
}

// LastRuns returns the last recorded run of each tier of the table at
// location, in the order of Tiers. A tier that never ran has none. A record
// of another format is skipped, never misread.
func LastRuns(ctx context.Context, location string) ([]MaintenanceRun, error) {
	reader, err := openReader(ctx, location)
	if err != nil {
		return nil, err
	}
	var out []MaintenanceRun
	for _, tier := range Tiers() {
		data, err := reader.get(ctx, maintenancePrefix+string(tier)+".json")
		if errors.Is(err, storage.ErrNotExist) {
			continue
		}
		if err != nil {
			return nil, err
		}
		var run MaintenanceRun
		if json.Unmarshal(data, &run) != nil || run.Format != MaintenanceRunFormat || run.Tier != tier {
			continue
		}
		out = append(out, run)
	}
	return out, nil
}
