package deltacopy

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/uhstray-io/stream/storage"
)

// # Maintenance
//
// Without it the copy grows without end: one log entry per commit, and
// every data file a commit removed. So every CheckpointInterval Delta
// versions, a commit of the copy also
//
//  1. writes a Delta checkpoint of the new version: the log replayed to
//     that version as one Parquet file, in row groups, so a reader opens
//     the copy from it and the entries after it, not from version 0
//     (checkpoint.go);
//  2. deletes the log entries and checkpoints older than LogRetention
//     that the oldest checkpoint left covers (cleanup.go);
//  3. deletes the data files that no version still kept needs: files a
//     commit removed longer than FileRetention ago, and files no commit
//     ever named (cleanup.go).
//
// The names and the defaults are Delta's own: delta.checkpointInterval
// (10), delta.deletedFileRetentionDuration (a week) and
// delta.logRetentionDuration (30 days).

// Table properties that set the maintenance of a copy (see MaintenanceOf).
const (
	CheckpointIntervalProperty = "delta.copy.checkpointInterval"
	FileRetentionProperty      = "delta.copy.deletedFileRetentionDuration"
	LogRetentionProperty       = "delta.copy.logRetentionDuration"
)

// Defaults of the maintenance, as Delta has them.
const (
	DefaultCheckpointInterval = 10
	DefaultFileRetention      = 7 * 24 * time.Hour
	DefaultLogRetention       = 30 * 24 * time.Hour
	// DefaultCheckpointGroupRows is not Delta's: Delta writes a row group
	// as large as its Parquet writer's default size in bytes.
	DefaultCheckpointGroupRows = 1 << 14
)

// MinRetention is the shortest retention a property may set. A reader
// that opened an older version and reads its files later than this fails.
// It also keeps every file that a commit removes for at least this long,
// so no delete waits on the commit that removed the file to be durable.
const MinRetention = time.Hour

// Maintenance is how a copy keeps its log and folder bounded. A zero
// field takes its default.
type Maintenance struct {
	// CheckpointInterval is how many Delta versions apart checkpoints are.
	CheckpointInterval int
	// FileRetention is how long a data file stays after the commit that
	// removed it, so that a reader of an older version can still read it.
	FileRetention time.Duration
	// LogRetention is how long a log entry stays, so that a reader can
	// still open the version it wrote (time travel).
	LogRetention time.Duration
	// CheckpointGroupRows is how many actions a row group of a
	// checkpoint holds. The checkpoint is written a row group at a time,
	// so this, not the number of files, bounds the memory it takes.
	CheckpointGroupRows int
}

func (maintenance Maintenance) withDefaults() Maintenance {
	if maintenance.CheckpointInterval <= 0 {
		maintenance.CheckpointInterval = DefaultCheckpointInterval
	}
	if maintenance.FileRetention <= 0 {
		maintenance.FileRetention = DefaultFileRetention
	}
	if maintenance.LogRetention <= 0 {
		maintenance.LogRetention = DefaultLogRetention
	}
	if maintenance.CheckpointGroupRows <= 0 {
		maintenance.CheckpointGroupRows = DefaultCheckpointGroupRows
	}
	return maintenance
}

// MaintenanceOf reads the maintenance properties of a table. A value it
// cannot read, an interval below 1 and a retention below MinRetention
// are errors.
func MaintenanceOf(properties map[string]string) (Maintenance, error) {
	var out Maintenance
	if text, ok := properties[CheckpointIntervalProperty]; ok {
		interval, err := strconv.Atoi(strings.TrimSpace(text))
		if err != nil || interval < 1 {
			return Maintenance{}, fmt.Errorf("%s = %q: want a whole number of Delta versions, 1 or more", CheckpointIntervalProperty, text)
		}
		out.CheckpointInterval = interval
	}
	for _, setting := range []struct {
		name   string
		target *time.Duration
	}{{FileRetentionProperty, &out.FileRetention}, {LogRetentionProperty, &out.LogRetention}} {
		text, ok := properties[setting.name]
		if !ok {
			continue
		}
		period, err := ParseRetention(text)
		if err != nil {
			return Maintenance{}, fmt.Errorf("%s = %q: %w", setting.name, text, err)
		}
		*setting.target = period
	}
	return out, nil
}

// ParseRetention reads a retention period as Delta writes it ('interval 7
// days'; also weeks, hours, minutes and seconds) or as a Go duration
// ('168h'). It refuses a period below MinRetention.
func ParseRetention(text string) (time.Duration, error) {
	value := strings.ToLower(strings.TrimSpace(text))
	var period time.Duration
	if rest, isInterval := strings.CutPrefix(value, "interval"); isInterval {
		fields := strings.Fields(rest)
		if len(fields) != 2 {
			return 0, fmt.Errorf("want 'interval <count> <unit>', such as 'interval 7 days'")
		}
		count, err := strconv.ParseInt(fields[0], 10, 64)
		if err != nil || count < 0 {
			return 0, fmt.Errorf("%q is not a whole number", fields[0])
		}
		units := map[string]time.Duration{
			"week": 7 * 24 * time.Hour, "day": 24 * time.Hour, "hour": time.Hour,
			"minute": time.Minute, "second": time.Second,
		}
		unit, known := units[strings.TrimSuffix(fields[1], "s")]
		if !known {
			return 0, fmt.Errorf("unit %q: want weeks, days, hours, minutes or seconds", fields[1])
		}
		if count > int64(1<<62)/int64(unit) {
			return 0, fmt.Errorf("the period is too long")
		}
		period = time.Duration(count) * unit
	} else {
		parsed, err := time.ParseDuration(value)
		if err != nil {
			return 0, fmt.Errorf("want 'interval 7 days' or a duration such as '168h'")
		}
		period = parsed
	}
	if period < MinRetention {
		return 0, fmt.Errorf("the period is below the shortest allowed, %v", MinRetention)
	}
	return period, nil
}

// maintainIfDue runs the maintenance when the copy is a checkpoint
// interval past its last checkpoint. It runs inside the commit, after the
// log entry, with the commit's context, so its writes join the epoch's
// sync group as ordered writes behind the entry. It runs on every commit
// that finds the copy at its epoch, replays too, so a maintenance that a
// crash cut short is done by the next commit.
func (sink *Sink) maintainIfDue(ctx context.Context, bucket storage.Bucket) error {
	current, err := sink.load(ctx, bucket)
	if err != nil || !current.found {
		return err
	}
	last, err := sink.lastCheckpoint(ctx, bucket)
	if err != nil {
		return err
	}
	if current.version-max(last, 0) < int64(sink.config.Maintenance.CheckpointInterval) {
		return nil
	}
	if err := sink.maintain(ctx, bucket, current, last); err != nil {
		return fmt.Errorf("%s: %s: %w", SinkName, sink.config.Location, err)
	}
	return nil
}

// now is the copy's clock.
func (config Config) now() time.Time {
	if config.Clock != nil {
		return config.Clock()
	}
	return time.Now()
}
