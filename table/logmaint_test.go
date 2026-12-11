package table_test

import (
	"maps"
	"strings"
	"testing"
	"time"

	"github.com/uhstray-io/stream/storage"
	"github.com/uhstray-io/stream/table"
	"github.com/uhstray-io/stream/zset"
)

// logKeys lists the log entries that really exist under loc, hint aside.
func logKeys(t *testing.T, loc string) []string {
	t.Helper()
	bucket, err := storage.Open(t.Context(), loc)
	if err != nil {
		t.Fatal(err)
	}
	var keys []string
	for info, err := range bucket.List(t.Context(), "_log/") {
		if err != nil {
			t.Fatal(err)
		}
		if strings.HasSuffix(info.Key, ".json") {
			keys = append(keys, info.Key)
		}
	}
	return keys
}

func TestCheckpointRecordsTheLiveFiles(t *testing.T) {
	eachLocation(t, func(t *testing.T, loc string) {
		commitEach(t, loc, manyRows(0, 2), manyRows(2, 2), manyRows(4, 2))
		before := snapshotMap(t, loc)
		beforeFeed := feed(t, loc)
		live := liveFiles(t, loc)

		result, err := table.Checkpoint(t.Context(), loc)
		if err != nil {
			t.Fatal(err)
		}
		if result.Version != 4 || result.Files != len(live) {
			t.Fatalf("checkpoint = %+v, want version 4 with %d files", result, len(live))
		}
		if result.EntriesSkipped != 3 {
			t.Fatalf("checkpoint skips %d entries, want 3", result.EntriesSkipped)
		}
		commits, err := table.Log(t.Context(), loc)
		if err != nil {
			t.Fatal(err)
		}
		last := commits[len(commits)-1]
		if !last.Checkpoint || last.DataChange || last.Operation != table.OperationCheckpoint {
			t.Fatalf("the checkpoint commit is %+v", last)
		}
		if got := snapshotMap(t, loc); !maps.Equal(got, before) {
			t.Fatalf("checkpoint changed the contents:\n got %v\nwant %v", got, before)
		}
		if got := feed(t, loc); len(got) != len(beforeFeed) {
			t.Fatalf("checkpoint changed the change feed: %d entries, want %d", len(got), len(beforeFeed))
		}
		// A second run has nothing to do.
		if result, err = table.Checkpoint(t.Context(), loc); err != nil || result.Version != 0 {
			t.Fatalf("second checkpoint = %+v, %v; want nothing to do", result, err)
		}
	})
}

// A checkpoint that does not consolidate must say that its files hold a
// retraction, so that readers do not take them in order.
func TestCheckpointRecordsRetractions(t *testing.T) {
	eachLocation(t, func(t *testing.T, loc string) {
		writer := mustOpen(t, loc, writerA)
		rows := manyRows(0, 4)
		mustCommit(t, writer, 1, rows)
		mustCommit(t, writer, 2, zset.Batch[rec]{{Row: rows[0].Row, Weight: -1}})
		if _, err := table.Checkpoint(t.Context(), loc); err != nil {
			t.Fatal(err)
		}
		commits, err := table.Log(t.Context(), loc)
		if err != nil {
			t.Fatal(err)
		}
		if !commits[len(commits)-1].Retractions {
			t.Fatal("the checkpoint does not record that its files hold a retraction")
		}
		snapshot := snapshotMap(t, loc)
		if len(snapshot) != 3 {
			t.Fatalf("contents after the checkpoint = %v, want 3 rows", snapshot)
		}
		// A table whose files were consolidated says so.
		if err := table.Compact(t.Context(), loc); err != nil {
			t.Fatal(err)
		}
		if commits, err = table.Log(t.Context(), loc); err != nil {
			t.Fatal(err)
		}
		if commits[len(commits)-1].Retractions {
			t.Fatal("a compaction's checkpoint claims its files hold a retraction")
		}
	})
}

func TestCheckpointBoundsOpeningATable(t *testing.T) {
	eachLocation(t, func(t *testing.T, loc string) {
		var batches []zset.Batch[rec]
		for i := range 20 {
			batches = append(batches, manyRows(i*2, 2))
		}
		commitEach(t, loc, batches...)
		if _, err := table.Checkpoint(t.Context(), loc); err != nil {
			t.Fatal(err)
		}
		// With the log cleaned to the checkpoint, the table still opens
		// and reads: a reader never goes below it.
		settle()
		result, err := table.CleanLog(t.Context(), loc, table.Retention(0), table.AllowShortRetention())
		if err != nil {
			t.Fatal(err)
		}
		if result.EntriesDeleted != 20 || result.OldestVersion != 21 {
			t.Fatalf("clean log = %+v, want 20 entries deleted and version 21 left", result)
		}
		if got := len(logKeys(t, loc)); got != 1 {
			t.Fatalf("log entries left = %d, want 1", got)
		}
		want := zset.ToMap(manyRows(0, 40))
		if got := snapshotMap(t, loc); !maps.Equal(got, want) {
			t.Fatalf("contents after the log was cleaned:\n got %v\nwant %v", got, want)
		}
		// A writer opens the table and carries on from the checkpoint.
		writer := mustOpen(t, loc, writerA)
		epoch, committed, err := writer.LastEpoch(t.Context())
		if err != nil || !committed || epoch != 20 {
			t.Fatalf("last epoch after the log was cleaned = %d, %v, %v; want 20, true, nil", epoch, committed, err)
		}
		if _, committedNew := mustCommit(t, writer, 21, manyRows(100, 2)); !committedNew {
			t.Fatal("the commit after the log was cleaned did nothing")
		}
	})
}

func TestCleanLogKeepsTheRetentionWindow(t *testing.T) {
	eachLocation(t, func(t *testing.T, loc string) {
		commitEach(t, loc, manyRows(0, 2), manyRows(2, 2), manyRows(4, 2))
		if _, err := table.Checkpoint(t.Context(), loc); err != nil {
			t.Fatal(err)
		}
		before := logKeys(t, loc)
		result, err := table.CleanLog(t.Context(), loc)
		if err != nil {
			t.Fatal(err)
		}
		if result.EntriesDeleted != 0 {
			t.Fatalf("clean log deleted %d entries inside the default window", result.EntriesDeleted)
		}
		if got := len(logKeys(t, loc)); got != len(before) {
			t.Fatalf("log entries = %d, want %d", got, len(before))
		}
	})
}

// With no checkpoint there is nothing safe to delete, however old the log.
func TestCleanLogNeedsACheckpoint(t *testing.T) {
	eachLocation(t, func(t *testing.T, loc string) {
		commitEach(t, loc, manyRows(0, 2), manyRows(2, 2), manyRows(4, 2))
		settle()
		result, err := table.CleanLog(t.Context(), loc, table.Retention(0), table.AllowShortRetention())
		if err != nil {
			t.Fatal(err)
		}
		if result.EntriesDeleted != 0 || result.OldestVersion != 1 {
			t.Fatalf("clean log of a log with no checkpoint = %+v, want nothing deleted", result)
		}
	})
}

func TestCleanLogDryRun(t *testing.T) {
	eachLocation(t, func(t *testing.T, loc string) {
		commitEach(t, loc, manyRows(0, 2), manyRows(2, 2))
		if _, err := table.Checkpoint(t.Context(), loc); err != nil {
			t.Fatal(err)
		}
		before := logKeys(t, loc)
		settle()
		result, err := table.CleanLog(t.Context(), loc, table.Retention(0), table.AllowShortRetention(), table.DryRun())
		if err != nil {
			t.Fatal(err)
		}
		if !result.DryRun || result.EntriesDeleted != 2 {
			t.Fatalf("dry run = %+v, want 2 entries to delete", result)
		}
		if got := len(logKeys(t, loc)); got != len(before) {
			t.Fatalf("a dry run deleted log entries: %d left, want %d", got, len(before))
		}
	})
}

func TestCleanLogRefusesAShortRetention(t *testing.T) {
	eachLocation(t, func(t *testing.T, loc string) {
		commitEach(t, loc, manyRows(0, 2))
		if _, err := table.CleanLog(t.Context(), loc, table.Retention(time.Minute)); err == nil {
			t.Fatal("clean log accepted a one-minute retention")
		}
	})
}

// A source whose offset is older than the log says so, and says what to do.
func TestReadingBelowTheCleanedLogFails(t *testing.T) {
	eachLocation(t, func(t *testing.T, loc string) {
		commitEach(t, loc, manyRows(0, 2), manyRows(2, 2), manyRows(4, 2))
		if _, err := table.Checkpoint(t.Context(), loc); err != nil {
			t.Fatal(err)
		}
		settle()
		if _, err := table.CleanLog(t.Context(), loc, table.Retention(0), table.AllowShortRetention()); err != nil {
			t.Fatal(err)
		}
		var lastErr error
		for _, err := range table.Changes[rec](t.Context(), loc, 0) {
			if err != nil {
				lastErr = err
			}
		}
		if lastErr == nil {
			t.Fatal("the change feed from version 0 read a log that was cleaned")
		}
		if !strings.Contains(lastErr.Error(), "retention") {
			t.Fatalf("the error does not mention the retention period: %v", lastErr)
		}
	})
}

// The dashboard's view of a table is still right after the log is cleaned:
// the first commit it sees is a checkpoint, which lists every live file.
func TestLogAfterCleanupStartsAtACheckpoint(t *testing.T) {
	eachLocation(t, func(t *testing.T, loc string) {
		commitEach(t, loc, manyRows(0, 2), manyRows(2, 2), manyRows(4, 2))
		if _, err := table.Checkpoint(t.Context(), loc); err != nil {
			t.Fatal(err)
		}
		settle()
		if _, err := table.CleanLog(t.Context(), loc, table.Retention(0), table.AllowShortRetention()); err != nil {
			t.Fatal(err)
		}
		commits, err := table.Log(t.Context(), loc)
		if err != nil {
			t.Fatal(err)
		}
		if len(commits) != 1 || !commits[0].Checkpoint || commits[0].Version != 4 {
			t.Fatalf("log after cleanup = %d commits, first %+v", len(commits), commits[0])
		}
		if commits[0].Rows == nil || *commits[0].Rows != 6 {
			t.Fatalf("the checkpoint records %v live rows, want 6", commits[0].Rows)
		}
		live := liveFiles(t, loc)
		if len(live) != 3 {
			t.Fatalf("live files from the cleaned log = %d, want 3", len(live))
		}
	})
}
