package table_test

import (
	"maps"
	"slices"
	"testing"

	"github.com/uhstray-io/stream/table"
	"github.com/uhstray-io/stream/zset"
)

func TestMeasure(t *testing.T) {
	eachLocation(t, func(t *testing.T, loc string) {
		var batches []zset.Batch[rec]
		for i := range 6 {
			batches = append(batches, manyRows(i*2, 2))
		}
		commitEach(t, loc, batches...)

		stats, err := table.Measure(t.Context(), loc, 1<<20)
		if err != nil {
			t.Fatal(err)
		}
		if stats.Version != 6 || stats.LiveFiles != 6 || stats.SmallFiles != 6 {
			t.Fatalf("stats = %+v, want 6 versions and 6 small live files", stats)
		}
		if stats.StoredFiles != 6 || stats.DeadBytes != 0 || stats.StoredBytes != stats.LiveBytes {
			t.Fatalf("stats = %+v, want nothing dead", stats)
		}
		if stats.LogEntries != 6 || stats.EntriesSinceCheckpoint != 6 || stats.OldestVersion != 1 {
			t.Fatalf("stats = %+v, want a 6-entry log with no checkpoint", stats)
		}
		if stats.SmallFileRatio() != 1 || stats.DeadByteRatio() != 0 {
			t.Fatalf("ratios = %v, %v; want 1 and 0", stats.SmallFileRatio(), stats.DeadByteRatio())
		}

		// After an optimize the replaced files are dead, and a checkpoint
		// resets what opening the table reads.
		if _, err := table.Optimize(t.Context(), loc, table.TargetFileSize(1<<20)); err != nil {
			t.Fatal(err)
		}
		if _, err := table.Checkpoint(t.Context(), loc); err != nil {
			t.Fatal(err)
		}
		if stats, err = table.Measure(t.Context(), loc, 1<<20); err != nil {
			t.Fatal(err)
		}
		if stats.LiveFiles != 1 || stats.StoredFiles != 7 {
			t.Fatalf("stats after optimize = %+v, want 1 live file of 7 stored", stats)
		}
		if stats.DeadBytes <= 0 || stats.DeadByteRatio() < 0.5 {
			t.Fatalf("stats after optimize = %+v, want at least half the bytes dead", stats)
		}
		if stats.EntriesSinceCheckpoint != 0 || stats.LogEntries != 8 {
			t.Fatalf("stats after a checkpoint = %+v, want 0 entries since it of 8", stats)
		}
	})
}

func TestPolicyDecide(t *testing.T) {
	policy := table.Policy{
		Enabled:                   true,
		MinSmallFiles:             4,
		MinSmallFileRatio:         0.5,
		MaxEntriesSinceCheckpoint: 10,
		MaxLogEntries:             20,
		MinDeadByteRatio:          0.3,
	}
	cases := []struct {
		name  string
		stats table.Stats
		want  []table.Action
	}{{
		name:  "nothing to do",
		stats: table.Stats{Version: 5, LiveFiles: 3, SmallFiles: 3, LogEntries: 5, EntriesSinceCheckpoint: 5},
	}, {
		name:  "no table",
		stats: table.Stats{},
	}, {
		name:  "too few small files",
		stats: table.Stats{Version: 9, LiveFiles: 3, SmallFiles: 3},
	}, {
		name:  "small files are a minority",
		stats: table.Stats{Version: 9, LiveFiles: 20, SmallFiles: 5},
	}, {
		name:  "enough small files",
		stats: table.Stats{Version: 9, LiveFiles: 8, SmallFiles: 5},
		want:  []table.Action{table.ActionOptimize},
	}, {
		name:  "log needs a checkpoint",
		stats: table.Stats{Version: 30, LiveFiles: 1, LogEntries: 15, EntriesSinceCheckpoint: 12},
		want:  []table.Action{table.ActionCheckpoint},
	}, {
		name:  "log is long enough to clean",
		stats: table.Stats{Version: 30, LiveFiles: 1, LogEntries: 25, EntriesSinceCheckpoint: 2},
		want:  []table.Action{table.ActionCleanLog},
	}, {
		name:  "a third of the bytes are dead",
		stats: table.Stats{Version: 9, LiveFiles: 1, StoredBytes: 1000, DeadBytes: 400},
		want:  []table.Action{table.ActionVacuum},
	}, {
		name: "everything at once, in order",
		stats: table.Stats{Version: 40, LiveFiles: 8, SmallFiles: 8, LogEntries: 40,
			EntriesSinceCheckpoint: 30, StoredBytes: 1000, DeadBytes: 900},
		want: []table.Action{table.ActionOptimize, table.ActionCheckpoint, table.ActionCleanLog, table.ActionVacuum},
	}}
	for _, want := range cases {
		t.Run(want.name, func(t *testing.T) {
			if got := policy.Decide(want.stats); !slices.Equal(got, want.want) {
				t.Fatalf("decide = %v, want %v", got, want.want)
			}
		})
	}
	off := policy
	off.Enabled = false
	busy := table.Stats{Version: 40, LiveFiles: 8, SmallFiles: 8, LogEntries: 40, EntriesSinceCheckpoint: 30}
	if got := off.Decide(busy); got != nil {
		t.Fatalf("a policy that is off decided %v", got)
	}
}

func TestMaintainRunsThePolicy(t *testing.T) {
	eachLocation(t, func(t *testing.T, loc string) {
		var batches []zset.Batch[rec]
		for i := range 30 {
			batches = append(batches, manyRows(i*2, 2))
		}
		commitEach(t, loc, batches...)
		before := snapshotMap(t, loc)
		settle()

		policy := table.Policy{
			Enabled:                   true,
			TargetFileSize:            1 << 20,
			MinSmallFiles:             4,
			MinSmallFileRatio:         0.5,
			MaxEntriesSinceCheckpoint: 10,
			MaxLogEntries:             10,
			MinDeadByteRatio:          0.3,
			ShortRetentionAllowed:     true,
		}
		result, err := table.Maintain(t.Context(), loc, policy)
		if err != nil {
			t.Fatal(err)
		}
		var ran []table.Action
		for _, action := range result.Actions {
			ran = append(ran, action.Action)
		}
		want := []table.Action{table.ActionOptimize, table.ActionCheckpoint, table.ActionCleanLog, table.ActionVacuum}
		if !slices.Equal(ran, want) {
			t.Fatalf("maintain ran %v, want %v", ran, want)
		}
		if got := snapshotMap(t, loc); !maps.Equal(got, before) {
			t.Fatalf("maintain changed the contents:\n got %v\nwant %v", got, before)
		}
		// The log cleanup of a run only reaches the versions that were
		// already outside the window when it started, so the checkpoint
		// the same run wrote is what the next run cleans up to.
		settle()
		if _, err = table.Maintain(t.Context(), loc, policy); err != nil {
			t.Fatal(err)
		}
		after, err := table.Measure(t.Context(), loc, 1<<20)
		if err != nil {
			t.Fatal(err)
		}
		if after.LiveFiles != 1 {
			t.Fatalf("live files after maintain = %d, want 1", after.LiveFiles)
		}
		if after.StoredFiles != 1 || after.DeadBytes != 0 {
			t.Fatalf("stored files after maintain = %d with %d dead bytes, want 1 and 0",
				after.StoredFiles, after.DeadBytes)
		}
		if after.LogEntries != 1 || after.EntriesSinceCheckpoint != 0 {
			t.Fatalf("log after maintain = %d entries, %d since the checkpoint; want 1 and 0",
				after.LogEntries, after.EntriesSinceCheckpoint)
		}

		// With nothing left over any threshold, a run does nothing.
		if result, err = table.Maintain(t.Context(), loc, policy); err != nil {
			t.Fatal(err)
		}
		if len(result.Actions) != 0 {
			t.Fatalf("a maintain of a tidy table ran %v", result.Actions)
		}
		if got := snapshotMap(t, loc); !maps.Equal(got, before) {
			t.Fatalf("maintain changed the contents:\n got %v\nwant %v", got, before)
		}
	})
}

func TestMaintainOffDoesNothing(t *testing.T) {
	eachLocation(t, func(t *testing.T, loc string) {
		commitEach(t, loc, manyRows(0, 2), manyRows(2, 2), manyRows(4, 2))
		result, err := table.Maintain(t.Context(), loc, table.Policy{})
		if err != nil {
			t.Fatal(err)
		}
		if len(result.Actions) != 0 || result.Stats.Version != 0 {
			t.Fatalf("a policy that is off did %+v", result)
		}
		if got := len(liveFiles(t, loc)); got != 3 {
			t.Fatalf("live files = %d, want 3", got)
		}
	})
}
