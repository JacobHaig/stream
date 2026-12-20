package table_test

import (
	"maps"
	"strings"
	"testing"
	"time"

	"github.com/uhstray-io/stream/table"
	"github.com/uhstray-io/stream/zset"
)

// historyTable writes versions 1 to 3 (travelTable), then 4 and 5.
func historyTable(t *testing.T, loc string) {
	t.Helper()
	travelTable(t, loc)
	writer := mustOpen(t, loc, writerA)
	commitRows(t, writer, 4, travelSchema, zset.Insert(travelRow(4, "four")))
	commitRows(t, writer, 5, travelSchema, zset.Insert(travelRow(5, "five")))
}

// Keeping the latest versions by count drops the older ones at once,
// however young they are, and a tag still pins an old version until it
// is deleted.
func TestKeepVersionsDropsOldHistory(t *testing.T) {
	eachLocation(t, func(t *testing.T, loc string) {
		ctx := t.Context()
		travelTable(t, loc)                                   // versions 1 to 3
		if _, err := table.Checkpoint(ctx, loc); err != nil { // version 4
			t.Fatal(err)
		}
		writer := mustOpen(t, loc, writerA)
		commitRows(t, writer, 4, travelSchema, zset.Insert(travelRow(4, "four"))) // version 5
		if _, err := table.CreateTag(ctx, loc, table.Tag{Name: "keep", Version: 5}); err != nil {
			t.Fatal(err)
		}
		want := readAt(t, loc, 5)
		commitRows(t, writer, 5, travelSchema, zset.Insert(travelRow(5, "five"))) // version 6
		history := table.History{Versions: 1}
		expire := func() table.MaintenanceRun {
			t.Helper()
			run, err := table.RunTier(ctx, loc, table.TierExpireSnapshots, history)
			if err != nil || run.Error != "" || !strings.Contains(run.Summary, "keeps the latest version") {
				t.Fatalf("expire run: %+v (%v)", run, err)
			}
			return run
		}
		// The run writes a checkpoint (version 7) and keeps only it by
		// count; the tag keeps the log back to the checkpoint at version 4.
		if run := expire(); run.EntriesDeleted != 3 {
			t.Fatalf("first run deleted %d entries, want 3: %+v", run.EntriesDeleted, run)
		}
		_, err := table.Read(ctx, loc, table.AtVersion(2))
		if err == nil || !strings.Contains(err.Error(), "clean-up") {
			t.Fatalf("read of an expired version: %v, want an error naming clean-up", err)
		}
		if got := readAt(t, loc, 5); !maps.Equal(got, want) {
			t.Fatalf("tagged version 5 = %v, want %v", got, want)
		}
		if err := table.DeleteTag(ctx, loc, "keep"); err != nil {
			t.Fatal(err)
		}
		if run := expire(); run.EntriesDeleted != 3 {
			t.Fatalf("second run deleted %d entries, want 3: %+v", run.EntriesDeleted, run)
		}
		if _, err := table.Read(ctx, loc, table.AtVersion(5)); err == nil {
			t.Fatal("version 5 still reads after its tag was deleted")
		}
		runs, err := table.LastRuns(ctx, loc)
		if err != nil || len(runs) != 1 || runs[0].Tier != table.TierExpireSnapshots || runs[0].Ended.Before(runs[0].Started) {
			t.Fatalf("last runs %+v (%v)", runs, err)
		}
	})
}

// Each tier runs and records itself; a failed run is recorded with its
// error, and an unknown tier is refused.
func TestRunTierRecordsEachTier(t *testing.T) {
	eachLocation(t, func(t *testing.T, loc string) {
		ctx := t.Context()
		historyTable(t, loc)
		before := readAt(t, loc, 5)
		for _, tier := range table.Tiers() {
			run, err := table.RunTier(ctx, loc, tier, table.History{})
			if err != nil {
				t.Fatalf("%s: %v", tier, err)
			}
			if run.Tier != tier || run.Summary == "" {
				t.Fatalf("%s: %+v", tier, run)
			}
		}
		runs, err := table.LastRuns(ctx, loc)
		if err != nil || len(runs) != len(table.Tiers()) {
			t.Fatalf("last runs %+v (%v), want one per tier", runs, err)
		}
		full := runs[1]
		if full.Tier != table.TierFullCompaction || full.Version == 0 || !strings.Contains(full.Summary, "packed 5 files into 1") {
			t.Fatalf("full compaction: %+v", full)
		}
		light := runs[0]
		if !strings.Contains(light.Summary, "nothing to do") {
			t.Fatalf("light compaction of a table under the thresholds: %+v", light)
		}
		if got := readAt(t, loc, 5); len(got) != len(before) {
			t.Fatalf("maintenance changed version 5: %v, want %v", got, before)
		}
		if _, err := table.RunTier(ctx, loc, "polish", table.History{}); err == nil {
			t.Fatal("an unknown tier ran")
		}
		failed, err := table.RunTier(ctx, loc, table.TierRemoveOrphans, table.History{Period: time.Minute})
		if err == nil || failed.Error == "" {
			t.Fatalf("a run below the retention floor: %+v, %v", failed, err)
		}
		runs, _ = table.LastRuns(ctx, loc)
		if last := runs[len(runs)-1]; last.Error == "" || !strings.HasPrefix(last.Summary, "failed: ") {
			t.Fatalf("the failed run's record: %+v", last)
		}
	})
}
