package engine

import (
	"fmt"
	"slices"
	"strings"
	"testing"

	dyn "github.com/uhstray-io/stream"
	"github.com/uhstray-io/stream/plan"
	"github.com/uhstray-io/stream/table"
)

// retentionPipeline is a pipeline whose table keeps the history its
// properties say.
func retentionPipeline(lake *lake, properties map[string]string) *dyn.Pipeline {
	pipeline := dyn.NewPipeline("orders", dyn.Storage(lake.storage))
	var opts []dyn.TableOption
	for _, key := range slices.Sorted(func(yield func(string) bool) {
		for key := range properties {
			if !yield(key) {
				return
			}
		}
	}) {
		opts = append(opts, dyn.Property(key, properties[key]))
	}
	pipeline.StreamingTable("history", pipeline.ReadFiles("raw", lake.landing, dyn.JSON), opts...)
	return pipeline
}

// A table that keeps the latest two versions drops the older ones after
// its writes; a tag still pins its version; a table with no retention
// property keeps every version.
func TestTablesDropOldHistoryAfterWrites(t *testing.T) {
	lake := newLake(t)
	location := plan.TableLocation(lake.storage, "history")
	keep := map[string]string{plan.RetentionVersionsProperty: "2"}
	var events []Event
	collect := OnEvent(func(one Event) {
		if one.Type == EventTableMaintenance {
			events = append(events, one)
		}
	})
	for round := range 5 {
		lake.drop(fmt.Sprintf(`{"id":%d}`, round))
		lake.mustRun(retentionPipeline(lake, keep), HistoryInterval(0), collect)
		if round == 1 {
			if _, err := table.CreateTag(t.Context(), location, table.Tag{Name: "early"}); err != nil {
				t.Fatal(err)
			}
		}
	}
	tag, err := table.ReadTag(t.Context(), location, "early")
	if err != nil {
		t.Fatal(err)
	}
	if snapshot, err := table.Read(t.Context(), location, table.AtVersion(tag.Version)); err != nil || snapshot.Total != 2 {
		t.Fatalf("the tagged version %d: %d rows (%v), want 2", tag.Version, snapshot.Total, err)
	}
	commits, err := table.Log(t.Context(), location)
	if err != nil {
		t.Fatal(err)
	}
	if commits[0].Version <= 1 {
		t.Fatalf("the log still starts at version %d; the old history was not dropped", commits[0].Version)
	}
	if _, err := table.Read(t.Context(), location, table.AtVersion(1)); err == nil {
		t.Fatal("version 1 still reads")
	}
	if rows, _ := lake.rows("history"); len(rows) != 5 {
		t.Fatalf("latest rows %v, want 5", rows)
	}
	var tiers []string
	for _, event := range events {
		if event.Error != "" {
			t.Fatalf("maintenance failed: %+v", event)
		}
		tiers = append(tiers, event.Maintenance[0].Action)
	}
	if !slices.Contains(tiers, string(table.TierExpireSnapshots)) || !slices.Contains(tiers, string(table.TierRemoveOrphans)) ||
		!strings.Contains(events[0].Message, "the latest 2 versions") {
		t.Fatalf("events %v, first %q", tiers, events[0].Message)
	}
	runs, err := table.LastRuns(t.Context(), location)
	if err != nil || len(runs) != 2 {
		t.Fatalf("last runs %+v (%v)", runs, err)
	}

	// No property: nothing is dropped and no maintenance runs.
	other := newLake(t)
	events = nil
	for round := range 3 {
		other.drop(fmt.Sprintf(`{"id":%d}`, round))
		other.mustRun(retentionPipeline(other, nil), HistoryInterval(0), collect)
	}
	commits, err = table.Log(t.Context(), plan.TableLocation(other.storage, "history"))
	if err != nil || commits[0].Version != 1 || len(events) != 0 {
		t.Fatalf("without a property: log from %d (%v), %d events", commits[0].Version, err, len(events))
	}
}
