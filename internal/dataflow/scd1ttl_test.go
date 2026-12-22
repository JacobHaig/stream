package dataflow

import (
	"bytes"
	"testing"

	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/zset"
)

// TestTTLStepWithNoEventsIsSaved checks that a step with no events that
// changes the state of an AUTO CDC table marks its node changed, so the
// engine saves it: a tombstone that the time to live drops, and one that
// gets its first last touch when the clock first has a value. Without
// it, a restore after a crash brings back the state before, and an old
// update the clean run takes as a new row would be turned away.
func TestTTLStepWithNoEventsIsSaved(t *testing.T) {
	var clockAt int64
	clockKnown := false
	ttl := &StateTTL{Now: func() (int64, bool) { return clockAt, clockKnown }, Length: 10}
	graph := NewGraph("ttl", 1)
	events := graph.Add(NewSource[row.Row]("events", nil, nil))
	table := graph.Add(NewCDCTable(AutoCDC, TableConfig{Name: "users"}, events, nil, SCD1Stage(firstCol, mergeSeq, mergeDeletes, ttl)))
	step := func(batch zset.Batch[row.Row]) {
		t.Helper()
		if _, err := graph.Exec(t.Context(), map[NodeID]any{events: batch}); err != nil {
			t.Fatal(err)
		}
	}
	saved := func() {
		t.Helper()
		var buffer bytes.Buffer
		if err := graph.SnapshotNode(table, &buffer, false); err != nil {
			t.Fatal(err)
		}
		graph.Snapshotted(table)
	}
	step(zset.Batch[row.Row]{{Row: mergeEventRow(1, 5, row.Int(1), true), Weight: 1}})
	saved()
	step(nil)
	if graph.Changed(table) {
		t.Fatal("a step that changed nothing marked the node changed")
	}
	clockAt, clockKnown = 100, true
	step(nil) // the tombstone gets its first touch, at 100
	if !graph.Changed(table) {
		t.Fatal("the tombstone got its first touch, and the node is not marked changed")
	}
	saved()
	clockAt = 200
	step(nil) // the time to live passes it
	if !graph.Changed(table) {
		t.Fatal("the time to live dropped a tombstone, and the node is not marked changed")
	}
}
