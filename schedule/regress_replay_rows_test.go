package schedule

import (
	"testing"

	"github.com/uhstray-io/stream/engine"
)

// TestReplayedRowsAreCountedOnce: RunningUpdates reports the changes the
// service has written. It counted every table of a committed epoch,
// including the tables that wrote nothing because they already held that
// epoch - a replay after a crash between the table write and the commit
// record. The same rows were then counted twice, and the number the
// service reports as written drifted above what it wrote.
func TestReplayedRowsAreCountedOnce(t *testing.T) {
	service := New(nil, nil)
	pipeline := &pipe{name: "shop", s: service}
	service.byName["shop"] = pipeline

	commit := func(committed bool) {
		service.handleEvent(engine.Event{
			Pipeline: "shop",
			Type:     engine.EventEpochCommitted,
			Epoch:    7,
			Tables:   []engine.TableEvent{{Name: "orders", Rows: 5, Committed: committed}},
		})
	}
	commit(true)  // the epoch is written
	commit(false) // the same epoch again: nothing is written

	if _, rows := service.RunningUpdates(); rows != 5 {
		t.Fatalf("rows written = %d, want 5: the replay wrote nothing", rows)
	}
}
