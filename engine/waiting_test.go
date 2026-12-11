package engine

import (
	"strings"
	"testing"
	"testing/synctest"
	"time"

	dyn "github.com/uhstray-io/stream"
)

// lateColumn is a pipeline that selects columns the landing files may not
// have yet, so that it waits until they arrive.
func lateColumn(data *lake, columns ...any) *dyn.Pipeline {
	pipeline := dyn.NewPipeline("late", dyn.Storage(data.storage))
	pipeline.StreamingTable("bronze", pipeline.ReadFiles("raw", data.landing, dyn.JSON).Select(columns...))
	return pipeline
}

// hasRegion reports whether a table holds a row with region=north.
func hasRegion(rows map[string]int64) bool {
	for text := range rows {
		if strings.Contains(text, "region=north") {
			return true
		}
	}
	return false
}

// TestWaitingSeesANewColumn: a pipeline that waits for a column binds
// against the data there is now, not against the moment it first looked.
// A file that brings the column ends the wait, whether or not the pipeline
// has committed an epoch before.
func TestWaitingSeesANewColumn(t *testing.T) {
	// No commits: the source has data, but its sample has no region, so
	// the schema the compile binds against has to come from the new file.
	t.Run("no commits", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			data := newLake(t)
			data.drop(`{"id":1,"amount":10}`)
			waitForRegion(t, data, 0)
		})
	})

	// Committed epochs: the definition grew a column after the pipeline
	// had run, so the schema at the committed offsets does not have it.
	t.Run("after a commit", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			data := newLake(t)
			data.drop(`{"id":1,"amount":10}`)
			data.mustRun(lateColumn(data, "id"))
			waitForRegion(t, data, 1)
		})
	})
}

// waitForRegion runs the late pipeline over data, which has files without
// a region column and committed epochs before, and checks that it waits,
// then runs once a file brings the column.
func waitForRegion(t *testing.T, data *lake, committed uint64) {
	t.Helper()
	engine := New(testOpts(data.ckpt)...)
	if err := engine.Add(lateColumn(data, "id", "region"), Continuous(time.Second)); err != nil {
		t.Fatal(err)
	}
	stop := serve(t, engine)
	settle()
	if before := statusOf(t, engine, "late"); before.State != StateWaiting || !strings.Contains(before.Waiting, "region") {
		t.Fatalf("before the column: status %s %q, want waiting for region", before.State, before.Waiting)
	}

	data.drop(`{"id":2,"amount":3,"region":"north"}`)
	settle()
	status := statusOf(t, engine, "late")
	stop()
	if status.Waiting != "" || status.LastEpoch <= committed {
		t.Errorf("after the column: status %s %q epoch %d, want the wait over",
			status.State, status.Waiting, status.LastEpoch)
	}
	if rows, _ := data.rows("bronze"); !hasRegion(rows) {
		t.Errorf("bronze = %v, want a row with region=north", rows)
	}
}

// runEvents counts the run_started and run_completed events of a pipeline.
func runEvents(t *testing.T, ckpt, pipeline string) int {
	t.Helper()
	return countEvents(t, ckpt, pipeline, func(event Event) bool {
		return event.Type == EventRunStarted || event.Type == EventRunCompleted
	})
}

// TestWaitingBacksOffTheEventLog: a pipeline that keeps waiting is checked
// at every trigger, but the runs that find the same wait as before write
// nothing. The log grows with the logarithm of the checks, not with the
// checks, and the run that ends the wait is written in full.
func TestWaitingBacksOffTheEventLog(t *testing.T) {
	data := newLake(t) // nothing in the landing folder yet
	engine := serving(t, data.ckpt, []Pipeline{tiers(data, "")})

	const updates = 32
	for update := 1; update <= updates; update++ {
		if res := mustUpdate(t, engine, "tiers", RunOptions{Cause: "schedule"}); res.State != StateWaiting {
			t.Fatalf("update %d: state %s, want waiting", update, res.State)
		}
	}
	// Written for the runs numbered 1, 2, 4, 8, 16 and 32: two events each.
	if got := runEvents(t, data.ckpt, "tiers"); got != 12 {
		t.Errorf("%d run events for %d waiting updates, want 12", got, updates)
	}
	if got := countEvents(t, data.ckpt, "tiers", func(event Event) bool {
		return event.Type == EventWaiting
	}); got != 1 {
		t.Errorf("%d waiting events, want 1 (the reason never changed)", got)
	}

	// The wait ends promptly: the next update after the data arrives runs.
	data.drop(`{"id":1,"amount":10}`)
	res := mustUpdate(t, engine, "tiers", RunOptions{Cause: "schedule"})
	if res.State != StateCompleted || res.Epochs != 1 {
		t.Fatalf("update after the data arrived: %+v, want one epoch", res)
	}
	if got := runEvents(t, data.ckpt, "tiers"); got != 14 {
		t.Errorf("%d run events after the wait ended, want 14", got)
	}
	if got := countEvents(t, data.ckpt, "tiers", func(event Event) bool {
		return event.Type == EventWaiting && event.Message == "input is ready: compiled"
	}); got != 1 {
		t.Errorf("%d ready events, want 1", got)
	}
}
