package schedule_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	stream "github.com/uhstray-io/stream"
	"github.com/uhstray-io/stream/observe"
	"github.com/uhstray-io/stream/schedule"
)

// The windows the arrival tests run with. They are short so the tests are
// quick; the deadlines they are checked against are long, because a busy
// machine makes an epoch take far longer than the windows do.
const (
	testCheck  = 20 * time.Millisecond
	testSettle = 80 * time.Millisecond
	soon       = 5 * time.Second
)

// dropUnique writes a file of rows that no other file writes, so a row that
// is processed twice shows up as two copies in the table.
func dropUnique(t testing.TB, l *lake, file, rows int) {
	t.Helper()
	body := ""
	for i := range rows {
		body += fmt.Sprintf("{\"user_id\": %d, \"page\": \"p%d\"}\n", file*1000+i, i%3)
	}
	name := fmt.Sprintf("part-%03d.json", file)
	tmp := filepath.Join(l.landing, "."+name)
	if err := os.WriteFile(tmp, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(tmp, filepath.Join(l.landing, name)); err != nil {
		t.Fatal(err)
	}
}

// snapshotRows returns the rows of the ingest table with their number of
// copies. Use it to read a table that has settled; to poll one while the
// pipeline still writes it, use rowsSoFar.
func snapshotRows(t testing.TB, l *lake) map[string]int64 {
	t.Helper()
	rows, err := readSnapshotRows(l)
	if err != nil {
		t.Fatal(err)
	}
	return rows
}

// rowsSoFar is snapshotRows for a wait: it returns the rows the table holds
// at this moment, and nil while the table cannot be read.
//
// A table being written is not a broken table. It may not exist yet, a
// version may be swapped under the read, and a maintenance sweep may remove
// a file the manifest just named. A poll that failed the test on any of
// those would be deciding the question from a half-written state, which is
// the one state the wait exists to get past. So it reports "not yet" and
// comes back.
func rowsSoFar(from *lake) map[string]int64 {
	rows, err := readSnapshotRows(from)
	if err != nil {
		return nil
	}
	return rows
}

func readSnapshotRows(from *lake) (map[string]int64, error) {
	snap, err := stream.ReadSnapshot(context.Background(), filepath.Join(from.storage, "views"))
	if err != nil {
		return nil, err
	}
	out := map[string]int64{}
	for r, copies := range snap.Rows {
		out[stream.Record{Row: r, Schema: snap.Schema}.String()] = copies
	}
	return out, nil
}

// TestOnArrivalRunsSoonAfterAFileLands is the point of the trigger: a file
// that lands is processed without waiting for the next slow poll.
func TestOnArrivalRunsSoonAfterAFileLands(t *testing.T) {
	l := newLake(t)
	h := start(t, l, func(ctx context.Context, s *schedule.Service) {
		mustAdd(t, ctx, s, l.ingest(), schedule.OnArrival(testCheck, testSettle))
	})
	h.waitUpdate("ingest", func(u *observe.Update) bool { return u.Cause == observe.CauseStartup }, "the startup update")

	landed := time.Now()
	dropUnique(t, l, 1, 4)
	u := h.waitUpdate("ingest", func(u *observe.Update) bool {
		return u.Cause == observe.CauseNewData && u.State == observe.UpdateCompleted
	}, "the update for the new file")
	if took := time.Since(landed); took > soon {
		t.Errorf("the file was processed %v after it landed, want within %v", took, soon)
	}
	if u.Rows != 4 {
		t.Errorf("the update wrote %d rows, want 4", u.Rows)
	}
}

// TestOnArrivalRunsNothingWhileNothingArrives: looking a few times a second
// must not turn into running a few epochs a second.
func TestOnArrivalRunsNothingWhileNothingArrives(t *testing.T) {
	l := newLake(t)
	dropUnique(t, l, 1, 3)
	h := start(t, l, func(ctx context.Context, s *schedule.Service) {
		mustAdd(t, ctx, s, l.ingest(), schedule.OnArrival(testCheck, testSettle))
	})
	h.waitUpdate("ingest", func(u *observe.Update) bool { return u.State == observe.UpdateCompleted }, "the first update")

	n := len(h.updates("ingest"))
	time.Sleep(40 * testCheck) // dozens of checks, no file
	if m := len(h.updates("ingest")); m != n {
		t.Errorf("updates went from %d to %d while no file arrived, want no new update", n, m)
	}
	p, _ := h.svc.Snapshot("ingest")
	if p.State != observe.PipelineIdle {
		t.Errorf("pipeline state %q while nothing arrives, want idle", p.State)
	}
}

// writerSettle is the window the half-written-file test runs with. It is
// longer than testSettle because the writer has to hold still inside it:
// a sleep on a busy machine overshoots, and an overshoot past the window
// is a writer that looks finished, not a bug.
const writerSettle = 400 * time.Millisecond

// TestOnArrivalWaitsForAHalfWrittenFile covers a writer that cannot rename
// a finished file into place and appends to it under its final name
// instead. The source's settle window (SettleFor) leaves such a file alone
// until it stops growing, so the epoch reads the whole file and not the
// first half. The trigger's window is not what covers this: it decides
// when an update starts, and an update goes on to run epochs that ask the
// source for its files directly.
func TestOnArrivalWaitsForAHalfWrittenFile(t *testing.T) {
	l := newLake(t)
	h := start(t, l, func(ctx context.Context, s *schedule.Service) {
		mustAdd(t, ctx, s, l.ingest(stream.SettleFor(writerSettle)), schedule.OnArrival(testCheck, writerSettle))
	})
	h.waitUpdate("ingest", func(u *observe.Update) bool { return u.Cause == observe.CauseStartup }, "the startup update")

	// Write three rows under the final name, one at a time, each well
	// inside the settle window of the one before.
	path := filepath.Join(l.landing, "part-001.json")
	f, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	for i := range 3 {
		if _, err := fmt.Fprintf(f, "{\"user_id\": %d, \"page\": \"p%d\"}\n", i, i); err != nil {
			t.Fatal(err)
		}
		if err := f.Sync(); err != nil {
			t.Fatal(err)
		}
		time.Sleep(writerSettle / 4)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}

	u := h.waitUpdate("ingest", func(u *observe.Update) bool { return u.Cause == observe.CauseNewData }, "the update for the file")
	if u.State != observe.UpdateCompleted {
		t.Fatalf("update %s: %s", u.State, u.Error)
	}
	if u.Rows != 3 {
		t.Errorf("the update wrote %d rows, want all 3: it read the file before the writer was done", u.Rows)
	}
	for _, u := range h.updates("ingest") {
		if u.State == observe.UpdateFailed {
			t.Errorf("a update failed while the file was being written: %s", u.Error)
		}
	}
}

// TestOnArrivalCoalescesABurst: a burst of files must not become a burst of
// epochs, and the table must end up the same as it would have with a plain
// poll.
func TestOnArrivalCoalescesABurst(t *testing.T) {
	const files, rows = 12, 3
	burst := func(t *testing.T, trig schedule.Trigger) (updates int, table map[string]int64) {
		l := newLake(t)
		h := start(t, l, func(ctx context.Context, s *schedule.Service) {
			mustAdd(t, ctx, s, l.ingest(), trig)
		})
		h.waitUpdate("ingest", func(u *observe.Update) bool { return u.Cause == observe.CauseStartup }, "the startup update")
		for i := 1; i <= files; i++ {
			dropUnique(t, l, i, rows)
		}
		// The epochs are counted from the update history, so the wait is
		// not over when the last row lands: the run that wrote it is
		// recorded as finished after it commits. Waiting for the rows
		// alone would count the epochs of a pipeline still working, and
		// undercounting them is what this test would miss.
		waitFor(t, "every row to land and the run that wrote it to finish", func() bool {
			if len(rowsSoFar(l)) != files*rows {
				return false
			}
			pipeline, known := h.svc.Snapshot("ingest")
			return known && pipeline.CurrentUpdate == nil
		})
		n := 0
		for _, u := range h.updates("ingest") {
			if u.Cause == observe.CauseNewData {
				n++
			}
		}
		return n, snapshotRows(t, l)
	}

	arrival, arrivalTable := burst(t, schedule.OnArrival(testCheck, testSettle))
	if arrival > files/2 {
		t.Errorf("%d epochs for a burst of %d files, want them gathered into fewer", arrival, files)
	}
	_, polledTable := burst(t, schedule.Every(testCheck))
	if len(arrivalTable) != files*rows {
		t.Fatalf("the table has %d rows after the burst, want %d", len(arrivalTable), files*rows)
	}
	for line, copies := range arrivalTable {
		if copies != 1 {
			t.Errorf("row %q has %d copies, want 1", line, copies)
		}
		if polledTable[line] != copies {
			t.Errorf("row %q: %d copies on arrival, %d when polled", line, copies, polledTable[line])
		}
	}
	if len(polledTable) != len(arrivalTable) {
		t.Errorf("the polled table has %d rows, the arrival table %d", len(polledTable), len(arrivalTable))
	}
}

// TestOnArrivalRunsUnderASteadyStream: input that never stops changing must
// not hold an update off forever. After maxSettleWait windows the pipeline
// runs with what is there, and its rows reach the table.
//
// What it waits for is rows in the table, not an update that finished. An
// update runs epochs back to back until its input is consumed, so while
// files keep arriving faster than the epochs drain them, the one update
// that maxSettleWait let through stays running and commits epoch after
// epoch. Waiting for it to finish would be waiting for the stream to stop.
func TestOnArrivalRunsUnderASteadyStream(t *testing.T) {
	l := newLake(t)
	h := start(t, l, func(ctx context.Context, s *schedule.Service) {
		mustAdd(t, ctx, s, l.ingest(), schedule.OnArrival(testCheck, testSettle))
	})
	startup := h.waitUpdate("ingest", func(u *observe.Update) bool { return u.Cause == observe.CauseStartup }, "the startup update")

	stop := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 1; ; i++ {
			select {
			case <-stop:
				return
			case <-time.After(testSettle / 2): // a new file inside every window
			}
			dropUnique(t, l, i, 1)
		}
	}()
	defer func() { close(stop); <-done }()

	// The rows reach the table when an epoch commits; the update that
	// committed it reaches the dashboard afterwards. So the wait is for
	// both: rows in the table, and an update past the startup one on the
	// dashboard to read them from. Its cause is what this test is about,
	// so the wait does not look at the cause — only at there being an
	// update to ask.
	var update *observe.Update
	waitFor(t, "rows in the table, and the update that wrote them on the dashboard", func() bool {
		if len(rowsSoFar(l)) == 0 {
			return false
		}
		pipeline, known := h.svc.Snapshot("ingest")
		if !known {
			return false
		}
		update = pipeline.CurrentUpdate
		if update == nil {
			update = pipeline.LastUpdate
		}
		return update != nil && update.ID > startup.ID
	})

	if update.Cause != observe.CauseNewData {
		t.Errorf("the rows came from %v, want an update caused by new data", update)
	}
}

// TestOnArrivalIsExactlyOnceAcrossARestart stops the service while files
// are still arriving and starts a new one on the same checkpoints. Every
// row must end up in the table exactly once: none lost at the cut, none
// processed twice.
func TestOnArrivalIsExactlyOnceAcrossARestart(t *testing.T) {
	const files, rows = 10, 3
	l := newLake(t)
	trigger := schedule.OnArrival(testCheck, testSettle)

	first := start(t, l, func(ctx context.Context, s *schedule.Service) {
		mustAdd(t, ctx, s, l.ingest(), trigger)
	})
	for i := 1; i <= files/2; i++ {
		dropUnique(t, l, i, rows)
	}
	// Cut in the middle of the arrivals, as soon as some rows are in.
	waitFor(t, "the first rows to land", func() bool { return len(rowsSoFar(l)) > 0 })
	first.stop()
	select {
	case err := <-first.done:
		first.done <- err // the harness cleanup waits for it too
	case <-time.After(20 * time.Second):
		t.Fatal("the first service did not stop")
	}
	for i := files/2 + 1; i <= files; i++ {
		dropUnique(t, l, i, rows)
	}

	second := start(t, l, func(ctx context.Context, s *schedule.Service) {
		mustAdd(t, ctx, s, l.ingest(), trigger)
	})
	waitFor(t, "every row to land after the restart", func() bool { return len(rowsSoFar(l)) == files*rows })
	for line, copies := range snapshotRows(t, l) {
		if copies != 1 {
			t.Errorf("row %q has %d copies after the restart, want 1", line, copies)
		}
	}
	for _, u := range second.updates("ingest") {
		if u.State == observe.UpdateFailed {
			t.Errorf("an update failed after the restart: %s", u.Error)
		}
	}
}
