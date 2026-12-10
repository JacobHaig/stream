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

// liveFile is written the way the repro's writer writes: appended to under
// its final name, with no rename.
const liveFile = "live.json"

func appendRow(t testing.TB, l *lake, i int) {
	t.Helper()
	f, err := os.OpenFile(filepath.Join(l.landing, liveFile), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := fmt.Fprintf(f, `{"user_id": %d, "page": "p%d"}`+"\n", i, i%3); err != nil {
		f.Close()
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
}

// failed reports whether any update of the pipeline failed.
func (h *harness) failed(name string) bool {
	for _, u := range h.updates(name) {
		if u.State == observe.UpdateFailed {
			return true
		}
	}
	return false
}

// TestEveryNeverDropsRowsAppendedToAFile is the 1-of-3 repro. With the
// every trigger and a short interval, an epoch read one row of a file that
// was still being written, recorded the file as done, and the two rows
// appended afterwards were never read and never reported. Whatever the
// trigger, that must not happen: the rest of the file is read, or the
// pipeline fails.
func TestEveryNeverDropsRowsAppendedToAFile(t *testing.T) {
	l := newLake(t)
	h := start(t, l, func(ctx context.Context, s *schedule.Service) {
		mustAdd(t, ctx, s, l.ingest(), schedule.Every(20*time.Millisecond))
	})
	// The file arrives whole with one row, so the epoch that reads it
	// reads all there is: nothing is wrong yet.
	writeWhole(t, l, `{"user_id": 1, "page": "p1"}`+"\n")
	h.waitUpdate("ingest", func(u *observe.Update) bool {
		return u.State == observe.UpdateCompleted && u.Rows == 1
	}, "the epoch that reads the first row")

	// Then the writer appends the other two rows.
	appendRow(t, l, 2)
	appendRow(t, l, 3)

	waitFor(t, "the appended rows to be read, or the pipeline to say it cannot", func() bool {
		return len(snapshotRows(t, l)) == 3 || h.failed("ingest")
	})
}

// TestSettleForReadsAnAppendedFileWhole: the same writer, with a settle
// window on the source. The file is left alone until it stops changing, so
// all three rows are read in one epoch and nothing fails.
func TestSettleForReadsAnAppendedFileWhole(t *testing.T) {
	l := newLake(t)
	h := start(t, l, func(ctx context.Context, s *schedule.Service) {
		p := stream.NewPipeline("ingest", stream.Storage(l.storage))
		p.StreamingTable("views", p.ReadFiles("view_files", l.landing+"/", stream.JSON, stream.SettleFor(time.Second)))
		mustAdd(t, ctx, s, p, schedule.Every(20*time.Millisecond))
	})
	for i := 1; i <= 3; i++ {
		appendRow(t, l, i)
		time.Sleep(50 * time.Millisecond)
	}
	waitFor(t, "all three rows to be read", func() bool { return len(snapshotRows(t, l)) == 3 })
	if h.failed("ingest") {
		t.Error("an update failed; the settle window should have made this an ordinary read")
	}
}

// writeWhole puts a file in the landing folder with a rename, so it is
// never seen half written.
func writeWhole(t testing.TB, l *lake, body string) {
	t.Helper()
	tmp := filepath.Join(l.landing, "."+liveFile)
	if err := os.WriteFile(tmp, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(tmp, filepath.Join(l.landing, liveFile)); err != nil {
		t.Fatal(err)
	}
}
