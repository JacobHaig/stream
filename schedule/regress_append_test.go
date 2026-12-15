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

func appendRow(test testing.TB, lake *lake, index int) {
	test.Helper()
	file, err := os.OpenFile(filepath.Join(lake.landing, liveFile), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		test.Fatal(err)
	}
	if _, err := fmt.Fprintf(file, `{"user_id": %d, "page": "p%d"}`+"\n", index, index%3); err != nil {
		file.Close()
		test.Fatal(err)
	}
	if err := file.Close(); err != nil {
		test.Fatal(err)
	}
}

// failed reports whether any update of the pipeline failed.
func (harness *harness) failed(name string) bool {
	for _, update := range harness.updates(name) {
		if update.State == observe.UpdateFailed {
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
	lake := newLake(t)
	harness := start(t, lake, func(ctx context.Context, service *schedule.Service) {
		mustAdd(t, ctx, service, lake.ingest(), schedule.Every(20*time.Millisecond))
	})
	// The file arrives whole with one row, so the epoch that reads it
	// reads all there is: nothing is wrong yet.
	writeWhole(t, lake, `{"user_id": 1, "page": "p1"}`+"\n")
	harness.waitUpdate("ingest", func(update *observe.Update) bool {
		return update.State == observe.UpdateCompleted && update.Rows == 1
	}, "the epoch that reads the first row")

	// Then the writer appends the other two rows.
	appendRow(t, lake, 2)
	appendRow(t, lake, 3)

	// An append does not touch the folder, so if the service has already
	// seen the folder idle, it finds the change at its next full listing,
	// which comes every 30 seconds.
	waitWithin(t, 45*time.Second, "the appended rows to be read, or the pipeline to say it cannot", func() bool {
		return len(rowsSoFar(lake)) == 3 || harness.failed("ingest")
	})
}

// TestSettleForReadsAnAppendedFileWhole: the same writer, with a settle
// window on the source. The file is left alone until it stops changing, so
// all three rows are read in one epoch and nothing fails.
func TestSettleForReadsAnAppendedFileWhole(t *testing.T) {
	lake := newLake(t)
	harness := start(t, lake, func(ctx context.Context, service *schedule.Service) {
		pipeline := stream.NewPipeline("ingest", stream.Storage(lake.storage))
		pipeline.StreamingTable("views", pipeline.ReadFiles("view_files", lake.landing+"/", stream.JSON, stream.SettleFor(time.Second)))
		mustAdd(t, ctx, service, pipeline, schedule.Every(20*time.Millisecond))
	})
	for i := 1; i <= 3; i++ {
		appendRow(t, lake, i)
		time.Sleep(50 * time.Millisecond)
	}
	waitFor(t, "all three rows to be read", func() bool { return len(rowsSoFar(lake)) == 3 })
	if harness.failed("ingest") {
		t.Error("an update failed; the settle window should have made this an ordinary read")
	}
}

// writeWhole puts a file in the landing folder with a rename, so it is
// never seen half written.
func writeWhole(test testing.TB, lake *lake, body string) {
	test.Helper()
	tmp := filepath.Join(lake.landing, "."+liveFile)
	if err := os.WriteFile(tmp, []byte(body), 0o644); err != nil {
		test.Fatal(err)
	}
	if err := os.Rename(tmp, filepath.Join(lake.landing, liveFile)); err != nil {
		test.Fatal(err)
	}
}
