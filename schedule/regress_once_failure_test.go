package schedule_test

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/uhstray-io/stream/observe"
	"github.com/uhstray-io/stream/schedule"
)

// TestOnceFailureIsReportedInAMixedService: a once pipeline gets exactly
// one update, so that update's failure is its result. Run used to report
// those failures only when every pipeline of the service was once; add a
// pipeline on any other trigger and the same failed job made Run return
// nil, which `stream serve` prints as a clean stop and exits 0 on.
func TestOnceFailureIsReportedInAMixedService(t *testing.T) {
	lake := newLake(t)
	lake.drop(t, 2)
	// A file the reader cannot parse: the once pipeline's one update fails.
	if err := os.WriteFile(filepath.Join(lake.landing, "part-bad.json"),
		[]byte("{\"user_id\": 1, \"page\": \"p1\"}\nnot json\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	met := observe.NewMetrics()
	rec := observe.NewRecorder(observe.WithMetrics(met))
	svc := schedule.New(rec, met, schedule.Checkpoints(lake.checkpoints), schedule.Logger(quiet()))
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	mustAdd(t, ctx, svc, lake.ingest(), schedule.Once())
	// A second pipeline on another trigger makes the service mixed. It
	// never runs, so it cannot be the source of the error.
	mustAdd(t, ctx, svc, lake.analytics(), schedule.Manual())

	done := make(chan error, 1)
	go func() { done <- svc.Run(ctx) }()
	waitFor(t, "the once pipeline to fail", func() bool {
		for _, update := range rec.History("ingest") {
			if update.State == observe.UpdateFailed {
				return true
			}
		}
		return false
	})
	cancel()

	select {
	case err := <-done:
		if err == nil {
			t.Fatal("Run = nil after the once pipeline failed, want the failure")
		}
		if !strings.Contains(err.Error(), "ingest") {
			t.Errorf("Run = %v, want the failure of pipeline ingest", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Run did not return")
	}
}
