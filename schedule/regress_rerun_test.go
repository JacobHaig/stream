package schedule_test

import (
	"context"
	"testing"
	"time"

	"github.com/uhstray-io/stream/observe"
	"github.com/uhstray-io/stream/schedule"
)

// A second Run after the first returned used to close p.firstDone again
// ("close of closed channel") for a manual pipeline. It returns an error now.
func TestRunTwiceReturnsError(t *testing.T) {
	l := newLake(t)
	l.drop(t, 2)
	svc := schedule.New(observe.NewRecorder(), nil, schedule.Checkpoints(l.checkpoints), schedule.Logger(quiet()))
	mustAdd(t, t.Context(), svc, l.ingest(), schedule.Manual())
	for i := range 2 {
		ctx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
		func() {
			defer func() {
				if r := recover(); r != nil {
					t.Fatalf("Run #%d panicked: %v", i+1, r)
				}
			}()
			err := svc.Run(ctx)
			if i == 1 && err == nil {
				t.Fatal("second Run returned nil, want an error")
			}
		}()
		cancel()
	}
}
