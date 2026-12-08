package schedule_test

import (
	"context"
	"testing"
	"time"

	"github.com/uhstray-io/stream/observe"
	"github.com/uhstray-io/stream/schedule"
)

// Redescribe(analytics) runs setLayers over every pipeline's
// *PipelineInfo under s.mu, writing TableInfo.Depth/Layer in place, while
// the recorder (r.mu only) reads the same TableInfo in Handle -> flow for
// ingest's running updates.
func TestReviewRedescribeRacesWithRecorder(t *testing.T) {
	l := newLake(t)
	l.drop(t, 3)
	h := start(t, l, func(ctx context.Context, s *schedule.Service) {
		mustAdd(t, ctx, s, l.ingest(), schedule.Continuous())
		mustAdd(t, ctx, s, l.analytics(), schedule.Continuous())
	})
	h.waitUpdate("analytics", func(u *observe.Update) bool { return u.State == observe.UpdateCompleted }, "first update")
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		l.drop(t, 2)
		for range 5 {
			if _, err := h.svc.Redescribe(t.Context(), "analytics"); err != nil {
				t.Fatal(err)
			}
		}
		time.Sleep(5 * time.Millisecond)
	}
}
