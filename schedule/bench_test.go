package schedule_test

import (
	"context"
	"testing"
	"time"

	"github.com/uhstray-io/stream/observe"
	"github.com/uhstray-io/stream/schedule"
)

// BenchmarkUpdate measures a small update through the scheduler: a file of
// 20 rows lands, "run now" asks for an update of ingest, and the op ends
// when analytics (an aggregate woken by ingest's commit) has finished its
// update.
func BenchmarkUpdate(b *testing.B) {
	l := newLake(b)
	l.drop(b, 20)
	h := start(b, l, func(ctx context.Context, s *schedule.Service) {
		mustAdd(b, ctx, s, l.ingest(), schedule.Manual())
		mustAdd(b, ctx, s, l.analytics(), schedule.Every(time.Hour))
	})
	count := func(name string) int {
		n := 0
		for _, u := range h.updates(name) {
			if u.State == observe.UpdateCompleted {
				n++
			}
		}
		return n
	}
	wait := func(name string, n int) {
		deadline := time.Now().Add(30 * time.Second)
		for count(name) < n {
			if time.Now().After(deadline) {
				b.Fatalf("%s: timed out waiting for update %d", name, n)
			}
			time.Sleep(100 * time.Microsecond)
		}
	}
	if err := h.svc.RunNow("ingest"); err != nil {
		b.Fatal(err)
	}
	wait("analytics", 1)
	var ingestMS, analyticsMS int64
	b.ResetTimer()
	for i := range b.N {
		b.StopTimer()
		l.drop(b, 20)
		b.StartTimer()
		if err := h.svc.RunNow("ingest"); err != nil {
			b.Fatal(err)
		}
		wait("analytics", i+2)
	}
	b.StopTimer()
	hi, ha := h.updates("ingest"), h.updates("analytics")
	for _, u := range hi[len(hi)-b.N:] {
		ingestMS += u.DurationMS
	}
	for _, u := range ha[len(ha)-b.N:] {
		analyticsMS += u.DurationMS
	}
	if testing.Verbose() {
		u := hi[len(hi)-1]
		b.Logf("ingest: queued %v started %v ended %v dur %d", u.Queued, u.Started, u.Ended, u.DurationMS)
		for _, sp := range u.Spans {
			b.Logf("  %s %s start=%d dur_us=%d", sp.Kind, sp.Name, sp.StartMS, sp.DurationUS)
		}
	}
	b.ReportMetric(float64(ingestMS)/float64(b.N), "ingest-ms/op")
	b.ReportMetric(float64(analyticsMS)/float64(b.N), "analytics-ms/op")
}
