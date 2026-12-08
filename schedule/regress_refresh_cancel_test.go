package schedule_test

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	stream "github.com/uhstray-io/stream"
	"github.com/uhstray-io/stream/observe"
	"github.com/uhstray-io/stream/schedule"
)

func ingestNamed(t testing.TB, l *lake, name string) *stream.Pipeline {
	dir := filepath.Join(l.landing, name)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "a.json"), []byte(`{"user_id": 1, "page": "p"}`+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	p := stream.NewPipeline(name, stream.Storage(l.storage))
	p.StreamingTable(name+"_t", p.ReadFiles(name+"_files", dir+"/", stream.JSON))
	return p
}

// FullRefresh(a) sets a.refreshing and b.refreshing. Cancel(a) while a's
// refresh request has not started yet (a is queued behind its upstream z)
// drops the request but leaves a.refreshing true. b's loop then waits in
// waitUpstreams for a's refresh forever: b never updates again, and
// RunNow(b) cannot help.
func TestReviewCanceledRefreshStrandsDownstream(t *testing.T) {
	l := newLake(t)
	var svc *schedule.Service
	h := start(t, l, func(ctx context.Context, s *schedule.Service) {
		svc = s
		mustAdd(t, ctx, s, ingestNamed(t, l, "z"), schedule.Every(time.Hour))
		mustAdd(t, ctx, s, ingestNamed(t, l, "a"), schedule.Every(time.Hour), schedule.DependsOn("z"))
		mustAdd(t, ctx, s, ingestNamed(t, l, "b"), schedule.Every(time.Hour), schedule.DependsOn("a"))
	})
	for _, n := range []string{"z", "a", "b"} {
		h.waitUpdate(n, func(u *observe.Update) bool { return u.State == observe.UpdateCompleted }, "first update")
	}
	if err := svc.FullRefresh("z"); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.Cancel("a"); err != nil { // a waits for z's refresh: its request is dropped
		t.Fatal(err)
	}
	h.waitUpdate("z", func(u *observe.Update) bool { return u.FullRefresh && u.State.Done() }, "z refresh")
	time.Sleep(time.Second)
	_ = svc.RunNow("b")
	deadline := time.Now().Add(4 * time.Second)
	for time.Now().Before(deadline) {
		for _, u := range h.updates("b") {
			if u.ID > 1 {
				return
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	for _, n := range []string{"z", "a", "b"} {
		for _, u := range h.updates(n) {
			t.Logf("%s %d %s %s full=%v", n, u.ID, u.State, u.Cause, u.FullRefresh)
		}
	}
	p, _ := svc.Snapshot("b")
	reason := ""
	if p.Queued != nil {
		reason = p.Queued.Reason
	}
	t.Errorf("b never ran again (not even RunNow) after a's pending refresh was canceled: state=%s queued=%q", p.State, reason)
}
