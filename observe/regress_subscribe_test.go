package observe

import "testing"

// After a server restart the browser's EventSource reconnects with the old
// process's Last-Event-ID, which is above the new recorder's sequence. The
// client missed everything since the restart, but Subscribe says complete,
// so the SSE handler sends no reset and the dashboard stays stale.
func TestReviewSubscribeAfterRestartNotComplete(t *testing.T) {
	r := NewRecorder()
	r.ServiceEvent("p", "paused", "info", "paused") // seq 1, 2, 3 in the new process
	r.ServiceEvent("p", "resumed", "info", "resumed")
	r.ServiceEvent("p", "paused", "info", "paused")
	replay, complete, sub := r.Subscribe(5000) // id from the previous process
	defer sub.Close()
	if complete {
		t.Errorf("Subscribe(5000) with seq=%d: complete=true, replay=%d messages; the client misses the new process's state", r.Seq(), len(replay))
	}
}
