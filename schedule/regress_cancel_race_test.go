package schedule_test

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/uhstray-io/stream/observe"
	"github.com/uhstray-io/stream/schedule"
)

// Once the recorder shows an update finished, Cancel has nothing to stop
// and must return ErrNotRunning. The cancel handle used to be cleared only
// after the recorder finished the update, so a Cancel in between was
// accepted (202) for an update that had already completed.
func TestCancelAfterUpdateFinishedIsNotRunning(t *testing.T) {
	l := newLake(t)
	l.drop(t, 2)
	var svc *schedule.Service
	h := start(t, l, func(ctx context.Context, s *schedule.Service) {
		svc = s
		mustAdd(t, ctx, s, l.ingest(), schedule.Manual())
	})
	_, _, sub := h.rec.Subscribe(0)
	defer sub.Close()
	var last int64
	for i := range 20 {
		if err := svc.RunNow("ingest"); err != nil {
			t.Fatal(err)
		}
		timeout := time.After(10 * time.Second)
	wait:
		for {
			select {
			case m, ok := <-sub.C:
				if !ok {
					t.Fatal("subscription closed")
				}
				if m.Kind != "update" {
					continue
				}
				var u observe.Update
				if err := json.Unmarshal(m.Data, &u); err != nil {
					t.Fatal(err)
				}
				if u.Pipeline == "ingest" && u.ID > last && u.State.Done() {
					last = u.ID
					break wait
				}
			case <-timeout:
				t.Fatalf("run %d: no finished update", i)
			}
		}
		if id, err := svc.Cancel("ingest"); !errors.Is(err, schedule.ErrNotRunning) {
			t.Fatalf("run %d: Cancel right after update %d finished: id %d, err %v; want ErrNotRunning", i, last, id, err)
		}
	}
}
