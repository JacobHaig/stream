package engine

import (
	"errors"
	"maps"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// TestAnUpdateThatRunsOutOfTimeFails: an update longer than its timeout
// stops between two steps and ends as failed, with the error kind
// "timeout", not as canceled. The next update commits the same input once.
func TestAnUpdateThatRunsOutOfTimeFails(t *testing.T) {
	lake := newLake(t)
	lake.drop(redefineDays[0]...)
	var slow atomic.Bool
	slow.Store(true)
	var guard sync.Mutex
	var failed []Event
	engine := serving(t, lake.ckpt, []Pipeline{tiers(lake, "")},
		withHook(func(_ string, point hookPoint, _ uint64) error {
			if point == hookAfterExec && slow.Load() {
				time.Sleep(300 * time.Millisecond)
			}
			return nil
		}),
		OnEvent(func(event Event) {
			if event.Type == EventRunFailed {
				guard.Lock()
				failed = append(failed, event)
				guard.Unlock()
			}
		}))

	result, err := engine.RunPipeline(t.Context(), "tiers", RunOptions{Timeout: 50 * time.Millisecond})
	timeout, found := errors.AsType[*TimeoutError](err)
	if !found || timeout.Timeout != 50*time.Millisecond || timeout.Pipeline != "tiers" {
		t.Fatalf("RunPipeline = %v, want a *TimeoutError", err)
	}
	if result.State != StateFailed {
		t.Fatalf("state %s, want failed", result.State)
	}
	if kind := ErrorKindOf(err); kind != ErrorKindTimeout {
		t.Fatalf("ErrorKindOf = %q, want %q", kind, ErrorKindTimeout)
	}
	guard.Lock()
	if len(failed) != 1 || failed[0].ErrorKind != ErrorKindTimeout {
		t.Fatalf("run_failed events %+v, want one of kind timeout", failed)
	}
	guard.Unlock()

	slow.Store(false)
	mustUpdate(t, engine, "tiers", RunOptions{Timeout: time.Minute})
	got, _ := lake.rows("silver")
	if want := map[string]int64{"id=1:int amount=10:int": 1, "id=2:int amount=3:int": 1}; !maps.Equal(got, want) {
		t.Fatalf("silver %v, want %v", got, want)
	}
}
