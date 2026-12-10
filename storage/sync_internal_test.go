package storage

import (
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// TestFlushOthersConcurrent checks that concurrent ordered writes on one
// device all wait for the flush of another device that one of them
// started: none may go on to its barrier while that flush runs.
func TestFlushOthersConcurrent(t *testing.T) {
	if !deviceSyncs {
		t.Skip("no device syncs on this system")
	}
	a, b := newDevice(), newDevice()
	release := make(chan struct{})
	var calls atomic.Int32
	a.call = func(string, bool) error {
		calls.Add(1)
		<-release
		return nil
	}
	g := NewSyncGroup()
	g.wrote(a, "/a")
	var returned atomic.Int32
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			if err := g.flushOthers(b); err != nil {
				t.Error(err)
			}
			returned.Add(1)
		})
	}
	waitFor(t, func() bool { return calls.Load() == 1 })
	time.Sleep(10 * time.Millisecond)
	if n := returned.Load(); n != 0 {
		t.Fatalf("%d callers went on while the flush of a was running", n)
	}
	close(release)
	wg.Wait()
	if n := calls.Load(); n != 1 {
		t.Errorf("%d flushes of a, want 1 shared", n)
	}
}

// TestDeviceSyncCoalesces checks the group commit of barriers and flushes:
// every caller gets a call that started after it asked, callers that wait
// together share one, and a flush is never served by a barrier.
func TestDeviceSyncCoalesces(t *testing.T) {
	d := newDevice()
	var mu sync.Mutex
	var calls []bool // full, per call
	release := make(chan struct{})
	entered := make(chan struct{}, 100)
	d.call = func(_ string, full bool) error {
		entered <- struct{}{}
		<-release
		mu.Lock()
		calls = append(calls, full)
		mu.Unlock()
		return nil
	}
	// The first caller starts a round and blocks in it.
	first := make(chan error)
	go func() { first <- d.sync(false, "") }()
	<-entered
	// Callers arriving now need a later round: the running one started
	// before them. They share that next round, which is a full flush
	// because one of them wants one.
	var wg sync.WaitGroup
	errs := make([]error, 10)
	for i := range errs {
		wg.Go(func() { errs[i] = d.sync(i == 3, "") })
	}
	waitFor(t, func() bool {
		d.mu.Lock()
		defer d.mu.Unlock()
		return d.wantFull
	})
	time.Sleep(10 * time.Millisecond) // let the other callers queue up
	release <- struct{}{}             // finish round 1
	if err := <-first; err != nil {
		t.Fatal(err)
	}
	<-entered             // round 2 started
	release <- struct{}{} // finish it
	close(release)        // later rounds, if any, do not block
	wg.Wait()
	for _, err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	mu.Lock()
	defer mu.Unlock()
	if len(calls) > 3 || calls[0] || !calls[1] {
		t.Errorf("calls (full?) = %v: want a barrier, then a shared full flush", calls)
	}
}

// TestDeviceSyncError: a failed round is sticky. A retry that succeeds
// says nothing about the writes of the attempt that failed, because a
// failed fsync drops the data it could not write and the next one has
// nothing left to report. So every later sync of the device fails too, and
// the error is permanent to its caller.
func TestDeviceSyncError(t *testing.T) {
	d := newDevice()
	boom := errors.New("boom")
	d.call = func(string, bool) error { return boom }
	if err := d.sync(true, ""); !errors.Is(err, boom) || !errors.Is(err, ErrSyncFailed) {
		t.Fatalf("sync = %v, want %v wrapped in %v", err, boom, ErrSyncFailed)
	}
	calls := 0
	d.call = func(string, bool) error { calls++; return nil }
	for range 3 {
		if err := d.sync(true, ""); !errors.Is(err, ErrSyncFailed) {
			t.Fatalf("sync after a failed round = %v, want %v", err, ErrSyncFailed)
		}
	}
	if calls != 0 {
		t.Errorf("%d syncs issued after the device failed, want none", calls)
	}
	// Even a caller waiting on a round older than the error gets it.
	if err := d.syncAfter(false, 0, ""); !errors.Is(err, ErrSyncFailed) {
		t.Errorf("syncAfter = %v, want %v", err, ErrSyncFailed)
	}
}

// TestFlushOthers checks that an ordered write on one device first flushes
// the group's other devices, as a barrier orders one device only.
func TestFlushOthers(t *testing.T) {
	if !deviceSyncs {
		t.Skip("no device syncs on this system")
	}
	var mu sync.Mutex
	flushed := map[*device]int{}
	mk := func() *device {
		d := newDevice()
		d.call = func(_ string, full bool) error {
			mu.Lock()
			if full {
				flushed[d]++
			}
			mu.Unlock()
			return nil
		}
		return d
	}
	a, b := mk(), mk()
	g := NewSyncGroup()
	g.wrote(a, "/a")
	g.wrote(b, "/b")
	if err := g.flushOthers(b); err != nil {
		t.Fatal(err)
	}
	if flushed[a] != 1 || flushed[b] != 0 {
		t.Errorf("flushOthers(b): flushes a=%d b=%d, want 1 and 0", flushed[a], flushed[b])
	}
	if _, ok := g.dirty[a]; ok {
		t.Error("a is still dirty after its flush")
	}
	if err := g.Flush(t.Context()); err != nil {
		t.Fatal(err)
	}
	if flushed[a] != 1 || flushed[b] != 1 || len(g.dirty) != 0 {
		t.Errorf("Flush: flushes a=%d b=%d, dirty %v", flushed[a], flushed[b], g.dirty)
	}
}

func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatal("timed out")
		}
		time.Sleep(time.Millisecond)
	}
}
