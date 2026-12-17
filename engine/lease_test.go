package engine

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/uhstray-io/stream/storage"
	"github.com/uhstray-io/stream/storage/s3/s3test"
)

// leaseBackends returns a lake on each kind of storage the checkpoint lease
// must work on: memory, a local disk and S3.
func leaseBackends(t *testing.T) map[string]func(t *testing.T) *lake {
	return map[string]func(t *testing.T) *lake{
		"mem": newLake,
		"local": func(t *testing.T) *lake {
			dir := t.TempDir()
			return &lake{t: t, landing: filepath.Join(dir, "landing"), storage: filepath.Join(dir, "lake"),
				ckpt: filepath.Join(dir, "ckpt")}
		},
		"s3": func(t *testing.T) *lake {
			srv := s3test.NewServer(t)
			srv.SetEnv(t)
			return &lake{t: t, landing: srv.URL("lake", "landing"), storage: srv.URL("lake", "tables"),
				ckpt: srv.URL("lake", "ckpt")}
		},
	}
}

// withLeaseTTL shortens the checkpoint lease, so that a test can watch one
// lapse.
func withLeaseTTL(ttl time.Duration) Option { return func(cfg *config) { cfg.leaseTTL = ttl } }

func openRoot(t *testing.T, url string) storage.Bucket {
	t.Helper()
	root, err := storage.Open(t.Context(), url)
	if err != nil {
		t.Fatal(err)
	}
	return root
}

// runLeaseOnce runs the tiers pipeline of l once with a fresh engine.
func runLeaseOnce(lake *lake, opts ...Option) error {
	runner := New(testOpts(lake.ckpt, opts...)...)
	if err := runner.Add(tiers(lake, ""), Triggered()); err != nil {
		lake.t.Fatal(err)
	}
	return runner.Run(lake.t.Context())
}

// TestSecondEngineIsRefused runs an engine that holds the checkpoints (it
// runs updates, so it holds them until Stop) and starts a second engine on
// them, with Run and with RunPipeline: both are refused before they write
// anything. Once the first engine stops, the second runs at once.
func TestSecondEngineIsRefused(t *testing.T) {
	for name, newBackend := range leaseBackends(t) {
		t.Run(name, func(t *testing.T) {
			lake := newBackend(t)
			lake.drop(`{"id":1,"amount":10}`)
			first := serving(t, lake.ckpt, []Pipeline{tiers(lake, "")})
			mustUpdate(t, first, "tiers", RunOptions{})
			committed := committedEpoch(t, lake, "tiers")

			lake.drop(`{"id":2,"amount":3}`)
			err := runLeaseOnce(lake)
			if !errors.Is(err, ErrCheckpointsInUse) {
				t.Fatalf("Run of a second engine: %v, want ErrCheckpointsInUse", err)
			}
			second := serving(t, lake.ckpt, []Pipeline{tiers(lake, "")})
			if _, err := second.RunPipeline(t.Context(), "tiers", RunOptions{}); !errors.Is(err, ErrCheckpointsInUse) {
				t.Fatalf("RunPipeline of a second engine: %v, want ErrCheckpointsInUse", err)
			}
			if got := committedEpoch(t, lake, "tiers"); got != committed {
				t.Fatalf("the refused engines moved the checkpoints from epoch %d to %d", committed, got)
			}

			if err := first.Stop(t.Context()); err != nil {
				t.Fatal(err)
			}
			if res := mustUpdate(t, second, "tiers", RunOptions{}); res.FirstEpoch != committed+1 {
				t.Fatalf("second engine after the first stopped: %+v", res)
			}
			sameAs(t, lake, tiersAt(""), "bronze", "silver")
		})
	}
}

// TestCrashedHolderLapses leaves a hold behind as a process that crashed
// does: taken, never renewed, never let go. An engine is refused while the
// hold lasts, and for the clock allowance after its expiry, and takes over
// once that has passed too.
//
// The test moves the expiry back instead of waiting for it. The engine
// that takes over uses the same TTL for its own hold, so one short enough
// to wait for is also one that a busy machine fails to renew in time.
func TestCrashedHolderLapses(t *testing.T) {
	const ttl = time.Hour
	for name, newBackend := range leaseBackends(t) {
		t.Run(name, func(t *testing.T) {
			lake := newBackend(t)
			lake.drop(`{"id":1,"amount":10}`)
			crashed, err := acquireLease(t.Context(), openRoot(t, lake.ckpt), lake.ckpt, ttl, "a-process-that-crashed")
			if err != nil {
				t.Fatal(err)
			}
			if err := runLeaseOnce(lake, withLeaseTTL(ttl)); !errors.Is(err, ErrCheckpointsInUse) {
				t.Fatalf("Run while the crashed hold lasts: %v, want ErrCheckpointsInUse", err)
			}
			expired := func(ago time.Duration) {
				record := crashed.record
				record.Expires = time.Now().Add(-ago)
				if err := writeLease(t.Context(), crashed.bucket.Put, crashed.generation, record); err != nil {
					t.Fatal(err)
				}
			}
			expired(0)
			if err := runLeaseOnce(lake, withLeaseTTL(ttl)); !errors.Is(err, ErrCheckpointsInUse) {
				t.Fatalf("Run within the clock allowance of the crashed hold: %v, want ErrCheckpointsInUse", err)
			}
			expired(clockAllowance(ttl) + time.Second)
			if err := runLeaseOnce(lake, withLeaseTTL(ttl)); err != nil {
				t.Fatalf("Run once the crashed hold lapsed: %v", err)
			}
			sameAs(t, lake, tiersAt(""), "bronze", "silver")
		})
	}
}

// TestHoldOfThisProcessThatEndedIsFree leaves a hold behind as an engine
// of this process does when it ends without writing that it let go (the
// crash matrix replays storage to such points). The process knows that
// engine is gone, so the next one takes over at once.
func TestHoldOfThisProcessThatEndedIsFree(t *testing.T) {
	lake := newLake(t)
	lake.drop(`{"id":1,"amount":10}`)
	ended, err := acquireLease(t.Context(), openRoot(t, lake.ckpt), lake.ckpt, time.Hour, thisProcess)
	if err != nil {
		t.Fatal(err)
	}
	if err := runLeaseOnce(lake); !errors.Is(err, ErrCheckpointsInUse) {
		t.Fatalf("Run while an engine of this process holds the checkpoints: %v, want ErrCheckpointsInUse", err)
	}
	heldHere.Delete(ended.record.Hold) // the engine ended; its release never landed
	if err := runLeaseOnce(lake); err != nil {
		t.Fatalf("Run after the holding engine ended: %v", err)
	}
}

// TestEnginesRaceToStart starts several engines on one checkpoint location
// at once. Exactly one runs; the others are refused.
func TestEnginesRaceToStart(t *testing.T) {
	const engines = 8
	for name, newBackend := range leaseBackends(t) {
		t.Run(name, func(t *testing.T) {
			lake := newBackend(t)
			lake.drop(`{"id":1,"amount":10}`)
			var (
				start   = make(chan struct{})
				group   sync.WaitGroup
				results = make([]error, engines)
			)
			for i := range engines {
				racer := serving(t, lake.ckpt, []Pipeline{tiers(lake, "")})
				group.Go(func() {
					<-start
					_, results[i] = racer.RunPipeline(t.Context(), "tiers", RunOptions{})
				})
			}
			close(start)
			group.Wait()
			winners := 0
			for i, err := range results {
				switch {
				case err == nil:
					winners++
				case !errors.Is(err, ErrCheckpointsInUse):
					t.Errorf("engine %d: %v", i, err)
				}
			}
			if winners != 1 {
				t.Fatalf("%d engines ran, want exactly 1: %v", winners, results)
			}
			sameAs(t, lake, tiersAt(""), "bronze", "silver")
		})
	}
}

// TestProcessesRaceForTheLease is TestEnginesRaceToStart between
// processes: each claimant is a process of its own, so only the storage
// can tell them apart.
func TestProcessesRaceForTheLease(t *testing.T) {
	const claimants = 16
	for name, newBackend := range leaseBackends(t) {
		t.Run(name, func(t *testing.T) {
			lake := newBackend(t)
			root := openRoot(t, lake.ckpt)
			var (
				start = make(chan struct{})
				group sync.WaitGroup
				won   = make([]*lease, claimants)
				errs  = make([]error, claimants)
			)
			for i := range claimants {
				group.Go(func() {
					<-start
					won[i], errs[i] = acquireLease(t.Context(), root, lake.ckpt, time.Minute, fmt.Sprintf("process-%d", i))
				})
			}
			close(start)
			group.Wait()
			winners := 0
			for i, err := range errs {
				switch {
				case err == nil:
					winners++
				case !errors.Is(err, ErrCheckpointsInUse):
					t.Errorf("claimant %d: %v", i, err)
				}
			}
			if winners != 1 {
				t.Fatalf("%d claimants took the lease, want exactly 1", winners)
			}
		})
	}
}

// TestLostLeaseStopsTheEngine has another engine take the checkpoints
// from under a running one, as happens when the running one was paused
// past its lease. The running engine notices at its next renewal and
// stops writing: Run returns ErrCheckpointsInUse, and so does every
// RunPipeline after it.
func TestLostLeaseStopsTheEngine(t *testing.T) {
	const ttl = 300 * time.Millisecond
	t.Run("Run", func(t *testing.T) {
		lake := newLake(t)
		lake.drop(`{"id":1,"amount":10}`)
		running := New(testOpts(lake.ckpt, withLeaseTTL(ttl))...)
		if err := running.Add(tiers(lake, ""), Continuous(10*time.Millisecond)); err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		done := make(chan error, 1)
		go func() { done <- running.Run(ctx) }()
		takeOver(t, lake.ckpt)
		if err := <-done; !errors.Is(err, ErrCheckpointsInUse) {
			t.Fatalf("Run that lost its lease: %v, want ErrCheckpointsInUse", err)
		}
		if ctx.Err() != nil {
			t.Fatal("Run ran until the test gave up: it never noticed the lost lease")
		}
	})
	t.Run("RunPipeline", func(t *testing.T) {
		lake := newLake(t)
		lake.drop(`{"id":1,"amount":10}`)
		running := serving(t, lake.ckpt, []Pipeline{tiers(lake, "")}, withLeaseTTL(ttl))
		mustUpdate(t, running, "tiers", RunOptions{})
		takeOver(t, lake.ckpt)
		deadline := time.Now().Add(10 * time.Second)
		for {
			_, err := running.RunPipeline(t.Context(), "tiers", RunOptions{})
			if errors.Is(err, ErrCheckpointsInUse) {
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if time.Now().After(deadline) {
				t.Fatal("the engine kept running updates after it lost its lease")
			}
			time.Sleep(20 * time.Millisecond)
		}
	})
}

// takeOver writes the next generation of the lease at url for another
// process, waiting first until the current one is there.
func takeOver(t *testing.T, url string) {
	t.Helper()
	takeOverLease(t, openRoot(t, url))
}

// takeOverLease is takeOver for a location that is open already.
func takeOverLease(t *testing.T, root storage.Bucket) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		latest, _, found, err := readLatestLease(t.Context(), root)
		if err != nil {
			t.Fatal(err)
		}
		if found {
			record := leaseRecord{Owner: "the engine that took over", Process: "another-process", Hold: randomID(),
				Expires: time.Now().Add(time.Hour)}
			if err := writeLease(t.Context(), root.PutIfAbsent, latest+1, record); err != nil {
				t.Fatal(err)
			}
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("the engine never took the lease")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// TestFailedStartLetsGo fails the first update after the engine took the
// lease (an unreadable refresh marker stops the engine from planning). The
// engine must let go, or every later engine would be refused.
func TestFailedStartLetsGo(t *testing.T) {
	lake := newLake(t)
	lake.drop(`{"id":1,"amount":10}`)
	root := openRoot(t, lake.ckpt)
	marker := "tiers/" + markerKey
	if err := root.Put(t.Context(), marker, strings.NewReader("not json")); err != nil {
		t.Fatal(err)
	}
	failed := serving(t, lake.ckpt, []Pipeline{tiers(lake, "")})
	if _, err := failed.RunPipeline(t.Context(), "tiers", RunOptions{}); err == nil || errors.Is(err, ErrCheckpointsInUse) {
		t.Fatalf("first update over an unreadable marker: %v, want it to fail on the marker", err)
	}
	if err := root.Delete(t.Context(), marker); err != nil {
		t.Fatal(err)
	}
	if err := runLeaseOnce(lake); err != nil {
		t.Fatalf("Run after an engine failed to start: %v", err)
	}
}
