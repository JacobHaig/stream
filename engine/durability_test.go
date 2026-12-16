package engine

import (
	"path/filepath"
	"runtime"
	"testing"

	"github.com/uhstray-io/stream/storage"
)

// TestCrashRecoveryLocal is TestCrashRecovery on local disk, where the
// writes of an epoch go through a sync group: crash at each step of epoch
// 2, including after the commit record but before the flush, restart with
// a fresh engine, and check that the tables equal a clean run.
func TestCrashRecoveryLocal(t *testing.T) {
	for _, point := range []hookPoint{hookAfterOffsets, hookAfterExec, hookAfterTables, hookAfterNodes, hookAfterState, hookAfterCommit} {
		t.Run(string(point), func(t *testing.T) {
			dir := t.TempDir()
			tables, ckpt := filepath.Join(dir, "tables"), filepath.Join(dir, "ckpt")
			in := newSalesInputs()
			customers := customerBatch()
			in.customers.Insert(customers...)
			var orders []Order
			push := func(first int64) {
				b := orderBatch(first, 25)
				orders = append(orders, b...)
				in.orders.Insert(b...)
			}
			run := func(opts ...Option) (*Engine, error) {
				e := New(testOpts(ckpt, opts...)...)
				if err := e.Add(salesPipeline(tables, in, nil), Triggered()); err != nil {
					t.Fatal(err)
				}
				return e, e.Run(t.Context())
			}
			push(0)
			if _, err := run(); err != nil {
				t.Fatal(err)
			}
			push(25)
			crash := withHook(func(_ string, p hookPoint, epoch uint64) error {
				if p == point && epoch == 2 {
					return permanent(errCrash)
				}
				return nil
			})
			e, err := run(crash)
			if err == nil {
				t.Fatal("crash run succeeded")
			}
			if st := statusOf(t, e, "sales"); st.State != StateFailed || st.LastEpoch != 1 {
				t.Fatalf("after crash: %+v", st)
			}
			cp, err := ReadCheckpoint(t.Context(), ckpt, "sales")
			if err != nil {
				t.Fatal(err)
			}
			if want := map[bool]uint64{true: 2, false: 1}[point == hookAfterCommit]; cp.Epoch != want {
				t.Errorf("committed epoch after the crash: %d, want %d", cp.Epoch, want)
			}
			push(50)
			e, err = run()
			if err != nil {
				t.Fatal(err)
			}
			checkSales(t, tables, orders, customers)
			if st := statusOf(t, e, "sales"); st.LastEpoch != 3 {
				t.Errorf("last epoch %d, want 3", st.LastEpoch)
			}
		})
	}
}

// TestEpochSyncs checks the sync calls of an epoch on local disk: one full
// flush per epoch on macOS, where the other writes are ordered by
// barriers; with a checkpoint bucket outside sync groups (mem), one flush
// before the commit record instead. The counts are process-wide, so this
// test does not run in parallel with others. Keep one engine running across
// updates so the checkpoint lease's acquisition and release fall outside
// the epoch we measure (ADR-0024).
func TestEpochSyncs(t *testing.T) {
	if runtime.GOOS != "darwin" {
		t.Skip("full flushes and barriers are used on macOS only")
	}
	for _, c := range []struct {
		name     string
		localCkp bool
	}{{"local checkpoints", true}, {"mem checkpoints", false}} {
		t.Run(c.name, func(t *testing.T) {
			dir := t.TempDir()
			tables := filepath.Join(dir, "tables")
			ckpt := memURL("ckpt")
			if c.localCkp {
				ckpt = filepath.Join(dir, "ckpt")
			}
			in := newSalesInputs()
			in.customers.Insert(customerBatch()...)
			engine := serving(t, ckpt, []Pipeline{salesPipeline(tables, in, nil)})
			in.orders.Insert(orderBatch(0, 25)...)
			mustUpdate(t, engine, "sales", RunOptions{}) // creates the tables and folders
			for i := range 3 {
				in.orders.Insert(orderBatch(int64(25*(i+1)), 25)...)
				before := storage.LocalSyncStats()
				update := mustUpdate(t, engine, "sales", RunOptions{})
				if update.Epochs != 1 {
					t.Fatalf("update %d: got %d epochs, want 1", i, update.Epochs)
				}
				got := storage.LocalSyncStats().Sub(before)
				if got.FullSyncs != 1 {
					t.Errorf("update %d: %+v, want exactly 1 full sync", i, got)
				}
				if got.Barriers < 1 || got.Barriers > got.Writes {
					t.Errorf("update %d: %+v, want between 1 barrier and one per write", i, got)
				}
				t.Logf("update %d: %+v", i, got)
			}
			if st := statusOf(t, engine, "sales"); st.LastEpoch != 4 {
				t.Errorf("last epoch %d, want 4", st.LastEpoch)
			}
		})
	}
}

// A large file can stage many pieces, but still costs one full flush.
func TestLargeFileEpochSyncs(t *testing.T) {
	if runtime.GOOS != "darwin" {
		t.Skip("full flushes are used on macOS only")
	}
	days := largeDays()
	testLake := largeLake(t, days[0])
	testLake.storage = t.TempDir()
	testLake.ckpt = t.TempDir()
	var rounds roundCounter
	engine := serving(t, testLake.ckpt, []Pipeline{largePipeline(testLake, largeBound)}, rounds.count())
	mustUpdate(t, engine, "large", RunOptions{})
	testLake.drop(days[1]...)
	rounds.most.Store(0)
	before := storage.LocalSyncStats()
	update := mustUpdate(t, engine, "large", RunOptions{})
	cost := storage.LocalSyncStats().Sub(before)
	if update.Epochs != 1 || rounds.most.Load() < 2 {
		t.Fatalf("got %d epochs with at most %d pieces, want one epoch with several pieces", update.Epochs, rounds.most.Load())
	}
	if cost.FullSyncs != 1 {
		t.Fatalf("large epoch: %+v, want exactly one full sync", cost)
	}
}
