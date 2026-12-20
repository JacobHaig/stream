package engine

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

// replayed reports whether the pipeline's last start found an epoch that
// was planned and not committed, and replayed it.
func replayed(t *testing.T, ckpt, pipeline string) bool {
	t.Helper()
	events, err := ReadEvents(t.Context(), ckpt, pipeline)
	if err != nil {
		t.Fatal(err)
	}
	return slices.ContainsFunc(events, func(event Event) bool {
		return event.Type == EventRecovered && strings.Contains(event.Message, "replaying")
	})
}

// TestDrainFinishesTheEpoch: a drain that comes in the middle of an epoch
// lets the epoch finish and commit, starts no other although more data is
// there, and Run returns nil. The next run has nothing to replay.
func TestDrainFinishesTheEpoch(t *testing.T) {
	for _, point := range []hookPoint{hookAfterOffsets, hookAfterExec, hookAfterTables, hookAfterState} {
		t.Run(string(point), func(t *testing.T) {
			tables, ckpt := memURL("sales"), memURL("ckpt")
			inputs := newSalesInputs()
			customers := customerBatch()
			inputs.customers.Insert(customers...)
			orders := orderBatch(0, 25)
			inputs.orders.Insert(orders...)
			var engine *Engine
			drainAt := withHook(func(_ string, reached hookPoint, epoch uint64) error {
				if reached == point && epoch == 1 {
					// More data comes while the epoch runs: without the
					// drain the run would plan a second epoch for it.
					more := orderBatch(25, 25)
					orders = append(orders, more...)
					inputs.orders.Insert(more...)
					engine.Drain()
				}
				return nil
			})
			engine = New(testOpts(ckpt, drainAt)...)
			if err := engine.Add(salesPipeline(tables, inputs, nil), Triggered()); err != nil {
				t.Fatal(err)
			}
			if err := engine.Run(t.Context()); err != nil {
				t.Fatalf("a drained run: %v, want nil", err)
			}
			status := statusOf(t, engine, "sales")
			if status.State != StateStopped || status.LastEpoch != 1 {
				t.Errorf("after the drain: state %s, epoch %d; want stopped at epoch 1", status.State, status.LastEpoch)
			}
			if checkpoint, err := ReadCheckpoint(t.Context(), ckpt, "sales"); err != nil || checkpoint.Epoch != 1 {
				t.Errorf("checkpoint %+v, %v; want epoch 1 committed", checkpoint, err)
			}

			again := New(testOpts(ckpt)...)
			if err := again.Add(salesPipeline(tables, inputs, nil), Triggered()); err != nil {
				t.Fatal(err)
			}
			if err := again.Run(t.Context()); err != nil {
				t.Fatal(err)
			}
			if replayed(t, ckpt, "sales") {
				t.Error("the run after a drain replayed an epoch")
			}
			checkSales(t, tables, orders, customers)
			if status := statusOf(t, again, "sales"); status.LastEpoch != 2 {
				t.Errorf("last epoch %d, want 2", status.LastEpoch)
			}
		})
	}
}

// TestDrainStopsAContinuousRun: a drain stops a Continuous pipeline that
// waits for its next poll at once, and Run returns nil.
func TestDrainStopsAContinuousRun(t *testing.T) {
	tables, ckpt := memURL("sales"), memURL("ckpt")
	inputs := newSalesInputs()
	inputs.customers.Insert(customerBatch()...)
	inputs.orders.Insert(orderBatch(0, 10)...)
	engine := New(testOpts(ckpt)...)
	if err := engine.Add(salesPipeline(tables, inputs, nil), Continuous(time.Hour)); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- engine.Run(t.Context()) }()
	deadline := time.Now().Add(30 * time.Second)
	for statusOf(t, engine, "sales").State != StateIdle {
		if time.Now().After(deadline) {
			t.Fatal("the pipeline never became idle")
		}
		time.Sleep(5 * time.Millisecond)
	}
	engine.Drain()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("a drained run: %v, want nil", err)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("Run did not return after the drain")
	}
	if status := statusOf(t, engine, "sales"); status.State != StateStopped || status.LastEpoch != 1 {
		t.Errorf("state %s, epoch %d; want stopped at epoch 1", status.State, status.LastEpoch)
	}
}

// TestDrainBeforeRun: a drained engine stops before its first epoch.
func TestDrainBeforeRun(t *testing.T) {
	tables, ckpt := memURL("sales"), memURL("ckpt")
	inputs := newSalesInputs()
	inputs.orders.Insert(orderBatch(0, 10)...)
	engine := New(testOpts(ckpt)...)
	if err := engine.Add(salesPipeline(tables, inputs, nil), Triggered()); err != nil {
		t.Fatal(err)
	}
	engine.Drain()
	engine.Drain() // twice is fine
	if err := engine.Run(t.Context()); err != nil {
		t.Fatal(err)
	}
	if status := statusOf(t, engine, "sales"); status.State != StateStopped || status.LastEpoch != 0 {
		t.Errorf("state %s, epoch %d; want stopped before epoch 1", status.State, status.LastEpoch)
	}
}

// TestStopLetsTheEpochFinish: Stop of an engine that runs updates lets the
// epoch in progress finish and commit, so the next start has nothing to
// replay. The update returns ErrStopped.
func TestStopLetsTheEpochFinish(t *testing.T) {
	tables, ckpt := memURL("sales"), memURL("ckpt")
	inputs := newSalesInputs()
	customers := customerBatch()
	inputs.customers.Insert(customers...)
	orders := orderBatch(0, 25)
	inputs.orders.Insert(orders...)
	inEpoch, stopping := make(chan struct{}), make(chan struct{})
	var once sync.Once
	slow := withHook(func(_ string, reached hookPoint, epoch uint64) error {
		if reached == hookAfterExec && epoch == 1 {
			once.Do(func() { close(inEpoch) })
			<-stopping
			time.Sleep(20 * time.Millisecond) // Stop has drained by now
			more := orderBatch(25, 25)
			orders = append(orders, more...)
			inputs.orders.Insert(more...)
		}
		return nil
	})
	engine := New(testOpts(ckpt, slow)...)
	if err := engine.Add(salesPipeline(tables, inputs, nil), Triggered()); err != nil {
		t.Fatal(err)
	}
	updated := make(chan error, 1)
	go func() {
		_, err := engine.RunPipeline(context.Background(), "sales", RunOptions{})
		updated <- err
	}()
	<-inEpoch
	stopped := make(chan error, 1)
	go func() { stopped <- engine.Stop(t.Context()) }()
	close(stopping)
	if err := <-stopped; err != nil {
		t.Fatalf("Stop: %v", err)
	}
	if err := <-updated; !errors.Is(err, ErrStopped) {
		t.Errorf("the update: %v, want ErrStopped", err)
	}
	if checkpoint, err := ReadCheckpoint(t.Context(), ckpt, "sales"); err != nil || checkpoint.Epoch != 1 {
		t.Fatalf("checkpoint %+v, %v; want epoch 1 committed", checkpoint, err)
	}

	again := New(testOpts(ckpt)...)
	if err := again.Add(salesPipeline(tables, inputs, nil), Triggered()); err != nil {
		t.Fatal(err)
	}
	if _, err := again.RunPipeline(t.Context(), "sales", RunOptions{}); err != nil {
		t.Fatal(err)
	}
	defer again.Stop(t.Context())
	if replayed(t, ckpt, "sales") {
		t.Error("the start after Stop replayed an epoch")
	}
	checkSales(t, tables, orders, customers)
}
