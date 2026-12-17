package membudget

import (
	"context"
	"errors"
	"math/rand/v2"
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

const mib = 1 << 20

func admit(t *testing.T, account *Account, bytes int64) {
	t.Helper()
	if _, err := account.Admit(t.Context(), bytes); err != nil {
		t.Fatalf("admit %d: %v", bytes, err)
	}
}

// The shares must fit the limit in the two worst cases they promise: every
// epoch that may run at once, and one recompute, with every state full.
func TestDivideFitsTheLimit(t *testing.T) {
	for _, limit := range []int64{16 * mib, 64 * mib, 256 * mib, 768 * mib, 16 << 30} {
		for _, pipelines := range []int{1, 2, 3, 8, 50} {
			for _, atOnce := range []int{0, 1, 2, 8} {
				shares, err := Divide(limit, pipelines, atOnce)
				if err != nil {
					if limit >= Least(pipelines, atOnce) {
						t.Errorf("%d bytes for %d pipelines: %v, but %d should be enough", limit, pipelines, err, Least(pipelines, atOnce))
					}
					continue
				}
				if limit < Least(pipelines, atOnce) {
					t.Errorf("%d bytes for %d pipelines is accepted, under the least of %d", limit, pipelines, Least(pipelines, atOnce))
				}
				states := int64(pipelines) * shares.State
				if recompute := states + shares.State + shares.Epoch; recompute > limit {
					t.Errorf("%d bytes, %d pipelines: a recompute needs %d", limit, pipelines, recompute)
				}
				running := pipelines
				if atOnce > 0 {
					running = min(atOnce, pipelines)
				}
				if all := states + int64(running)*shares.Epoch; all > limit && shares.Epoch > MinEpoch {
					t.Errorf("%d bytes, %d pipelines, %d at once: they need %d", limit, pipelines, running, all)
				}
			}
		}
	}
}

func TestDivideRefusesALimitThatIsTooSmall(t *testing.T) {
	for _, pipelines := range []int{1, 3, 20} {
		if _, err := Divide(Least(pipelines, 0)-1, pipelines, 0); err == nil {
			t.Errorf("%d pipelines: a limit under the least is accepted", pipelines)
		}
		if _, err := Divide(Least(pipelines, 0), pipelines, 0); err != nil {
			t.Errorf("%d pipelines: the least is refused: %v", pipelines, err)
		}
	}
}

func TestEpochsWaitForStateAndForEachOther(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ledger := New(100)
		first, second := ledger.Account(0), ledger.Account(0)
		first.SetState(30)
		second.SetState(20)
		admit(t, first, 40)

		let := make(chan time.Duration, 1)
		go func() {
			waited, err := second.Admit(t.Context(), 20)
			if err != nil {
				t.Error(err)
			}
			let <- waited
		}()
		synctest.Wait()
		if usage := ledger.Usage(); usage.Waiting != 1 || usage.Held() != 90 {
			t.Fatalf("after the second asked for more than is left: %+v", usage)
		}
		time.Sleep(time.Second)
		first.SetState(20) // the state shrank: there is room now, with the first still running
		if waited := <-let; waited != time.Second {
			t.Errorf("waited %v, want 1s", waited)
		}
		usage := ledger.Usage()
		if usage.Running != 2 || usage.Held() != 100 || usage.Peak != 100 || usage.Waits != 1 || usage.Waited != time.Second {
			t.Errorf("with both let in: %+v", usage)
		}
		first.Close()
		second.Close()
		if usage := ledger.Usage(); usage.Held() != 0 || usage.Running != 0 {
			t.Errorf("after both closed: %+v", usage)
		}
	})
}

// State that outgrows the whole limit must not stop anything: the epochs
// take turns.
func TestStateOverTheLimitNeverStopsTheEpochs(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ledger := New(100)
		greedy := ledger.Account(0)
		greedy.SetState(1000)
		var group sync.WaitGroup
		var mutex sync.Mutex
		inside, done := 0, 0
		for range 5 {
			account := ledger.Account(0)
			group.Go(func() {
				for range 3 {
					if _, err := account.Admit(t.Context(), 10); err != nil {
						t.Error(err)
						return
					}
					mutex.Lock()
					inside++
					if inside > 1 {
						t.Error("two epochs run at once over the limit")
					}
					mutex.Unlock()
					time.Sleep(time.Millisecond)
					mutex.Lock()
					inside--
					done++
					mutex.Unlock()
					account.Release()
				}
			})
		}
		group.Wait()
		if done != 15 {
			t.Errorf("%d epochs ran, want 15", done)
		}
		if usage := ledger.Usage(); usage.Over() != 900 || usage.Peak != 1010 {
			t.Errorf("the ledger hides what is held over the limit: %+v", usage)
		}
	})
}

// A large epoch at the head of the queue is served before the small ones
// that came after it, though they would fit.
func TestLargeEpochIsNotPassedOver(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ledger := New(100)
		running := ledger.Account(0)
		admit(t, running, 50)
		var mutex sync.Mutex
		var order []int64
		var group sync.WaitGroup
		for _, bytes := range []int64{95, 10, 20} {
			account := ledger.Account(0)
			group.Go(func() {
				if _, err := account.Admit(t.Context(), bytes); err != nil {
					t.Error(err)
				}
				mutex.Lock()
				order = append(order, bytes)
				mutex.Unlock()
				time.Sleep(time.Second)
				account.Release()
			})
			synctest.Wait()
		}
		if usage := ledger.Usage(); usage.Running != 1 || usage.Waiting != 3 {
			t.Fatalf("a small epoch passed the large one: %+v", usage)
		}
		running.Release()
		group.Wait()
		if order[0] != 95 {
			t.Errorf("let in in the order %v, want the 95 first", order)
		}
	})
}

// An epoch larger than the limit runs alone. Asking for more while inside
// gives back first, so two accounts that both want more cannot block each
// other.
func TestAskingForMoreNeverDeadlocks(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ledger := New(100)
		var group sync.WaitGroup
		for range 2 {
			account := ledger.Account(0)
			admit(t, account, 50)
			group.Go(func() {
				defer account.Close()
				if _, err := account.Admit(t.Context(), 150); err != nil {
					t.Error(err)
				}
				if usage := ledger.Usage(); usage.Running != 1 {
					t.Errorf("an epoch over the limit does not run alone: %+v", usage)
				}
				time.Sleep(time.Millisecond)
			})
		}
		group.Wait()
		if usage := ledger.Usage(); usage.Held() != 0 || usage.Running != 0 || usage.Peak != 150 {
			t.Errorf("after both: %+v", usage)
		}
	})
}

func TestAdmitAgainKeepsWhatIsEnough(t *testing.T) {
	ledger := New(100)
	account := ledger.Account(0)
	admit(t, account, 60)
	admit(t, account, 60)
	admit(t, account, 10)
	if usage := ledger.Usage(); usage.Epochs != 60 || usage.Running != 1 {
		t.Errorf("after asking three times: %+v", usage)
	}
	account.Release()
	account.Release()
	if usage := ledger.Usage(); usage.Epochs != 0 || usage.Running != 0 {
		t.Errorf("after two releases: %+v", usage)
	}
}

// A stopped waiter leaves the queue, holds nothing, and lets the ones
// behind it through.
func TestStoppedWaiterLeavesTheQueue(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ledger := New(100)
		running := ledger.Account(0)
		admit(t, running, 50)
		gone := errors.New("the pipeline was stopped")
		ctx, cancel := context.WithCancelCause(t.Context())
		refused := make(chan error, 1)
		large := ledger.Account(0)
		go func() {
			_, err := large.Admit(ctx, 90)
			refused <- err
		}()
		synctest.Wait()
		small := ledger.Account(0)
		let := make(chan struct{})
		go func() {
			admit(t, small, 50)
			close(let)
		}()
		synctest.Wait()
		cancel(gone)
		if err := <-refused; !errors.Is(err, gone) {
			t.Errorf("the stopped waiter got %v, want its cause", err)
		}
		<-let
		large.Release() // holds nothing
		if usage := ledger.Usage(); usage.Epochs != 100 || usage.Running != 2 || usage.Waiting != 0 {
			t.Errorf("after the stop: %+v", usage)
		}
		if _, err := large.Admit(ctx, 1); !errors.Is(err, gone) {
			t.Errorf("a stopped context is let in: %v", err)
		}
	})
}

func TestNilAccountCountsNothing(t *testing.T) {
	var account *Account
	if waited, err := account.Admit(t.Context(), 1<<40); waited != 0 || err != nil {
		t.Errorf("a nil account: waited %v, %v", waited, err)
	}
	account.SetState(1)
	account.Release()
	account.Close()
}

// Many pipelines with random needs, some of them stopped while they wait:
// with every state within its share, what is held never passes the limit.
// Everyone finishes, and nothing is left over.
func TestRandomPipelines(t *testing.T) {
	const pipelines, share, limit = 12, 50, 1000
	ledger := New(limit)
	var group sync.WaitGroup
	for seed := range uint64(pipelines) {
		group.Go(func() {
			random := rand.New(rand.NewPCG(seed, 99))
			account := ledger.Account(share)
			defer account.Close()
			for range 300 {
				ctx, cancel := context.WithCancel(t.Context())
				if random.IntN(4) == 0 {
					go cancel()
				}
				_, err := account.Admit(ctx, 1+random.Int64N(400))
				cancel()
				if err == nil {
					account.SetState(random.Int64N(share + 1))
					account.Release()
				}
			}
		})
	}
	group.Wait()
	usage := ledger.Usage()
	if usage.Held() != 0 || usage.Running != 0 || usage.Waiting != 0 {
		t.Errorf("after everyone closed: %+v", usage)
	}
	if usage.Waits == 0 {
		t.Error("nobody ever waited, so the test shows nothing")
	}
	if usage.Peak > limit {
		t.Errorf("held %d at the most, over the limit of %d", usage.Peak, limit)
	}
}

// An epoch is let in with the room for its state to grow to its share, so
// two pipelines that both start empty do not pass the limit later.
func TestEpochHasRoomForItsState(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ledger := New(100)
		first, second := ledger.Account(30), ledger.Account(30)
		admit(t, first, 40)
		let := make(chan struct{})
		go func() {
			admit(t, second, 20)
			close(let)
		}()
		synctest.Wait()
		if usage := ledger.Usage(); usage.Waiting != 1 || usage.Epochs != 70 {
			t.Fatalf("beside an empty state that may grow: %+v", usage)
		}
		first.SetState(25)
		if usage := ledger.Usage(); usage.State != 25 || usage.Epochs != 45 || usage.Waiting != 1 {
			t.Errorf("as it grows within its share: %+v", usage)
		}
		first.SetState(45)
		if usage := ledger.Usage(); usage.State != 45 || usage.Epochs != 40 {
			t.Errorf("past its share: %+v", usage)
		}
		first.SetState(10)
		first.Release()
		<-let
		if usage := ledger.Usage(); usage.State != 10 || usage.Epochs != 50 || usage.Peak != 85 {
			t.Errorf("with the second let in: %+v", usage)
		}
	})
}
