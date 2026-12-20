package schedule

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"time"

	"github.com/uhstray-io/stream/observe"
)

// slotQueue hands out the slots of a compute pool, or of the service
// (MaxConcurrentUpdates), to the updates that wait for one: the highest
// priority first, and in the order they started to wait within one
// priority. Its fields are guarded by Service.mu.
type slotQueue struct {
	pool    string // the pool; "" for the service's own limit
	limit   int
	inUse   int
	waiters []*slotWaiter // in the order they are served
	arrived uint64        // counts the waiters, for the order within a priority
}

// slotWaiter is one update that waits for a slot.
type slotWaiter struct {
	pipeline *pipe
	priority int
	order    uint64
	granted  chan struct{} // closed when the slot is the waiter's
	holds    bool          // the slot was handed over (with Service.mu held)
}

func newSlotQueue(pool string, limit int) *slotQueue {
	return &slotQueue{pool: pool, limit: limit}
}

// reason says why the waiter at position waits, as the dashboard shows
// it (with Service.mu held): "waiting for a slot in pool large (1 of 1
// in use)".
func (queue *slotQueue) reason(position int) string {
	where := "of the service"
	if queue.pool != "" {
		where = "in pool " + queue.pool
	}
	text := fmt.Sprintf("waiting for a slot %s (%d of %d in use", where, queue.inUse, queue.limit)
	if position > 0 {
		text += fmt.Sprintf(", %d waiting before it", position)
	}
	return text + ")"
}

// take gives a slot at once when one is free and nobody waits for one
// (with Service.mu held). Otherwise it queues a waiter and returns it.
func (queue *slotQueue) take(pipeline *pipe) *slotWaiter {
	if queue.inUse < queue.limit && len(queue.waiters) == 0 {
		queue.inUse++
		return nil
	}
	queue.arrived++
	waiter := &slotWaiter{pipeline: pipeline, priority: pipeline.policy.Priority, order: queue.arrived,
		granted: make(chan struct{})}
	at, _ := slices.BinarySearchFunc(queue.waiters, waiter, func(queued, target *slotWaiter) int {
		if queued.priority != target.priority {
			return target.priority - queued.priority // higher priority first
		}
		return cmp.Compare(queued.order, target.order)
	})
	queue.waiters = slices.Insert(queue.waiters, at, waiter)
	return waiter
}

// give hands the free slots to the first waiters (with Service.mu held).
func (queue *slotQueue) give() {
	for queue.inUse < queue.limit && len(queue.waiters) > 0 {
		next := queue.waiters[0]
		queue.waiters = queue.waiters[1:]
		queue.inUse++
		next.holds = true
		close(next.granted)
	}
}

// release gives a slot back (with Service.mu held).
func (queue *slotQueue) release() {
	queue.inUse--
	queue.give()
}

// leave takes a waiter out of the queue that no longer wants its slot
// (with Service.mu held). A slot already handed over goes back.
func (queue *slotQueue) leave(waiter *slotWaiter) {
	if waiter.holds {
		queue.release()
		return
	}
	queue.waiters = slices.DeleteFunc(queue.waiters, func(queued *slotWaiter) bool { return queued == waiter })
}

// waitSlot takes a slot of queue for the update, or reports false when the
// update or the service stopped first; the caller then ends the update.
// While it waits, the pipeline is queued with the reason.
func (service *Service) waitSlot(ctx, update context.Context, target *pipe, queue *slotQueue) bool {
	service.mu.Lock()
	waiter := queue.take(target)
	if waiter == nil {
		service.slotsChanged(queue)
		service.mu.Unlock()
		return true
	}
	target.queued = &observe.Queued{Since: time.Now().UTC(), Pool: queue.pool}
	service.setState(target, observe.PipelineQueued)
	service.slotsChanged(queue)
	service.mu.Unlock()
	select {
	case <-waiter.granted:
		service.mu.Lock()
		service.slotsChanged(queue)
		service.mu.Unlock()
		return true
	case <-update.Done():
		service.leaveSlot(target, queue, waiter)
		service.rec.Cancel(target.name, observe.UpdateCanceled, "canceled before it started")
		return false
	case <-ctx.Done():
		service.leaveSlot(target, queue, waiter)
		service.rec.Cancel(target.name, observe.UpdateCanceled, "the service stopped")
		return false
	}
}

// leaveSlot ends the wait of an update that will not run.
func (service *Service) leaveSlot(target *pipe, queue *slotQueue, waiter *slotWaiter) {
	service.mu.Lock()
	queue.leave(waiter)
	target.cancel = nil
	service.slotsChanged(queue)
	service.mu.Unlock()
}

// releaseSlot gives back a slot that waitSlot took.
func (service *Service) releaseSlot(queue *slotQueue) {
	service.mu.Lock()
	queue.release()
	service.slotsChanged(queue)
	service.mu.Unlock()
}

// slotsChanged brings the queued reason of every waiter up to date, and
// the slot gauges of the pool (with Service.mu held). The service's own
// limit has no pool and no series.
func (service *Service) slotsChanged(queue *slotQueue) {
	for position, waiter := range queue.waiters {
		queued := waiter.pipeline.queued
		if queued == nil || queued.Pool != queue.pool {
			continue
		}
		if reason := queue.reason(position); queued.Reason != reason {
			next := *queued
			next.Reason = reason
			waiter.pipeline.queued = &next
			service.publish(waiter.pipeline)
		}
	}
	if service.met == nil || queue.pool == "" {
		return
	}
	service.met.PoolQueued.With(queue.pool).Set(float64(len(queue.waiters)))
}

// setPoolInUse sets the gauge of the running updates of a pool (with
// Service.mu held).
func (service *Service) setPoolInUse(pool string) {
	if service.met != nil {
		service.met.PoolSlotsInUse.With(pool).Set(float64(service.poolRunning[pool]))
	}
}
