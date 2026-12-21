package dataflow

// The keys a sweep below a watermark visits.
//
// A sweep that looked at every key cost an epoch of 10,000 events on a
// table of 1M keys about 60% more CPU than the events themselves for
// plain SCD type 1, and a fifth to a half more for the other kinds,
// because every epoch moves the watermark (see plans/development/
// 2026-12-21-cdc-watermarks.md). So each stage with a watermark keeps a
// queue of the keys it will have something to let go of, each with the
// sequence the watermark must pass first (dueAt), and a sweep takes from
// it only the keys whose sequence the watermark has passed.
//
// The queue holds an entry for the sequence each key is due at now: a
// step or a sweep that changes when a key is due adds one. An entry whose
// sequence is no longer when its key is due (the key changed again, or
// went) is left in the queue, and dropped when it comes out. A restore
// builds the queue again from the keys it reads.

// dueKey is one entry of a sweepQueue: a key, and the sequence below the
// watermark at which it has something to let go.
type dueKey[K any] struct {
	seq int64
	key K
}

// sweepQueue is a min-heap of dueKeys by sequence.
type sweepQueue[K any] struct {
	items []dueKey[K]
}

// push adds key, due once the watermark passes seq.
func (queue *sweepQueue[K]) push(seq int64, key K) {
	queue.items = append(queue.items, dueKey[K]{seq: seq, key: key})
	child := len(queue.items) - 1
	for child > 0 {
		parent := (child - 1) / 2
		if queue.items[parent].seq <= queue.items[child].seq {
			break
		}
		queue.items[parent], queue.items[child] = queue.items[child], queue.items[parent]
		child = parent
	}
}

// popBelow takes out the entry with the smallest sequence, if that
// sequence is below floor.
func (queue *sweepQueue[K]) popBelow(floor int64) (dueKey[K], bool) {
	if len(queue.items) == 0 || queue.items[0].seq >= floor {
		return dueKey[K]{}, false
	}
	top := queue.items[0]
	last := len(queue.items) - 1
	queue.items[0] = queue.items[last]
	queue.items[last] = dueKey[K]{} // let go of the key
	queue.items = queue.items[:last]
	parent := 0
	for {
		least, left, right := parent, 2*parent+1, 2*parent+2
		if left < len(queue.items) && queue.items[left].seq < queue.items[least].seq {
			least = left
		}
		if right < len(queue.items) && queue.items[right].seq < queue.items[least].seq {
			least = right
		}
		if least == parent {
			break
		}
		queue.items[parent], queue.items[least] = queue.items[least], queue.items[parent]
		parent = least
	}
	if len(queue.items) == 0 {
		queue.items = nil // let go of the array, which a load may have made large
	}
	return top, true
}

// clear empties the queue.
func (queue *sweepQueue[K]) clear() { queue.items = nil }

// dueAt returns the sequence the watermark must pass before a sweep lets
// go of some of these events (see eventsBelow), and false when no
// watermark can make it let go of any. Without history that is the first
// event. With history it is the first event when that is a delete, else
// the second: the last event below the watermark is kept when it is not a
// delete.
func dueAt[T any](events []scd2Event[T], history bool) (int64, bool) {
	switch {
	case len(events) == 0:
		return 0, false
	case !history || events[0].Delete:
		return events[0].Seq, true
	case len(events) > 1:
		return events[1].Seq, true
	}
	return 0, false
}

// queueChange adds a key to the queue when the events of a step or a
// restore changed when it is due.
func queueChange[K, T any](queue *sweepQueue[K], key K, old, events []scd2Event[T], history bool) {
	seq, due := dueAt(events, history)
	if !due {
		return
	}
	if was, wasDue := dueAt(old, history); wasDue && was == seq {
		return
	}
	queue.push(seq, key)
}
