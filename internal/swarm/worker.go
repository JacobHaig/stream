package swarm

import (
	"maps"
	"slices"
	"time"
)

// maxUnanswered is how many heartbeats a worker remembers sending. A reply
// to an older one is ignored.
const maxUnanswered = 16

// Worker is a worker's side of the swarm: what it holds, and until when. It
// is not safe for concurrent use.
type Worker struct {
	name     WorkerID
	beat     uint64
	sent     map[uint64]time.Time // unanswered heartbeats
	version  Version              // of the last reply taken
	renewed  time.Time            // when the last answered heartbeat was sent
	ttl      time.Duration
	grants   map[Slot]Grant
	released map[Token]bool // given up, and not yet known to the coordinator
	leaving  bool
}

// NewWorker returns a worker that holds nothing.
func NewWorker(name WorkerID) *Worker {
	return &Worker{name: name, sent: map[uint64]time.Time{}, grants: map[Slot]Grant{}, released: map[Token]bool{}}
}

// Heartbeat returns the next heartbeat. Send it at once: the lease it earns
// counts from now.
func (worker *Worker) Heartbeat(now time.Time) Heartbeat {
	worker.beat++
	worker.sent[worker.beat] = now
	if worker.beat > maxUnanswered {
		delete(worker.sent, worker.beat-maxUnanswered)
	}
	released := slices.SortedFunc(maps.Keys(worker.released), compareTokens)
	return Heartbeat{Worker: worker.name, Number: worker.beat, Leaving: worker.leaving, Released: released}
}

// Receive takes the reply to a heartbeat. It returns false for a reply it
// ignores: one that arrives twice, after the reply to a later heartbeat,
// from a coordinator that has been replaced, or too late to be of use.
func (worker *Worker) Receive(now time.Time, reply Reply) bool {
	sentAt, waiting := worker.sent[reply.Beat]
	if !waiting || reply.Version.before(worker.version) || elapsed(sentAt, now) >= reply.TTL {
		return false
	}
	for number := range worker.sent {
		if number <= reply.Beat {
			delete(worker.sent, number)
		}
	}
	worker.version, worker.renewed, worker.ttl = reply.Version, sentAt, reply.TTL
	clear(worker.grants)
	listed := map[Token]bool{}
	for _, grant := range reply.Grants {
		listed[grant.Token] = true
		// The coordinator may not have heard yet that this one was given up.
		if !worker.released[grant.Token] {
			worker.grants[grant.Slot] = grant
		}
	}
	maps.DeleteFunc(worker.released, func(token Token, _ bool) bool { return !listed[token] })
	return true
}

// Holds returns the token of a slot if the worker holds the slot now. Ask
// again before each step of the work. A worker can stall right after asking,
// so the answer guards nothing by itself: the token in the Report does.
func (worker *Worker) Holds(now time.Time, slot Slot) (Token, bool) {
	grant, granted := worker.grants[slot]
	if !granted || !worker.leased(now) {
		return Token{}, false
	}
	return grant.Token, true
}

// Grants returns what the worker holds now, in order.
func (worker *Worker) Grants(now time.Time) []Grant {
	if !worker.leased(now) {
		return nil
	}
	return slices.SortedFunc(maps.Values(worker.grants), func(left, right Grant) int {
		return compareSlots(left.Slot, right.Slot)
	})
}

// Release gives a slot up. Call it for a grant that says Stop, once nothing
// works on the slot any more. The next heartbeats tell the coordinator.
func (worker *Worker) Release(slot Slot) {
	if grant, granted := worker.grants[slot]; granted {
		worker.released[grant.Token] = true
		delete(worker.grants, slot)
	}
}

// Leave asks, from the next heartbeat on, for the worker's slots to be moved
// away. Go on sending heartbeats until Grants is empty.
func (worker *Worker) Leave() { worker.leaving = true }

func (worker *Worker) leased(now time.Time) bool {
	return !worker.renewed.IsZero() && elapsed(worker.renewed, now) < worker.ttl
}

// elapsed is the time since start by whichever clock says it was longer. The
// monotonic clock stands still while some machines sleep, and the wall clock
// can be set back.
func elapsed(start, now time.Time) time.Duration {
	return max(now.Sub(start), now.Round(0).Sub(start.Round(0)))
}
