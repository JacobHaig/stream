package swarm

import (
	"cmp"
	"errors"
	"time"
)

var (
	// ErrStale is returned (wrapped) for a result that came too late: its
	// epoch has been started again or is not open, or its slot has been
	// granted again. The worker must throw the result away.
	ErrStale = errors.New("swarm: stale result")
	// ErrUnsettled is returned (wrapped) by Begin while a slot of the
	// pipeline has no owner or is on its way to another one.
	ErrUnsettled = errors.New("swarm: slots are not settled")
	// ErrDeposed is returned (wrapped) by a Coordinator that no longer
	// leads: its time ran out, or it could not save a decision.
	ErrDeposed = errors.New("swarm: this coordinator no longer leads")
)

// WorkerID names one run of a worker process. A process that restarts must
// take a new ID: under its old one it would be handed the slots of its
// earlier run, which may still be alive.
type WorkerID string

// Slot is one of the parts a pipeline is divided into, and the unit that is
// assigned to a worker.
type Slot struct {
	Pipeline string `json:"pipeline"`
	Number   int    `json:"slot"`
}

func compareSlots(left, right Slot) int {
	return cmp.Or(cmp.Compare(left.Pipeline, right.Pipeline), cmp.Compare(left.Number, right.Number))
}

// Token tells one grant of a slot from every other grant, of any slot. It
// is the fence: a result counts only if it carries the slot's current token.
type Token struct {
	// Term is the term of the coordinator that made the grant.
	Term uint64 `json:"term"`
	// Grant counts the grants. It goes on counting from term to term.
	Grant uint64 `json:"grant"`
}

// Grant is a worker's hold on a slot.
type Grant struct {
	Slot  Slot  `json:"slot"`
	Token Token `json:"token"`
	// Stop asks the worker to finish what it is doing with the slot and
	// release it.
	Stop bool `json:"stop,omitempty"`
}

// Heartbeat is what a worker sends, at least a few times in every TTL. The
// first one is how it joins.
type Heartbeat struct {
	Worker WorkerID `json:"worker"`
	// Number counts the worker's heartbeats. The reply repeats it.
	Number uint64 `json:"number"`
	// Leaving asks for the worker's slots to be moved away.
	Leaving bool `json:"leaving,omitempty"`
	// Released are the grants the worker has given up and will not use
	// again.
	Released []Token `json:"released,omitempty"`
}

// Version is a number that also orders what different coordinators say.
type Version struct {
	Term   uint64 `json:"term"`
	Number uint64 `json:"number"`
}

func (version Version) before(other Version) bool {
	return cmp.Or(cmp.Compare(version.Term, other.Term), cmp.Compare(version.Number, other.Number)) < 0
}

// Reply answers a heartbeat with everything the worker may hold. It is the
// whole list and not a change to it, so a lost reply costs nothing.
type Reply struct {
	Beat    uint64        `json:"beat"`
	Version Version       `json:"version"`
	TTL     time.Duration `json:"ttl"`
	Grants  []Grant       `json:"grants,omitempty"`
}

// Work is one slot's part of an open epoch, for the worker that holds it.
type Work struct {
	Slot  Slot   `json:"slot"`
	Epoch uint64 `json:"epoch"`
	// Attempt orders the runs of one epoch, also from term to term. Rows
	// that slots send each other belong to one attempt.
	Attempt Version `json:"attempt"`
	Token   Token   `json:"token"`
	// Owners holds the worker of every slot of the pipeline, by number: who
	// runs this one, and where the rows for the others go. It is the same
	// for a whole attempt.
	Owners []WorkerID `json:"owners"`
}

// Report is a worker's result for one slot of an epoch. What it names must
// be durable before it is sent.
type Report struct {
	Slot    Slot    `json:"slot"`
	Epoch   uint64  `json:"epoch"`
	Attempt Version `json:"attempt"`
	Token   Token   `json:"token"`
	// Result is for whoever commits the epoch, such as the list of data
	// files. This package does not look into it.
	Result []byte `json:"result,omitempty"`
}

func compareTokens(left, right Token) int {
	return cmp.Or(cmp.Compare(left.Term, right.Term), cmp.Compare(left.Grant, right.Grant))
}
