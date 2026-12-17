// Package membudget is the one memory limit of a node that runs many
// pipelines: the keyed state of their operators and the rows of their
// epochs, added up in one place.
//
// Without it each part looks after itself. Every source reads as if the
// node were its own, and a state budget belongs to one pipeline, so what a
// node holds grows with the number of pipelines and nobody adds it up.
//
// # Sizes are fixed, only waiting depends on load
//
// Divide works out two sizes from the limit and the number of pipelines:
// what one pipeline's state may hold, and what one epoch may hold. They do
// not depend on what else runs at the moment. The size of an epoch's hold
// decides how many pieces a large file is read in, and so how many data
// files it makes, and that must not change with the load (ADR-0012). What
// the load decides is when an epoch starts, which a Ledger says.
//
// # What keeps every pipeline moving
//
//   - An epoch takes all it will hold at once, before it reads, and waits
//     for nothing more while it holds it. So no two epochs can wait for
//     each other.
//   - Epochs are let in in the order they asked. A large one is not passed
//     over for ever by small ones.
//   - When no epoch is running the next one is let in, whatever the state
//     holds. So state that outgrows the limit makes pipelines take turns;
//     it never stops them.
//   - State never waits. It is held between epochs, for as long as the
//     pipeline lives, so waiting for another pipeline's could last for
//     ever. Each pipeline has a share of its own instead, and an epoch is
//     let in only with the room for its pipeline's state to grow to that
//     share. State grows in no other way, so what is held stays within the
//     limit as long as every state stays within its share.
//
// # What it is not
//
// A Ledger counts what it is told and allocates nothing, so it bounds the
// process only as well as its callers measure. It knows nothing of the
// garbage collector's headroom, of table maintenance or of the HTTP
// service. GOMEMLIMIT stays the way to ask the runtime itself to hold back,
// and that too is a target and not a cap on the resident set.
package membudget

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"time"
)

// MinEpoch is the least an epoch may be given. Below it a file is read in
// so many small pieces that opening and staging them is most of the work.
const MinEpoch = 8 << 20

// MinState is the least a pipeline's state may be given.
const MinState = 1 << 20

// Shares is how a limit is divided.
type Shares struct {
	// State is how much the keyed state of one pipeline may hold.
	State int64
	// Epoch is how much the rows of one epoch may hold, from the bytes
	// read to the commit.
	Epoch int64
}

// Divide divides a limit among pipelines of which at most atOnce run an
// epoch at the same time; 0 means all of them may.
//
// The shares are chosen so that two things fit in the limit: every
// pipeline's state with atOnce epochs, and every pipeline's state with one
// recompute, which builds a second state beside the one it replaces. When
// there are too many pipelines for an epoch each, an epoch gets MinEpoch
// and some of them wait. It is an error when even one epoch at a time
// does not fit.
func Divide(limit int64, pipelines, atOnce int) (Shares, error) {
	parts, states := divisors(pipelines, atOnce)
	even := limit / parts
	epoch := max(even, MinEpoch)
	state := min(even, (limit-epoch)/states)
	if state < MinState {
		return Shares{}, fmt.Errorf("a memory limit of %d bytes is too small for %d pipelines: they need at least %d",
			limit, pipelines, Least(pipelines, atOnce))
	}
	return Shares{State: state, Epoch: epoch}, nil
}

// divisors returns how many even parts the limit is cut into, and how many
// states have to fit beside one epoch: every pipeline's and the second one
// of a recompute.
func divisors(pipelines, atOnce int) (parts, states int64) {
	pipelines = max(pipelines, 1)
	if atOnce <= 0 || atOnce > pipelines {
		atOnce = pipelines
	}
	return int64(pipelines + max(atOnce, 2)), int64(pipelines + 1)
}

// Least is the smallest limit Divide accepts.
func Least(pipelines, atOnce int) int64 {
	parts, states := divisors(pipelines, atOnce)
	return max(MinEpoch+states*MinState, parts*MinState)
}

// A Ledger adds up what the pipelines of one node hold and lets their
// epochs in while there is room. Its methods may be called from several
// goroutines.
type Ledger struct {
	limit int64

	mutex   sync.Mutex
	state   int64
	epochs  int64
	running int
	queue   []*waiter
	peak    int64
	waits   int64
	waited  time.Duration
}

// waiter is an epoch that waits to be let in.
type waiter struct {
	bytes int64
	let   chan struct{} // closed when it is let in, with the mutex held
}

// New returns a ledger for a node whose pipelines may hold limit bytes.
func New(limit int64) *Ledger { return &Ledger{limit: limit} }

// Usage is what a ledger has counted.
type Usage struct {
	Limit int64
	// State and Epochs are what is held now, by the pipelines' keyed
	// state and by their running epochs: their rows, and the room for the
	// state they may add.
	State, Epochs int64
	// Running is how many epochs are let in now, and Waiting how many are
	// not.
	Running, Waiting int
	// Peak is the most that was ever held at once. It is above Limit when
	// state outgrew its share, or when one epoch needs more than there is.
	Peak int64
	// Waits is how many epochs had to wait, and Waited for how long in all.
	Waits  int64
	Waited time.Duration
}

// Held is the sum of what is held now.
func (usage Usage) Held() int64 { return usage.State + usage.Epochs }

// Over is how far what is held now is above the limit, 0 when it is not.
func (usage Usage) Over() int64 { return max(usage.Held()-usage.Limit, 0) }

// Usage returns what the ledger has counted so far.
func (ledger *Ledger) Usage() Usage {
	ledger.mutex.Lock()
	defer ledger.mutex.Unlock()
	return Usage{Limit: ledger.limit, State: ledger.state, Epochs: ledger.epochs,
		Running: ledger.running, Waiting: len(ledger.queue),
		Peak: ledger.peak, Waits: ledger.waits, Waited: ledger.waited}
}

// Account opens the account of a pipeline whose state has that share.
func (ledger *Ledger) Account(share int64) *Account { return &Account{ledger: ledger, share: share} }

// fits reports whether an epoch may be let in now. The caller holds the
// mutex.
func (ledger *Ledger) fits(bytes int64) bool {
	return ledger.running == 0 || ledger.state+ledger.epochs+bytes <= ledger.limit
}

// enter counts an epoch that is let in. The caller holds the mutex.
func (ledger *Ledger) enter(bytes int64) {
	ledger.epochs += bytes
	ledger.running++
	ledger.mark()
}

func (ledger *Ledger) mark() { ledger.peak = max(ledger.peak, ledger.state+ledger.epochs) }

// advance lets in every epoch at the head of the queue that now fits. The
// caller holds the mutex.
func (ledger *Ledger) advance() {
	for len(ledger.queue) > 0 && ledger.fits(ledger.queue[0].bytes) {
		next := ledger.queue[0]
		ledger.queue[0] = nil
		ledger.queue = ledger.queue[1:]
		ledger.enter(next.bytes)
		close(next.let)
	}
}

// An Account is what one pipeline holds. Its methods are called by the
// goroutine that runs the pipeline. A nil Account belongs to an engine
// without a limit: it lets everything in and counts nothing.
type Account struct {
	ledger *Ledger
	share  int64 // how much the state may grow to
	state  int64
	epoch  int64 // the rows of the epoch
	room   int64 // the part of the share the state does not hold yet, while inside
	inside bool
}

// Admit waits until the pipeline's epoch may hold that many bytes, and
// returns how long that took. An account that is let in already keeps what
// it has if that is enough; otherwise it gives it back first and asks for
// the larger amount as a new arrival, so it never waits while it holds
// something. The caller must then hold no rows.
//
// If ctx ends first the account holds nothing, and the error is the
// context's cause.
func (account *Account) Admit(ctx context.Context, bytes int64) (time.Duration, error) {
	if account == nil || (account.inside && bytes <= account.epoch) {
		return 0, nil
	}
	account.Release()
	if ctx.Err() != nil {
		return 0, context.Cause(ctx)
	}
	ledger := account.ledger
	room := max(account.share-account.state, 0)
	ledger.mutex.Lock()
	if len(ledger.queue) == 0 && ledger.fits(bytes+room) {
		ledger.enter(bytes + room)
		account.epoch, account.room, account.inside = bytes, room, true
		ledger.mutex.Unlock()
		return 0, nil
	}
	waiting := &waiter{bytes: bytes + room, let: make(chan struct{})}
	ledger.queue = append(ledger.queue, waiting)
	ledger.waits++
	ledger.mutex.Unlock()

	start := time.Now()
	var stopped error
	select {
	case <-waiting.let:
	case <-ctx.Done():
		stopped = context.Cause(ctx)
	}
	took := time.Since(start)
	ledger.mutex.Lock()
	defer ledger.mutex.Unlock()
	ledger.waited += took
	if stopped == nil {
		account.epoch, account.room, account.inside = bytes, room, true
		return took, nil
	}
	if place := slices.Index(ledger.queue, waiting); place >= 0 {
		ledger.queue = slices.Delete(ledger.queue, place, place+1)
	} else { // let in at the moment it gave up
		ledger.epochs -= waiting.bytes
		ledger.running--
	}
	ledger.advance() // the epochs behind it may fit
	return took, stopped
}

// Release gives back what the pipeline's epoch holds. It does nothing for
// an account that holds nothing, so it can be deferred.
func (account *Account) Release() {
	if account == nil || !account.inside {
		return
	}
	ledger := account.ledger
	ledger.mutex.Lock()
	defer ledger.mutex.Unlock()
	ledger.epochs -= account.epoch + account.room
	ledger.running--
	account.epoch, account.room, account.inside = 0, 0, false
	ledger.advance()
}

// SetState says how much the pipeline's keyed state holds now. It never
// waits, and it is not refused: the state is there already.
func (account *Account) SetState(bytes int64) {
	if account == nil {
		return
	}
	ledger := account.ledger
	ledger.mutex.Lock()
	defer ledger.mutex.Unlock()
	ledger.state += bytes - account.state
	account.state = bytes
	if account.inside {
		room := max(account.share-bytes, 0)
		ledger.epochs += room - account.room
		account.room = room
	}
	ledger.mark()
	ledger.advance()
}

// Close gives back everything the pipeline holds.
func (account *Account) Close() {
	account.Release()
	account.SetState(0)
}
