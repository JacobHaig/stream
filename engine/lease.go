package engine

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/uhstray-io/stream/storage"
)

// ErrCheckpointsInUse is returned (wrapped) by Run and RunPipeline when
// another engine holds the checkpoint location, and when an engine loses
// its hold on it. Two engines that write one pipeline's checkpoints would
// each plan and commit epochs the other does not know about.
var ErrCheckpointsInUse = errors.New("engine: the checkpoint location is in use by another engine")

// The checkpoint lease (ADR-0024). An engine that runs holds a lease on
// its checkpoint location: <checkpoints>/_lease/<generation>.json. Each
// hold is a new generation, created with PutIfAbsent, so of two engines
// that start at once exactly one gets it. Only the holder of a generation
// rewrites it, to push its expiry on. An engine may take the next
// generation only when the latest one has lapsed: released, expired, left
// by a hold of this very process that has ended, or left by a process of
// this machine that no longer runs (ADR-0040).
const (
	leaseDir = "_lease/"

	// defaultLeaseTTL is how long a hold lasts without a renewal. A
	// crashed engine keeps the location for this long, plus the clock
	// allowance.
	defaultLeaseTTL = 30 * time.Second
)

// leaseRecord is the content of a generation of the lease.
type leaseRecord struct {
	// Owner names the holder for people: its host and process id.
	Owner string `json:"owner"`
	// Process is a random id of the holding process, and ID one of the
	// hold. Within one process they tell a live hold from one whose
	// engine has ended without letting go.
	Process string `json:"process"`
	Hold    string `json:"hold"`
	// Expires is when the hold lapses, by the holder's clock. It is zero
	// once the holder has let go.
	Expires time.Time `json:"expires"`
	// Machine names the holder's machine, this boot of it and its process
	// id space; PID is the holder's process id in that space. An engine
	// on the same machine whose check finds no process with that id may
	// take the hold at once. Machine is empty when the holder could not
	// name its machine, and then only the expiry ends the hold.
	Machine string `json:"machine,omitempty"`
	PID     int    `json:"pid,omitempty"`
	// Started is when the holder's process started, in nanoseconds since
	// the Unix epoch, on systems that give a freed process id to a new
	// process soon (Windows). A process with the holder's id and another
	// start time is not the holder. It is 0 on other systems.
	Started int64 `json:"started,omitempty"`
}

// thisProcess identifies this process in the lease records it writes.
var thisProcess = randomID()

// thisMachine names this machine for the lease records: its host name,
// this boot of it, and on Linux the PID namespace. Two machines with one
// host name differ in their boots, and a reboot ends every process of the
// boot before it. On Windows it is the host name and the machine GUID,
// and the start time in the record stands in for the boot. It is empty
// when a part cannot be read.
var thisMachine = sync.OnceValue(func() string {
	host, err := os.Hostname()
	system := systemIdentity()
	if err != nil || host == "" || system == "" {
		return ""
	}
	return host + " " + system
})

// heldHere holds the IDs of the holds this process has now. A record that
// names this process and an ID not in it was left by an engine of this
// process that has stopped: it is free at once.
var heldHere sync.Map

// clockAllowance is how far apart the clocks of two engines may be. An
// engine takes over a lapsed hold only this long after its expiry.
func clockAllowance(ttl time.Duration) time.Duration { return ttl / 6 }

// lease is a hold on a checkpoint location.
type lease struct {
	bucket     storage.Bucket // the checkpoint location
	location   string         // its URL, for messages
	ttl        time.Duration
	generation uint64
	record     leaseRecord
	// confirmed is when the last renewal that is known to have landed
	// began. The holder lets go of the location by itself once it is a
	// TTL old, before any other engine may take it.
	confirmed time.Time

	stop        chan struct{}
	done        chan struct{} // closed when the renewals end; nil before keep
	lostMu      sync.Mutex    // guards lost and confirmed; never held during a storage call
	lost        error
	releaseOnce sync.Once
}

// acquireLease takes the lease on bucket for the process named process
// (thisProcess outside tests), or returns an error wrapping
// ErrCheckpointsInUse that names the holder.
func acquireLease(ctx context.Context, bucket storage.Bucket, location string, ttl time.Duration, process string) (*lease, error) {
	host, _ := os.Hostname()
	for attempt := 0; ; attempt++ {
		latest, record, found, err := readLatestLease(ctx, bucket)
		if errors.Is(err, storage.ErrNotExist) && attempt < 8 {
			continue // a newer claim removed it while we read it
		}
		if err != nil {
			return nil, fmt.Errorf("engine: read the checkpoint lease: %w", err)
		}
		now := time.Now()
		if found && !leaseLapsed(record, now, ttl) {
			return nil, fmt.Errorf("%w: %s is held by %s until %s (%s); if that engine has stopped, the hold lapses then",
				ErrCheckpointsInUse, location, record.Owner, record.Expires.Add(clockAllowance(ttl)).Format(time.RFC3339), leaseKey(latest))
		}
		hold := &lease{bucket: bucket, location: location, ttl: ttl, generation: latest + 1, confirmed: now,
			record: leaseRecord{Owner: fmt.Sprintf("%s pid %d", host, os.Getpid()), Process: process, Hold: randomID(),
				Expires: now.Add(ttl), Machine: thisMachine(), PID: os.Getpid(), Started: processStart()}}
		// Registered before it is written, so that another engine of this
		// process that reads the record sees a live hold.
		heldHere.Store(hold.record.Hold, true)
		err = writeLease(ctx, bucket.PutIfAbsent, hold.generation, hold.record)
		if errors.Is(err, storage.ErrExists) {
			// Another engine took this generation. The next round reads
			// its record and refuses, unless it is ours: a backend that
			// retried our write may report ErrExists for it.
			if _, stored, _, readErr := readLease(ctx, bucket, hold.generation); readErr == nil && stored.Hold == hold.record.Hold {
				err = nil
			} else {
				heldHere.Delete(hold.record.Hold)
				continue
			}
		}
		if err != nil {
			heldHere.Delete(hold.record.Hold)
			return nil, fmt.Errorf("engine: take the checkpoint lease: %w", err)
		}
		hold.dropOlder(ctx)
		hold.stop = make(chan struct{})
		return hold, nil
	}
}

// leaseLapsed reports whether a hold is over: let go, ended with an
// engine of this process, left by a process of this machine that no
// longer runs, or past its expiry by more than the clock allowance.
func leaseLapsed(record leaseRecord, now time.Time, ttl time.Duration) bool {
	if record.Expires.IsZero() {
		return true
	}
	if record.Process == thisProcess {
		if _, live := heldHere.Load(record.Hold); !live {
			return true
		}
	}
	if holderGone(record) {
		return true
	}
	return now.After(record.Expires.Add(clockAllowance(ttl)))
}

// holderGone reports whether the process that wrote the record ran on
// this machine, in this boot and process id space, and runs no more (on
// Windows: no process with its id and start time runs). A
// holder on another machine, or one whose record does not name its
// machine, is never gone by this test: only its expiry ends its hold.
func holderGone(record leaseRecord) bool {
	machine := thisMachine()
	return machine != "" && record.Machine == machine && record.PID != os.Getpid() && processGone(record.PID, record.Started)
}

// keep renews the lease every third of its TTL until release. If the
// lease is lost, keep records why and calls onLost once; the caller must
// stop writing to the checkpoints.
func (hold *lease) keep(onLost func(error)) {
	hold.done = make(chan struct{})
	go func() {
		defer close(hold.done)
		ticker := time.NewTicker(hold.ttl / 3)
		defer ticker.Stop()
		for {
			select {
			case <-hold.stop:
				return
			case <-ticker.C:
			}
			ctx, cancel := context.WithTimeout(context.Background(), hold.ttl/3)
			err := hold.renew(ctx)
			cancel()
			if errors.Is(err, ErrCheckpointsInUse) {
				hold.lostMu.Lock()
				hold.lost = err
				hold.lostMu.Unlock()
				onLost(err)
				return
			}
			// Another error is retried at the next tick; renew reports
			// the lease lost once no renewal has landed for a TTL.
		}
	}()
}

// renew pushes the expiry on, then checks that no other engine has taken
// a newer generation. It returns an error wrapping ErrCheckpointsInUse if
// the lease is lost.
func (hold *lease) renew(ctx context.Context) error {
	start := time.Now()
	hold.lostMu.Lock()
	confirmed := hold.confirmed
	hold.lostMu.Unlock()
	if start.Sub(confirmed) >= hold.ttl {
		return fmt.Errorf("%w: lost the hold on %s: it was not renewed for %s", ErrCheckpointsInUse, hold.location, hold.ttl)
	}
	renewed := hold.record
	renewed.Expires = start.Add(hold.ttl)
	if err := writeLease(ctx, hold.bucket.Put, hold.generation, renewed); err != nil {
		return err
	}
	newer, found, err := hold.newer(ctx)
	if err != nil {
		return err
	}
	if found {
		return fmt.Errorf("%w: lost the hold on %s: %s took it", ErrCheckpointsInUse, hold.location, newer.Owner)
	}
	hold.record = renewed
	hold.lostMu.Lock()
	hold.confirmed = start
	hold.lostMu.Unlock()
	return nil
}

// held reports whether the location is still the holder's: the lease is not
// known to be lost, and was renewed within its TTL. A renewal that is stuck
// reports nothing, so the time decides. It is measured by the wall clock
// too, which is the one other engines go by, and which runs on while the
// machine sleeps.
//
// It is a check, not a fence: the hold can lapse right after it.
func (hold *lease) held() bool {
	hold.lostMu.Lock()
	lost, confirmed := hold.lost, hold.confirmed
	hold.lostMu.Unlock()
	now := time.Now()
	return lost == nil && now.Sub(confirmed) < hold.ttl && now.Round(0).Sub(confirmed.Round(0)) < hold.ttl
}

// lostErr returns why the lease was lost, or nil.
func (hold *lease) lostErr() error {
	hold.lostMu.Lock()
	defer hold.lostMu.Unlock()
	return hold.lost
}

// release stops the renewals and lets go of the location, so that the
// next engine need not wait for the hold to expire. It is called once
// nothing writes to the checkpoints any more, and only the first call
// does anything.
func (hold *lease) release(ctx context.Context) {
	hold.releaseOnce.Do(func() {
		close(hold.stop)
		if hold.done != nil { // renewing
			<-hold.done
		}
		defer heldHere.Delete(hold.record.Hold)
		if _, found, err := hold.newer(ctx); err != nil || found {
			return // taken by another engine, or unknown: leave it be
		}
		released := hold.record
		released.Expires = time.Time{}
		// If this fails, the hold lapses at its expiry.
		_ = writeLease(ctx, hold.bucket.Put, hold.generation, released)
	})
}

// newer returns the record of a generation after the lease's, if any.
func (hold *lease) newer(ctx context.Context) (leaseRecord, bool, error) {
	latest, record, found, err := readLatestLease(ctx, hold.bucket)
	if err != nil || !found || latest <= hold.generation {
		return leaseRecord{}, false, err
	}
	return record, true, nil
}

// writeLease stores record as the given generation with put.
func writeLease(ctx context.Context, put func(context.Context, string, io.Reader) error, generation uint64, record leaseRecord) error {
	data, err := json.Marshal(record)
	if err != nil {
		return err
	}
	return put(ctx, leaseKey(generation), bytes.NewReader(data))
}

// dropOlder deletes the generations before the lease's. It is tidying
// only: the latest generation alone decides who holds the location.
func (hold *lease) dropOlder(ctx context.Context) {
	generations, _ := listLeaseGenerations(ctx, hold.bucket)
	for _, generation := range generations {
		if generation < hold.generation {
			_ = hold.bucket.Delete(ctx, leaseKey(generation))
		}
	}
}

func leaseKey(generation uint64) string {
	return fmt.Sprintf("%s%020d.json", leaseDir, generation)
}

// listLeaseGenerations lists the generations of the lease.
func listLeaseGenerations(ctx context.Context, bucket storage.Bucket) ([]uint64, error) {
	var generations []uint64
	for info, err := range bucket.List(ctx, leaseDir) {
		if err != nil {
			return generations, err
		}
		name, isLease := strings.CutSuffix(strings.TrimPrefix(info.Key, leaseDir), ".json")
		if !isLease || len(name) != 20 {
			continue
		}
		if generation, err := strconv.ParseUint(name, 10, 64); err == nil {
			generations = append(generations, generation)
		}
	}
	return generations, nil
}

// readLatestLease reads the latest generation of the lease. found is false
// if there is none.
func readLatestLease(ctx context.Context, bucket storage.Bucket) (latest uint64, record leaseRecord, found bool, err error) {
	generations, err := listLeaseGenerations(ctx, bucket)
	if err != nil {
		return 0, leaseRecord{}, false, err
	}
	for _, generation := range generations {
		latest = max(latest, generation)
	}
	if len(generations) == 0 {
		return 0, leaseRecord{}, false, nil
	}
	return readLease(ctx, bucket, latest)
}

func readLease(ctx context.Context, bucket storage.Bucket, generation uint64) (uint64, leaseRecord, bool, error) {
	data, err := checkpoints{bucket}.read(ctx, leaseKey(generation))
	if err != nil {
		return 0, leaseRecord{}, false, err
	}
	var record leaseRecord
	if err := json.Unmarshal(data, &record); err != nil {
		return 0, leaseRecord{}, false, permanent(fmt.Errorf("%s: %w", leaseKey(generation), err))
	}
	return generation, record, true, nil
}

// randomID returns 16 random bytes in hex.
func randomID() string {
	var buf [16]byte
	_, _ = rand.Read(buf[:])
	return hex.EncodeToString(buf[:])
}
