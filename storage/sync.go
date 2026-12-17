package storage

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
)

// # Sync groups
//
// By default every write to a local bucket is durable when Put or
// PutIfAbsent returns. On macOS that costs two F_FULLFSYNC calls per object
// (the file and its directory), about 4 ms each, because a plain fsync there
// only moves the data into the drive's volatile cache.
//
// A SyncGroup lets a series of writes share that cost. Writes made with a
// context from SyncGroup.Ordered or SyncGroup.Deferred are not durable when
// they return; SyncGroup.Flush makes all of them durable at once. Until the
// flush they are still ordered, as follows.
//
//   - An ordered write is complete before its name appears: on a crash, the
//     object is absent, or present with all of its content. It also comes
//     after every write of the group that returned before it started: if it
//     survives a crash, so do they.
//   - A deferred write has no ordering of its own: after a crash before the
//     next ordered write or flush of its group, it can be absent, or present
//     with incomplete content. Use it for objects that are only reachable
//     through a later ordered write (a data file named by a log entry), or
//     whose readers check them (a hint).
//
// How: on macOS, each write is synced with a plain fsync (file and
// directory). An ordered write then issues F_BARRIERFSYNC before it renames
// its file into place. The barrier makes the drive complete all earlier
// I/O before any later I/O, so the file's content, and every write that
// finished earlier, reach stable storage before the new name does.
// Concurrent ordered writes on one device share one barrier. Flush issues
// one F_FULLFSYNC per device that the group wrote to; it empties the
// drive's cache, so every write of the group before it is durable. A
// barrier orders only one device: before an ordered write to one device,
// the group flushes the other devices it wrote to, if any.
//
// On other systems fsync is the durability point, so a write in a group is
// synced as it would be outside one, and Flush has nothing to do.
//
// Only Local takes part in groups. Other backends ignore them: their writes
// are durable when they return (S3) or never (Mem). JoinsSyncGroups tells
// the two apart.

// writeMode says how a local write is synced.
type writeMode int

const (
	modeDurable    writeMode = iota // durable on return (no group)
	modeOrdered                     // ordered within its group, durable at Flush
	modeDeferred                    // unordered until the group's next ordered write or Flush
	modeBestEffort                  // never synced: may be lost or torn by a crash
)

// SyncGroup collects writes to local buckets whose durability is settled
// together by Flush. It is safe for concurrent use. See the package
// documentation of sync groups above (in sync.go).
type SyncGroup struct {
	mu    sync.Mutex
	dirty map[*device]dirtyMark // devices written since their last flush
}

// dirtyMark records the last write of a group to a device: a directory on
// the device, and the device's round count when the write finished. A
// flush that starts later, so numbered above it, covers the write.
type dirtyMark struct {
	path  string
	after uint64
}

// NewSyncGroup returns an empty group.
func NewSyncGroup() *SyncGroup { return &SyncGroup{dirty: map[*device]dirtyMark{}} }

type syncKey struct{}

type syncCtx struct {
	g    *SyncGroup
	mode writeMode
}

// Ordered returns a context whose local writes belong to g as ordered
// writes.
func (g *SyncGroup) Ordered(ctx context.Context) context.Context {
	return context.WithValue(ctx, syncKey{}, syncCtx{g, modeOrdered})
}

// Deferred returns a context whose local writes belong to g as deferred
// writes.
func (g *SyncGroup) Deferred(ctx context.Context) context.Context {
	return context.WithValue(ctx, syncKey{}, syncCtx{g, modeDeferred})
}

// Defer returns ctx with its writes made deferred, if ctx carries a sync
// group; otherwise it returns ctx unchanged (writes stay durable, or best
// effort).
func Defer(ctx context.Context) context.Context {
	if s, ok := ctx.Value(syncKey{}).(syncCtx); ok && s.g != nil && s.mode == modeOrdered {
		return s.g.Deferred(ctx)
	}
	return ctx
}

// BestEffort returns a context whose local writes are never synced, in a
// sync group or not. Such a write is still complete before its name
// appears while the system runs, but a crash can lose it or leave it torn.
// Use it only for objects whose readers check them and can do without
// them, such as a hint. A folder it creates is synced as usual, so that
// later durable writes into the folder do not depend on it.
func BestEffort(ctx context.Context) context.Context {
	g, _ := syncFrom(ctx)
	return context.WithValue(ctx, syncKey{}, syncCtx{g, modeBestEffort})
}

// syncFrom returns the group and mode of a write made with ctx.
func syncFrom(ctx context.Context) (*SyncGroup, writeMode) {
	if s, ok := ctx.Value(syncKey{}).(syncCtx); ok && (s.g != nil || s.mode == modeBestEffort) {
		return s.g, s.mode
	}
	return nil, modeDurable
}

// wrote records a write to dev, under the directory path.
func (g *SyncGroup) wrote(dev *device, path string) {
	if g == nil || dev == nil || !deviceSyncs {
		return
	}
	after := dev.rounds()
	g.mu.Lock()
	if m, ok := g.dirty[dev]; !ok || m.after < after {
		g.dirty[dev] = dirtyMark{path, after}
	}
	g.mu.Unlock()
}

// flushOthers makes the group's writes on devices other than dev durable,
// so that a barrier on dev orders them too.
func (g *SyncGroup) flushOthers(dev *device) error {
	return g.flush(func(d *device) bool { return d != dev })
}

// flush flushes the devices the group wrote to that pick accepts. It
// waits for a full flush of each that started after the group's last
// write to it, so concurrent callers share one, and a caller never goes on
// while another caller's flush of its writes is still running.
func (g *SyncGroup) flush(pick func(*device) bool) error {
	type target struct {
		d *device
		m dirtyMark
	}
	g.mu.Lock()
	var ts []target
	for d, m := range g.dirty {
		if pick(d) {
			ts = append(ts, target{d, m})
		}
	}
	g.mu.Unlock()
	var errs []error
	for _, t := range ts {
		if err := t.d.syncAfter(true, t.m.after, t.m.path); err != nil {
			errs = append(errs, err)
			continue
		}
		// A write marked since has a later mark, and stays.
		g.mu.Lock()
		if g.dirty[t.d] == t.m {
			delete(g.dirty, t.d)
		}
		g.mu.Unlock()
	}
	return errors.Join(errs...)
}

// Flush makes every write of the group that returned before Flush was
// called durable. After it returns, the group is empty and can be reused.
func (g *SyncGroup) Flush(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return g.flush(func(*device) bool { return true })
}

// A SyncGroupJoiner is a Bucket that takes part in sync groups. A wrapper
// around a local bucket implements it (returning JoinsSyncGroups of what it
// wraps) so that callers keep treating the wrapped bucket's writes as
// ordered.
type SyncGroupJoiner interface {
	Bucket
	JoinsSyncGroups() bool
}

// JoinsSyncGroups reports whether b's writes take part in sync groups (b
// is a local bucket, a Sub of one, or a wrapper that says so). The writes
// of a bucket that does not are settled when they return, so they are not
// ordered after a group's earlier writes: flush the group before such a
// write when it must come after them.
func JoinsSyncGroups(b Bucket) bool {
	switch joiner := b.(type) {
	case interface{ joinsSyncGroups() bool }:
		return joiner.joinsSyncGroups()
	case SyncGroupJoiner:
		return joiner.JoinsSyncGroups()
	}
	return false
}

// Write modes, as WriteMode names them.
const (
	WriteDurable    = "durable"     // on stable storage when the write returns
	WriteOrdered    = "ordered"     // whole or absent, and after the group's earlier writes
	WriteDeferred   = "deferred"    // may be absent or torn until the group's next ordered write
	WriteBestEffort = "best-effort" // never synced
)

// WriteMode names how durable a local write made with ctx is: WriteDurable,
// WriteOrdered, WriteDeferred or WriteBestEffort. It describes the contract
// the write is made under, not what a given file system does; on a system
// where fsync is the durability point an ordered or deferred write is in
// fact durable when it returns. It is meant for tests and tools that model
// what a crash can lose.
func WriteMode(ctx context.Context) string {
	_, mode := syncFrom(ctx)
	switch mode {
	case modeOrdered:
		return WriteOrdered
	case modeDeferred:
		return WriteDeferred
	case modeBestEffort:
		return WriteBestEffort
	}
	return WriteDurable
}

func (l *Local) joinsSyncGroups() bool     { return true }
func (s *subBucket) joinsSyncGroups() bool { return JoinsSyncGroups(s.parent) }

// ErrSyncFailed wraps the error of a barrier or flush that failed, and
// every later one on the same device for the life of the process.
//
// It is sticky because a failed sync is not a transient error that a retry
// can clear. On Linux and macOS a failed fsync drops the data it could not
// write and marks the error once; the next fsync of the same device
// reports success, having nothing left to write. So a retry that succeeds
// says nothing about the data of the attempt that failed, and treating it
// as durable is how an epoch comes to be reported committed when its
// writes are gone.
//
// The only sound recovery is to stop writing and start again from what is
// on disk: a new process re-reads its state from the last commit record
// that is really there. Callers should not retry; engine/runner.go's
// retryable treats this error as permanent.
var ErrSyncFailed = errors.New("storage: a sync of this device failed; its writes may be lost, and later syncs cannot report them")

// device is one file system device, as the target of barriers and flushes.
// Concurrent requests share one call (group commit): a caller needs a
// barrier or flush that starts after its writes finished, and the next one
// to start serves every caller waiting at that moment. Calls are numbered
// rounds, one at a time.
type device struct {
	call func(path string, full bool) error // issue; tests replace it

	// refusesFull says that the last full flush was refused and a weaker
	// sync took its place (see fcntlSync).
	refusesFull atomic.Bool

	mu          sync.Mutex
	cond        *sync.Cond
	running     bool
	runningFull bool   // the running round is a full flush
	started     uint64 // rounds started; the running round is number started
	done        uint64 // rounds finished
	fullDone    uint64 // the last finished round that was a full flush
	wantFull    bool   // a waiter needs a full flush in the next round
	errs        map[uint64]error
	failed      error // a round failed: see ErrSyncFailed
}

func newDevice() *device {
	d := &device{errs: map[uint64]error{}}
	d.call = d.issue
	d.cond = sync.NewCond(&d.mu)
	return d
}

// issue makes one barrier or full flush, and remembers whether the file
// system refused a full one.
func (dev *device) issue(path string, full bool) error {
	refused, err := deviceCall(path, full)
	if full && err == nil {
		dev.refusesFull.Store(refused)
	}
	return err
}

// fullSyncSeen says what the device's own full flushes have shown so far:
// nothing before the first, and the failure after one that failed. It
// issues none. A flush made only to find out could not be told apart from
// one that a commit depends on: if it failed, either the device would be
// marked as failed with no write lost (see ErrSyncFailed), or a failure that
// the system reports once would be dropped.
func (dev *device) fullSyncSeen() (SyncSupport, error) {
	dev.mu.Lock()
	defer dev.mu.Unlock()
	switch {
	case dev.failed != nil:
		return SyncUnknown, dev.failed
	case dev.fullDone == 0:
		return SyncUnknown, nil
	case dev.refusesFull.Load():
		return SyncRefused, nil
	}
	return SyncAccepted, nil
}

// rounds returns the number of rounds started so far. A round numbered
// above it starts after the call.
func (d *device) rounds() uint64 {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.started
}

// sync waits for a barrier (full: a full flush) that starts after the
// call, issuing it if no other caller does. path is a directory on the
// device that the caller knows exists, to issue the call on.
func (d *device) sync(full bool, path string) error {
	return d.syncAfter(full, d.rounds(), path)
}

// syncAfter waits for a barrier (full: a full flush) numbered above after,
// issuing it if no other caller does.
func (d *device) syncAfter(full bool, after uint64, path string) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.failed != nil {
		return d.failed
	}
	want := after + 1
	// Ask for a full flush unless one numbered want or later is running.
	if full && !(d.running && d.runningFull && d.started >= want) {
		d.wantFull = true
	}
	for {
		if d.failed != nil {
			return d.failed
		}
		if d.done >= want && (!full || d.fullDone >= want) {
			// A round that started after the call has finished; its error,
			// if any, is ours too.
			for r := want; r <= d.done; r++ {
				if err := d.errs[r]; err != nil {
					return err
				}
			}
			return nil
		}
		if d.running {
			d.cond.Wait()
			continue
		}
		d.running = true
		d.started++
		round, isFull := d.started, d.wantFull
		d.runningFull, d.wantFull = isFull, false
		d.mu.Unlock()
		err := d.call(path, isFull)
		d.mu.Lock()
		d.running, d.runningFull = false, false
		d.done = round
		if isFull {
			d.fullDone = round
		}
		if err != nil {
			d.errs[round] = err
			if d.failed == nil {
				d.failed = fmt.Errorf("%w: %w", ErrSyncFailed, err)
			}
		}
		// Forget errors no waiter can ask for any more.
		for r := range d.errs {
			if r+64 < round {
				delete(d.errs, r)
			}
		}
		d.cond.Broadcast()
	}
}

// devices maps device ids to devices, so that buckets on one device share
// barriers and flushes.
var devices struct {
	sync.Mutex
	m map[uint64]*device
}

func deviceFor(id uint64) *device {
	devices.Lock()
	defer devices.Unlock()
	if devices.m == nil {
		devices.m = map[uint64]*device{}
	}
	d, ok := devices.m[id]
	if !ok {
		d = newDevice()
		devices.m[id] = d
	}
	return d
}

// SyncStats counts the sync calls of local buckets in this process.
type SyncStats struct {
	Writes     int64 // objects written by Put and PutIfAbsent
	FullSyncs  int64 // calls that flush the drive cache (F_FULLFSYNC on macOS)
	Barriers   int64 // write barriers (F_BARRIERFSYNC on macOS)
	PlainSyncs int64 // plain fsync calls (macOS: data to the drive, not yet durable)
}

var stats struct {
	writes, full, barriers, plain atomic.Int64
}

// LocalSyncStats returns the sync calls made by local buckets in this
// process so far. On systems other than macOS, every fsync is counted as
// a full sync, as it is the durability point there.
func LocalSyncStats() SyncStats {
	return SyncStats{
		Writes:     stats.writes.Load(),
		FullSyncs:  stats.full.Load(),
		Barriers:   stats.barriers.Load(),
		PlainSyncs: stats.plain.Load(),
	}
}

// Add returns the sums of the counts of s and o.
func (s SyncStats) Add(o SyncStats) SyncStats {
	return SyncStats{
		Writes:     s.Writes + o.Writes,
		FullSyncs:  s.FullSyncs + o.FullSyncs,
		Barriers:   s.Barriers + o.Barriers,
		PlainSyncs: s.PlainSyncs + o.PlainSyncs,
	}
}

// Sub returns the counts of s minus those of earlier.
func (s SyncStats) Sub(earlier SyncStats) SyncStats {
	return SyncStats{
		Writes:     s.Writes - earlier.Writes,
		FullSyncs:  s.FullSyncs - earlier.FullSyncs,
		Barriers:   s.Barriers - earlier.Barriers,
		PlainSyncs: s.PlainSyncs - earlier.PlainSyncs,
	}
}
