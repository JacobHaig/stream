package storage

import (
	"context"
	"errors"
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
	modeDurable  writeMode = iota // durable on return (no group)
	modeOrdered                   // ordered within its group, durable at Flush
	modeDeferred                  // unordered until the group's next ordered write or Flush
)

// SyncGroup collects writes to local buckets whose durability is settled
// together by Flush. It is safe for concurrent use. See the package
// documentation of sync groups above (in sync.go).
type SyncGroup struct {
	mu    sync.Mutex
	dirty map[*device]string // devices written since their last flush, with a directory on each
}

// NewSyncGroup returns an empty group.
func NewSyncGroup() *SyncGroup { return &SyncGroup{dirty: map[*device]string{}} }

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
// group; otherwise it returns ctx unchanged (writes stay durable).
func Defer(ctx context.Context) context.Context {
	if s, ok := ctx.Value(syncKey{}).(syncCtx); ok && s.mode != modeDeferred {
		return s.g.Deferred(ctx)
	}
	return ctx
}

// syncFrom returns the group and mode of a write made with ctx.
func syncFrom(ctx context.Context) (*SyncGroup, writeMode) {
	if s, ok := ctx.Value(syncKey{}).(syncCtx); ok && s.g != nil {
		return s.g, s.mode
	}
	return nil, modeDurable
}

// wrote records a write to dev, under the directory path.
func (g *SyncGroup) wrote(dev *device, path string) {
	if g == nil || dev == nil || !deviceSyncs {
		return
	}
	g.mu.Lock()
	g.dirty[dev] = path
	g.mu.Unlock()
}

// flushOthers makes the group's writes on devices other than dev durable,
// so that a barrier on dev orders them too.
func (g *SyncGroup) flushOthers(dev *device) error {
	return g.flush(func(d *device) bool { return d != dev })
}

// flush flushes the devices the group wrote to that pick accepts.
func (g *SyncGroup) flush(pick func(*device) bool) error {
	type target struct {
		d    *device
		path string
	}
	// A device leaves the dirty set before its flush starts: every write
	// marked so far has finished (writes are marked when they return), so
	// the flush covers it. A write marked later stays in the set.
	g.mu.Lock()
	var ts []target
	for d, path := range g.dirty {
		if pick(d) {
			ts = append(ts, target{d, path})
			delete(g.dirty, d)
		}
	}
	g.mu.Unlock()
	var errs []error
	for _, t := range ts {
		if err := t.d.sync(true, t.path); err != nil {
			g.wrote(t.d, t.path) // still not durable
			errs = append(errs, err)
		}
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

// JoinsSyncGroups reports whether b's writes take part in sync groups (b
// is a local bucket, or a Sub of one). The writes of a bucket that does not
// are settled when they return, so they are not ordered after a group's
// earlier writes: flush the group before such a write when it must come
// after them.
func JoinsSyncGroups(b Bucket) bool {
	j, ok := b.(interface{ joinsSyncGroups() bool })
	return ok && j.joinsSyncGroups()
}

func (l *Local) joinsSyncGroups() bool     { return true }
func (s *subBucket) joinsSyncGroups() bool { return JoinsSyncGroups(s.parent) }

// device is one file system device, as the target of barriers and flushes.
// Concurrent requests share one call (group commit): a caller needs a
// barrier or flush that starts after its request, and the next one to
// start serves every caller waiting at that moment.
type device struct {
	call func(path string, full bool) error // deviceCall; tests replace it

	mu       sync.Mutex
	cond     *sync.Cond
	running  bool
	started  uint64 // rounds started
	done     uint64 // rounds finished
	fullDone uint64 // the last finished round that was a full flush
	wantFull bool   // a waiter needs a full flush in the next round
	errs     map[uint64]error
}

func newDevice() *device {
	d := &device{call: deviceCall, errs: map[uint64]error{}}
	d.cond = sync.NewCond(&d.mu)
	return d
}

// sync waits for a barrier (full: a full flush) that starts after the
// call, issuing it if no other caller does. path is a directory on the
// device that the caller knows exists, to issue the call on.
func (d *device) sync(full bool, path string) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	// The first round that starts after now. A round running now started
	// before the call, so it does not count.
	want := d.started + 1
	if full {
		d.wantFull = true
	}
	for {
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
		d.wantFull = false
		d.mu.Unlock()
		err := d.call(path, isFull)
		d.mu.Lock()
		d.running = false
		d.done = round
		if isFull {
			d.fullDone = round
		}
		if err != nil {
			d.errs[round] = err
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
