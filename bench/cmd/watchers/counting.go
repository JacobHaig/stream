package main

import (
	"context"
	"io"
	"iter"
	"path/filepath"
	"strings"
	"sync/atomic"
	"time"

	"github.com/uhstray-io/stream/storage"
)

// The storage areas the service touches. Each call is counted under the
// area whose folder holds the bucket it went to.
const (
	areaLanding     = iota // the folders the pipelines watch
	areaLake               // the output tables
	areaCheckpoints        // checkpoints and the event log
	areaOther
	areaCount
)

var areaNames = [areaCount]string{"landing", "lake", "checkpoints", "other"}

// The bucket calls that are counted.
const (
	opList = iota
	opListFrom
	opRevision
	opRevisionBelow
	opStat
	opOpen
	opOpenRange
	opPut
	opPutIfAbsent
	opDelete
	opBucketOpen // storage.Open itself: a bucket was made for a URL
	// opUncounted is a bucket that is not a plain local folder, so its
	// calls pass through uncounted. Opening a read-only view of a folder
	// that does not exist yet gives one, which is harmless at startup; a
	// window that has any cannot trust its counts.
	opUncounted
	opCount
)

var opNames = [opCount]string{"list", "list_from", "revision", "revision_below", "stat", "open",
	"open_range", "put", "put_if_absent", "delete", "bucket_open", "uncounted_bucket"}

// counter counts every bucket call the service makes, by area and kind.
// It wraps the local backend through storage.WithOpener, so a pipeline
// opens the same buckets it always does and only the counting is added.
type counter struct {
	roots [areaLake + 2]string // landing, lake and checkpoints folders
	calls [areaCount][opCount]atomic.Int64
	// The engine renews its lease on the checkpoints by writing it. A
	// renewal that takes longer than a third of the lease's time to live
	// can lose the lease, so the slowest one is kept.
	leaseWrites  atomic.Int64
	slowestLease atomic.Int64 // nanoseconds
	// The engine lists the lease's generations after each renewal, to
	// check that no other engine took it.
	leaseLists       atomic.Int64
	slowestLeaseList atomic.Int64 // nanoseconds
}

// leasePrefix is where the engine keeps its lease, under the checkpoints.
const leasePrefix = "_lease/"

func (tally *counter) leaseWrite(took time.Duration) {
	tally.leaseWrites.Add(1)
	keepLongest(&tally.slowestLease, took)
}

func (tally *counter) leaseList(took time.Duration) {
	tally.leaseLists.Add(1)
	keepLongest(&tally.slowestLeaseList, took)
}

// keepLongest stores took in longest if it is longer.
func keepLongest(longest *atomic.Int64, took time.Duration) {
	for {
		current := longest.Load()
		if int64(took) <= current || longest.CompareAndSwap(current, int64(took)) {
			return
		}
	}
}

func newCounter(landing, lake, checkpoints string) *counter {
	tally := &counter{}
	tally.roots = [3]string{clean(landing), clean(lake), clean(checkpoints)}
	return tally
}

func clean(path string) string {
	abs, err := filepath.Abs(path)
	if err != nil {
		abs = path
	}
	return filepath.Clean(abs)
}

// area returns the area a bucket URL belongs to.
func (tally *counter) area(url string) int {
	path := clean(strings.TrimPrefix(url, "file://"))
	for index, root := range tally.roots {
		if path == root || strings.HasPrefix(path, root+string(filepath.Separator)) {
			return index
		}
	}
	return areaOther
}

// open is the storage.Opener the service runs with.
func (tally *counter) open(ctx context.Context, url string) (storage.Bucket, error) {
	bucket, err := storage.OpenDefault(ctx, url)
	if err != nil {
		return nil, err
	}
	area := tally.area(url)
	tally.calls[area][opBucketOpen].Add(1)
	local, ok := bucket.(*storage.Local)
	if !ok {
		tally.calls[area][opUncounted].Add(1)
		return bucket, nil
	}
	return &countedBucket{Local: local, calls: &tally.calls[area], tally: tally}, nil
}

// snapshot returns the counts so far.
func (tally *counter) snapshot() Counts {
	counts := Counts{}
	for area := range areaCount {
		for op := range opCount {
			if value := tally.calls[area][op].Load(); value != 0 {
				if counts[areaNames[area]] == nil {
					counts[areaNames[area]] = map[string]int64{}
				}
				counts[areaNames[area]][opNames[op]] = value
			}
		}
	}
	return counts
}

// Counts holds bucket calls by area and then by kind.
type Counts map[string]map[string]int64

// minus returns the calls made since earlier.
func (counts Counts) minus(earlier Counts) Counts {
	diff := Counts{}
	for area, ops := range counts {
		for kind, value := range ops {
			if delta := value - earlier[area][kind]; delta != 0 {
				if diff[area] == nil {
					diff[area] = map[string]int64{}
				}
				diff[area][kind] = delta
			}
		}
	}
	return diff
}

// reads is the number of listings and revision checks: the calls that
// look at a folder rather than at one object.
func (counts Counts) reads(area string) int64 {
	ops := counts[area]
	return ops["list"] + ops["list_from"] + ops["revision"] + ops["revision_below"]
}

// writes is the number of calls that change an area.
func (counts Counts) writes(area string) int64 {
	ops := counts[area]
	return ops["put"] + ops["put_if_absent"] + ops["delete"]
}

// countedBucket is a local bucket that counts its calls. It embeds the
// local backend, so every optional capability the backend has (ranged
// listing, revision tokens, ranged reads, sync groups) stays visible to the
// code that looks for it.
type countedBucket struct {
	*storage.Local
	calls *[opCount]atomic.Int64
	tally *counter
}

func (bucket *countedBucket) List(ctx context.Context, prefix string) iter.Seq2[storage.ObjectInfo, error] {
	bucket.calls[opList].Add(1)
	if !strings.HasPrefix(prefix, leasePrefix) {
		return bucket.Local.List(ctx, prefix)
	}
	return func(yield func(storage.ObjectInfo, error) bool) {
		began := time.Now()
		defer func() { bucket.tally.leaseList(time.Since(began)) }()
		for info, err := range bucket.Local.List(ctx, prefix) {
			if !yield(info, err) {
				return
			}
		}
	}
}

func (bucket *countedBucket) ListFrom(ctx context.Context, prefix, after string) iter.Seq2[storage.ObjectInfo, error] {
	bucket.calls[opListFrom].Add(1)
	return bucket.Local.ListFrom(ctx, prefix, after)
}

func (bucket *countedBucket) Revision(ctx context.Context, prefix, prev string) (string, error) {
	bucket.calls[opRevision].Add(1)
	return bucket.Local.Revision(ctx, prefix, prev)
}

func (bucket *countedBucket) RevisionBelow(ctx context.Context, through, prev string) (string, error) {
	bucket.calls[opRevisionBelow].Add(1)
	return bucket.Local.RevisionBelow(ctx, through, prev)
}

func (bucket *countedBucket) Stat(ctx context.Context, key string) (storage.ObjectInfo, error) {
	bucket.calls[opStat].Add(1)
	return bucket.Local.Stat(ctx, key)
}

func (bucket *countedBucket) Open(ctx context.Context, key string) (io.ReadCloser, error) {
	bucket.calls[opOpen].Add(1)
	return bucket.Local.Open(ctx, key)
}

func (bucket *countedBucket) OpenRange(ctx context.Context, key string, offset, length int64) (io.ReadCloser, error) {
	bucket.calls[opOpenRange].Add(1)
	return bucket.Local.OpenRange(ctx, key, offset, length)
}

func (bucket *countedBucket) Put(ctx context.Context, key string, reader io.Reader) error {
	bucket.calls[opPut].Add(1)
	if !strings.HasPrefix(key, leasePrefix) {
		return bucket.Local.Put(ctx, key, reader)
	}
	began := time.Now()
	err := bucket.Local.Put(ctx, key, reader)
	bucket.tally.leaseWrite(time.Since(began))
	return err
}

func (bucket *countedBucket) PutIfAbsent(ctx context.Context, key string, reader io.Reader) error {
	bucket.calls[opPutIfAbsent].Add(1)
	return bucket.Local.PutIfAbsent(ctx, key, reader)
}

func (bucket *countedBucket) Delete(ctx context.Context, key string) error {
	bucket.calls[opDelete].Add(1)
	return bucket.Local.Delete(ctx, key)
}
