package deltacopy

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"iter"
	"os"
	"runtime"
	"runtime/debug"
	"runtime/metrics"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/uhstray-io/stream/storage"
	"github.com/uhstray-io/stream/table"
)

// BenchmarkDeltaMaintenancePeak measures one maintenance of a copy of
// DELTA_PEAK_FILES data files (100,000 by default) after a commit that
// replaced 1% of them, with 1% more files that no commit names. The copy
// was checkpointed at version 0; the measured run checkpoints version 1.
//
//   - Maintain is the whole maintenance: the checkpoint, the log expiry
//     and the clean-up of data files.
//   - Checkpoint builds and writes the snapshot, the checkpoint and the
//     hint.
//   - Cleanup finds and deletes the unnamed files, after a checkpoint
//     that is not measured.
//
// With DELTA_PEAK=1 it also reports peak-MiB: the most heap that live
// and not yet collected objects held during the run, above what they
// held before it, sampled while the collector runs at GOGC=10. The
// sampling slows the run, so CPU time is measured without it: cpu-ms/op
// is the CPU time of the whole process, every thread, user and system,
// during the measured step.
func BenchmarkDeltaMaintenancePeak(b *testing.B) {
	files := 100000
	if text := os.Getenv("DELTA_PEAK_FILES"); text != "" {
		parsed, err := strconv.Atoi(text)
		if err != nil {
			b.Fatal(err)
		}
		files = parsed
	}
	peaks := os.Getenv("DELTA_PEAK") == "1"
	for _, step := range []string{"Maintain", "Checkpoint", "Cleanup"} {
		b.Run(step, func(b *testing.B) {
			fixture := newPeakFixture(b, files)
			b.ReportAllocs()
			var peak uint64
			var cpu time.Duration
			for b.Loop() {
				b.StopTimer()
				fixture.reset(b)
				var prepared any
				if step == "Cleanup" {
					var err error
					if prepared, err = benchCheckpoint(fixture.ctx, fixture.sink, fixture.bucket, fixture.current); err != nil {
						b.Fatal(err)
					}
				}
				runtime.GC()
				b.StartTimer()
				run := func() {
					var err error
					switch step {
					case "Maintain":
						err = fixture.sink.maintain(fixture.ctx, fixture.bucket, fixture.current, 0)
					case "Checkpoint":
						_, err = benchCheckpoint(fixture.ctx, fixture.sink, fixture.bucket, fixture.current)
					case "Cleanup":
						err = benchCleanup(fixture.ctx, fixture.sink, fixture.bucket, fixture.current, prepared)
					}
					if err != nil {
						b.Fatal(err)
					}
				}
				if peaks {
					peak = max(peak, peakHeap(run))
				} else {
					start := processCPU()
					run()
					cpu += processCPU() - start
				}
				b.StopTimer()
				if fixture.orphansLeft(b) != 0 && step != "Checkpoint" {
					b.Fatal("the clean-up left unnamed files")
				}
				b.StartTimer()
			}
			if peaks {
				b.ReportMetric(float64(peak)/(1<<20), "peak-MiB")
			} else {
				b.ReportMetric(float64(cpu.Microseconds())/1000/float64(b.N), "cpu-ms/op")
			}
		})
	}
}

type peakFixture struct {
	ctx     context.Context
	bucket  *peakBucket
	sink    *Sink
	current copyState
	orphans []string
}

func newPeakFixture(b *testing.B, files int) *peakFixture {
	// No file is synced: the benchmark measures the copy, not the disk.
	ctx := storage.BestEffort(b.Context())
	local, err := storage.NewLocal(b.TempDir())
	if err != nil {
		b.Fatal(err)
	}
	bucket := &peakBucket{Bucket: local}
	// The objects are written now, and the copy's clock is three hours
	// on: every data file is older than the file retention, and the
	// files the commit at version 1 removed are inside it.
	moment := time.Now().Add(3 * time.Hour)
	writer := table.WriterID{Pipeline: "shop", Table: "orders"}
	sink := New(Config{Location: "mem://peak", Writer: writer, Clock: func() time.Time { return moment },
		Maintenance: Maintenance{FileRetention: time.Hour, LogRetention: 24 * time.Hour}})
	put := func(key string, data []byte) {
		if err := bucket.Put(ctx, key, bytes.NewReader(data)); err != nil {
			b.Fatal(err)
		}
	}
	file := func(epoch, index int) liveFile {
		path := fmt.Sprintf("part-%05d-%020d-%032x.parquet", index, epoch, index*7919+epoch)
		return liveFile{Bucket: index, Path: path, Hash: "h", Rows: 1000, Size: 65536}
	}
	first := copyState{found: true, writer: writer, epoch: 1, schema: "s", buckets: files}
	for index := range files {
		first.files = append(first.files, file(1, index))
		put(first.files[index].Path, nil)
	}
	put(logKey(0), commitEntry(sink.config, copyState{}, first, commitChanges{metadata: true,
		schemaText: `{"type":"struct","fields":[{"name":"id","type":"long","nullable":true,"metadata":{}}]}`,
		adds:       first.files, operation: "STREAM COPY"}))
	if err := sink.maintain(ctx, bucket, first, -1); err != nil {
		b.Fatal(err)
	}
	second := first
	second.version, second.epoch = 1, 2
	second.files = append([]liveFile(nil), first.files...)
	var changes commitChanges
	for index := 0; index < files; index += 100 {
		changes.removes = append(changes.removes, second.files[index])
		second.files[index] = file(2, index)
		changes.adds = append(changes.adds, second.files[index])
		put(second.files[index].Path, nil)
	}
	changes.operation = "STREAM COPY"
	put(logKey(1), commitEntry(sink.config, first, second, changes))
	fixture := &peakFixture{ctx: ctx, bucket: bucket, sink: sink, current: second}
	for index := 0; index < files; index += 100 {
		fixture.orphans = append(fixture.orphans, fmt.Sprintf("part-%05d-%020d-unnamed.parquet", index, 3))
	}
	return fixture
}

// peakBucket keeps the log and the snapshots in a local folder, and only
// the names of the data files, sorted, in memory, made before the
// measure starts. It lists them as S3 does, a name at a time, so the peak
// is what the copy holds, not what a listing of the folder holds.
type peakBucket struct {
	storage.Bucket
	guard   sync.Mutex
	names   []string
	present []bool
	written time.Time
}

func (bucket *peakBucket) find(key string) (int, bool) {
	return slices.BinarySearch(bucket.names, key)
}

func (bucket *peakBucket) Put(ctx context.Context, key string, body io.Reader) error {
	if !strings.HasPrefix(key, "part-") {
		return bucket.Bucket.Put(ctx, key, body)
	}
	bucket.guard.Lock()
	defer bucket.guard.Unlock()
	index, found := bucket.find(key)
	if !found {
		bucket.names = slices.Insert(bucket.names, index, key)
		bucket.present = slices.Insert(bucket.present, index, true)
	}
	bucket.present[index] = true
	bucket.written = time.Now()
	return nil
}

func (bucket *peakBucket) Delete(ctx context.Context, key string) error {
	if !strings.HasPrefix(key, "part-") {
		return bucket.Bucket.Delete(ctx, key)
	}
	bucket.guard.Lock()
	defer bucket.guard.Unlock()
	if index, found := bucket.find(key); found {
		bucket.present[index] = false
	}
	return nil
}

func (bucket *peakBucket) Stat(ctx context.Context, key string) (storage.ObjectInfo, error) {
	if !strings.HasPrefix(key, "part-") {
		return bucket.Bucket.Stat(ctx, key)
	}
	bucket.guard.Lock()
	defer bucket.guard.Unlock()
	if index, found := bucket.find(key); found && bucket.present[index] {
		return storage.ObjectInfo{Key: key, ModTime: bucket.written}, nil
	}
	return storage.ObjectInfo{}, storage.ErrNotExist
}

func (bucket *peakBucket) List(ctx context.Context, prefix string) iter.Seq2[storage.ObjectInfo, error] {
	if !strings.HasPrefix(prefix, "part-") {
		return bucket.Bucket.List(ctx, prefix)
	}
	return func(yield func(storage.ObjectInfo, error) bool) {
		for index := 0; ; index++ {
			bucket.guard.Lock()
			if index >= len(bucket.names) {
				bucket.guard.Unlock()
				return
			}
			key, present, written := bucket.names[index], bucket.present[index], bucket.written
			bucket.guard.Unlock()
			if present && strings.HasPrefix(key, prefix) && !yield(storage.ObjectInfo{Key: key, ModTime: written}, nil) {
				return
			}
		}
	}
}

// reset takes the copy back to before the measured maintenance.
func (fixture *peakFixture) reset(b *testing.B) {
	for _, key := range []string{snapshotKey(1), checkpointKey(1)} {
		if err := fixture.bucket.Delete(fixture.ctx, key); err != nil {
			b.Fatal(err)
		}
	}
	for _, key := range fixture.orphans {
		if err := fixture.bucket.Put(fixture.ctx, key, bytes.NewReader(nil)); err != nil {
			b.Fatal(err)
		}
	}
}

func (fixture *peakFixture) orphansLeft(b *testing.B) int {
	left := 0
	for _, key := range fixture.orphans {
		_, err := fixture.bucket.Stat(fixture.ctx, key)
		if err == nil {
			left++
		} else if !errors.Is(err, storage.ErrNotExist) {
			b.Fatal(err)
		}
	}
	return left
}

// peakHeap runs run and returns the most the heap's objects held during
// it above what they held before it.
func peakHeap(run func()) uint64 {
	const name = "/memory/classes/heap/objects:bytes"
	defer debug.SetGCPercent(debug.SetGCPercent(10))
	runtime.GC()
	sample := []metrics.Sample{{Name: name}}
	metrics.Read(sample)
	base := sample[0].Value.Uint64()
	stop, result := make(chan struct{}), make(chan uint64)
	go func() {
		local := []metrics.Sample{{Name: name}}
		peak := base
		for {
			metrics.Read(local)
			peak = max(peak, local[0].Value.Uint64())
			select {
			case <-stop:
				result <- peak
				return
			default:
				time.Sleep(20 * time.Microsecond)
			}
		}
	}()
	run()
	close(stop)
	return <-result - base
}
