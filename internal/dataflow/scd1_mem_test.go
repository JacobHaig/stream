package dataflow

import (
	"fmt"
	"math/rand/v2"
	"reflect"
	"runtime"
	"runtime/metrics"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/zset"
)

// The benchmarks below measure one AUTO CDC batch on its own: the time
// scd1.step takes, the memory it allocates and the highest heap it
// holds. They exist because the report's "AUTO CDC only" step measures a
// whole engine run, where the node's own memory is mixed with the
// source, the table write and the checkpoint. Run them with:
//
//	go test ./internal/dataflow -run x -bench SCD1 -benchtime 1x -count 5
//
// allocMiB barely moves from run to run, so it is the figure to compare;
// peakMiB depends on when the collector last ran, so compare it only
// within one command. The performance plan, §5.4, has the numbers these
// gave when the batch stopped being staged whole.

var (
	benchCountries = []string{"US", "DE", "FR", "JP", "BR", "IN", "GB", "CA"}
	benchTiers     = []string{"free", "pro", "enterprise"}
)

// userRows builds the events of the report's CDC step, in the same
// shape: one insert per user when from is 0, then updates spread over
// the users, every fiftieth of them a delete, shuffled so a later event
// is often older than an earlier one. The columns are id, name, country,
// tier, op (0 deletes) and sequence. from starts the sequences, so a
// second batch over the same users wins over the first.
func userRows(users, updates int, from int64) zset.Batch[row.Row] {
	rng := rand.New(rand.NewPCG(7, uint64(from)+1))
	seqs := make([]int64, users+1)
	makeEvent := func(userID int64, operation int64) zset.Change[row.Row] {
		seqs[userID] += 1 + rng.Int64N(3)
		name := "user" + strconv.FormatInt(userID, 10) + "_" + strconv.Itoa(rng.IntN(100))
		return zset.Change[row.Row]{Row: row.Make(row.Int(userID), row.String(name),
			row.String(benchCountries[rng.IntN(len(benchCountries))]), row.String(benchTiers[rng.IntN(len(benchTiers))]),
			row.Int(operation), row.Int(from+seqs[userID])), Weight: 1}
	}
	out := make(zset.Batch[row.Row], 0, users+updates)
	if from == 0 {
		for userID := int64(1); userID <= int64(users); userID++ {
			out = append(out, makeEvent(userID, 1))
		}
	}
	for range updates {
		userID := int64(1 + rng.IntN(users))
		operation := int64(1)
		if userID%50 == 0 {
			operation = 0
		}
		out = append(out, makeEvent(userID, operation))
	}
	rng.Shuffle(len(out), func(left, right int) { out[left], out[right] = out[right], out[left] })
	return out
}

func userKey(event row.Row) row.Row { return row.Make(event.Get(0)) }
func userSeq(event row.Row) int64   { return event.Get(5).Int() }
func userDel(event row.Row) bool    { return event.Get(4).Int() == 0 }

// TestSCD1ChunkBoundaries checks that where the chunk boundaries fall
// changes nothing: the same batches, staged one change at a time or all
// at once, give the same output changes in the same order and the same
// state. This is what lets step hold one chunk of events instead of the
// whole batch.
func TestSCD1ChunkBoundaries(t *testing.T) {
	batches := cdcBatches()
	run := func(chunk int) ([]zset.Batch[row.Row], *scd1[row.Row, row.Row]) {
		state := newSCD1(userKey, userSeq, userDel, nil)
		var outs []zset.Batch[row.Row]
		for _, batch := range batches {
			out, err := state.apply(batch, chunk)
			if err != nil {
				t.Fatal(err)
			}
			outs = append(outs, slices.Clone(out))
		}
		return outs, state
	}
	want, wantState := run(1 << 30) // every batch in one chunk
	for _, chunk := range []int{1, 2, 7, 1000, scd1Chunk} {
		got, gotState := run(chunk)
		for i := range want {
			if !slices.Equal(want[i], got[i]) {
				t.Fatalf("chunk %d: batch %d gives %d changes, want %d", chunk, i, len(got[i]), len(want[i]))
			}
		}
		if path, same := equalState(reflect.ValueOf(wantState), reflect.ValueOf(gotState), "scd1"); !same {
			t.Fatalf("chunk %d: state differs at %s", chunk, path)
		}
	}
}

// cdcBatches are the batches the chunk tests apply: a first load, a
// small second batch, and one far larger than a chunk.
func cdcBatches() []zset.Batch[row.Row] {
	return []zset.Batch[row.Row]{
		userRows(5_000, 2_000, 0),
		userRows(5_000, 300, 1<<40),
		userRows(5_000, 40_000, 1<<41),
	}
}

// TestSCD1StateChanges checks the two numbers a batch reports about the
// state: the keys it wrote and the keys it removed. The wanted number is
// read from the state itself, before and against after, so it does not
// repeat how step counts. A key the batch touched several times, in one
// chunk or spread over several, still counts once.
func TestSCD1StateChanges(t *testing.T) {
	for _, chunk := range []int{1, 7, 1000, scd1Chunk, 1 << 30} {
		state := newSCD1(userKey, userSeq, userDel, nil)
		for i, batch := range cdcBatches() {
			before := state.all().Keys
			if _, err := state.apply(batch, chunk); err != nil {
				t.Fatal(err)
			}
			var want int64
			for key, entry := range state.all().Keys {
				if old, had := before[key]; !had || changedEntry(entry, old) {
					want++
				}
			}
			updated, removed := state.stateChanges()
			if updated != want || removed != 0 {
				t.Fatalf("chunk %d, batch %d: state changes = (%d, %d), want (%d, 0)", chunk, i, updated, removed, want)
			}
		}
	}
}

// heapNow is the heap in use by live objects, as the collector last saw it.
func heapNow() uint64 {
	samples := []metrics.Sample{{Name: "/memory/classes/heap/objects:bytes"}}
	metrics.Read(samples)
	return samples[0].Value.Uint64()
}

// allocNow is the bytes and objects this process has allocated so far.
func allocNow() (uint64, uint64) {
	samples := []metrics.Sample{{Name: "/gc/heap/allocs:bytes"}, {Name: "/gc/heap/allocs:objects"}}
	metrics.Read(samples)
	return samples[0].Value.Uint64(), samples[1].Value.Uint64()
}

// cost is what one measured call cost.
type cost struct {
	peak    uint64 // highest heap in use while it ran
	bytes   uint64 // bytes allocated, which hardly depends on the machine
	objects uint64
	took    time.Duration
}

// measure runs f and returns its cost. It collects first, so the peak
// starts from the live heap of whatever came before.
func measure(work func()) cost {
	runtime.GC()
	peak := heapNow()
	bytes0, objects0 := allocNow()
	done, sampled := make(chan struct{}), make(chan uint64)
	go func() {
		ticker := time.NewTicker(time.Millisecond)
		defer ticker.Stop()
		var seen uint64
		for {
			select {
			case <-done:
				sampled <- seen
				return
			case <-ticker.C:
				seen = max(seen, heapNow())
			}
		}
	}()
	start := time.Now()
	work()
	took := time.Since(start)
	close(done)
	bytes1, objects1 := allocNow()
	return cost{max(peak, max(<-sampled, heapNow())), bytes1 - bytes0, objects1 - objects0, took}
}

// benchSCD1 reports what applying in costs, on a state built by first
// applying each batch of warm. Every figure is the largest of the
// iterations, not the mean, because a peak does not average.
func benchSCD1(b *testing.B, warm []zset.Batch[row.Row], batch zset.Batch[row.Row]) {
	var worst cost
	for b.Loop() {
		b.StopTimer()
		state := newSCD1(userKey, userSeq, userDel, nil)
		for _, before := range warm {
			if _, err := state.step(before); err != nil {
				b.Fatal(err)
			}
		}
		state.dirty.clear()
		b.StartTimer()
		measured := measure(func() {
			if _, err := state.step(batch); err != nil {
				b.Fatal(err)
			}
		})
		worst = cost{max(worst.peak, measured.peak), max(worst.bytes, measured.bytes),
			max(worst.objects, measured.objects), max(worst.took, measured.took)}
		runtime.KeepAlive(state)
	}
	b.ReportMetric(float64(worst.peak)/(1<<20), "peakMiB")
	b.ReportMetric(float64(worst.bytes)/(1<<20), "allocMiB")
	b.ReportMetric(float64(worst.objects)/1e6, "Mobjects")
	b.ReportMetric(float64(worst.took.Microseconds())/1000, "ms")
}

// forEachProcs runs f at several numbers of cores: a batch this size
// applies its shards at the same time, and memory-constrained hardware
// usually has fewer cores.
func forEachProcs(b *testing.B, run func(b *testing.B)) {
	for _, procs := range []int{runtime.GOMAXPROCS(0), 4, 1} {
		b.Run(fmt.Sprintf("procs=%d", procs), func(b *testing.B) {
			defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(procs))
			run(b)
		})
	}
}

// BenchmarkSCD1Load applies 1.5M events over 1M users to an empty state,
// the batch the report's CDC step applies.
func BenchmarkSCD1Load(b *testing.B) {
	batch := userRows(1_000_000, 500_000, 0)
	forEachProcs(b, func(b *testing.B) { benchSCD1(b, nil, batch) })
}

// BenchmarkSCD1Update applies 100k events to a state that already holds
// 1M users, the shape a running pipeline sees.
func BenchmarkSCD1Update(b *testing.B) {
	full := userRows(1_000_000, 500_000, 0)
	batch := userRows(1_000_000, 100_000, 1<<40)
	forEachProcs(b, func(b *testing.B) { benchSCD1(b, []zset.Batch[row.Row]{full}, batch) })
}
