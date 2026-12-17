// Command metricscost measures what the per-epoch metrics cost.
//
// Every committed epoch now records what the process did (a runtime/metrics
// read at each end of the epoch), what each source read (bytes the source
// counted as it read, fetched afterwards), and what each stateful node
// holds (its entries, and what the epoch changed). Those are the only
// three pieces of work an epoch does that it did not do before. This
// program times each of them on its own, so the cost per epoch is a sum
// anyone can check:
//
//	2 x runtime read + 1 x read bytes per source + 1 x state read per stateful node
//
//	go run ./bench/cmd/metricscost
//	go run ./bench/cmd/metricscost -files 10000 -keys 100000
//
// A single call can be faster than the clock can measure, so each is timed
// in a block that is doubled until it lasts long enough, and the printed
// cost is the block divided by the number of calls. These are single-run
// timings, not an A/B of two builds: run it on a quiet machine, and treat
// the numbers as the order of magnitude, not as a benchmark result.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"runtime/metrics"
	"time"

	"github.com/uhstray-io/stream/internal/dataflow"
	"github.com/uhstray-io/stream/internal/readsize"
	"github.com/uhstray-io/stream/zset"
)

// minBlock is how long a timed block must last to be worth dividing. The
// clock behind time.Since is coarse on Windows (about a millisecond), so a
// shorter block would mostly measure the clock.
const minBlock = 200 * time.Millisecond

// processNames must match engine/process.go. The engine keeps the list
// unexported; this copy is the one thing to update if that list changes,
// and the program prints how many of them this build has, so a mismatch
// shows up in the output.
var processNames = []string{
	"/memory/classes/heap/objects:bytes",
	"/memory/classes/total:bytes",
	"/gc/heap/allocs:bytes",
	"/gc/heap/allocs:objects",
	"/gc/cycles/total:gc-cycles",
	"/sched/pauses/total/gc:seconds",
	"/cpu/classes/total:cpu-seconds",
	"/cpu/classes/idle:cpu-seconds",
	"/sched/goroutines:goroutines",
}

func main() {
	nfiles := flag.Int("files", 1000, "files in the source offset, for the range-bytes cost")
	nkeys := flag.Int("keys", 10000, "keys in the operator state, for the state-read cost")
	flag.Parse()
	if err := run(*nfiles, *nkeys); err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

func run(nfiles, nkeys int) error {
	fmt.Printf("single-run timings, not an A/B; GOMAXPROCS and other load affect them\n\n")

	// 1. The process read, twice per epoch.
	samples := make([]metrics.Sample, 0, len(processNames))
	known := map[string]bool{}
	for _, description := range metrics.All() {
		known[description.Name] = true
	}
	for _, name := range processNames {
		if known[name] {
			samples = append(samples, metrics.Sample{Name: name})
		}
	}
	metrics.Read(samples) // the first read allocates the histogram buckets
	per, calls := timeBlock(func() { metrics.Read(samples) })
	fmt.Printf("runtime/metrics read   %8s per call  (%d of %d names in this build, %d calls)\n",
		round(per), len(samples), len(processNames), calls)
	fmt.Printf("  per epoch: %s (one read at each end)\n\n", round(2*per))

	// 2. Asking a source what its last read covered, once per source per
	// epoch. The source counted the bytes while it read, so all this does
	// is check that the range is the one it read.
	fromOffset, toOffset := offsets(nfiles)
	var last readsize.Last
	last.Record(fromOffset, toOffset, 1<<20)
	if _, found := last.ReadBytes(fromOffset, toOffset); !found {
		return fmt.Errorf("the recorded read was not found")
	}
	per, calls = timeBlock(func() { last.ReadBytes(fromOffset, toOffset) })
	fmt.Printf("source read bytes      %8s per call  (%d files in the offset, %d calls)\n", round(per), nfiles, calls)
	fmt.Printf("  per epoch: %s per source\n\n", round(per))

	// 3. The state read, once per stateful node per epoch.
	node := loadedGroup(nkeys)
	sizer, ok1 := any(node).(dataflow.StateSizer)
	changer, ok2 := any(node).(dataflow.StateChanger)
	if !ok1 || !ok2 {
		return fmt.Errorf("the aggregate node does not report its state")
	}
	var sink int64
	per, calls = timeBlock(func() {
		updated, removed := changer.StateChanges()
		sink += int64(sizer.StateSize()) + updated + removed
	})
	fmt.Printf("node state read        %8s per call  (%d keys held, %d calls, sum %d)\n", round(per), nkeys, calls, sink)
	fmt.Printf("  per epoch: %s per stateful node\n", round(per))
	return nil
}

// timeBlock returns the time one call takes and how many calls were timed,
// doubling the block until it lasts at least minBlock.
func timeBlock(call func()) (time.Duration, int) {
	for n := 1024; ; n *= 2 {
		start := time.Now()
		for range n {
			call()
		}
		if elapsed := time.Since(start); elapsed >= minBlock {
			return elapsed / time.Duration(n), n
		}
	}
}

func round(duration time.Duration) string {
	switch {
	case duration >= time.Millisecond:
		return duration.Round(time.Microsecond).String()
	case duration >= time.Microsecond:
		return duration.Round(10 * time.Nanosecond).String()
	}
	return duration.String()
}

// offsets returns the offsets of an epoch that read one new file out of
// that many files.
func offsets(files int) (fromOffset, toOffset []byte) {
	type entry struct {
		Key  string `json:"key"`
		Size int64  `json:"size"`
	}
	type doc struct {
		Files []entry `json:"files"`
	}
	var listing doc
	for i := range files {
		listing.Files = append(listing.Files, entry{Key: fmt.Sprintf("day-%08d.json", i), Size: int64(4096 + i)})
	}
	toOffset, _ = json.Marshal(listing)
	listing.Files = listing.Files[:files-1]
	fromOffset, _ = json.Marshal(listing)
	return fromOffset, toOffset
}

// loadedGroup returns an aggregate node holding that many keys, as a
// long-running pipeline's state would be.
func loadedGroup(keys int) dataflow.Node {
	graph := dataflow.NewGraph("metricscost", 1)
	src := dataflow.NewSource("rows",
		func(context.Context, []byte) ([]byte, error) { return nil, nil },
		func(context.Context, []byte, []byte) (zset.Batch[int64], error) { return nil, nil })
	sourceID := graph.Add(src)
	node := dataflow.NewGroup(sourceID,
		func(row int64) int64 { return row },
		dataflow.Agg[int64, int64, int64]{
			Add:    func(acc, row int64, weight int64) int64 { return acc + row*weight },
			Result: func(acc, count int64) (int64, error) { return acc, nil },
		},
		func(key, value int64) int64 { return key })
	graph.Add(node)

	batch := make(zset.Batch[int64], keys)
	for i := range keys {
		batch[i] = zset.Change[int64]{Row: int64(i), Weight: 1}
	}
	if _, err := graph.Exec(context.Background(), map[dataflow.NodeID]any{sourceID: batch}); err != nil {
		panic(err)
	}
	return node
}
