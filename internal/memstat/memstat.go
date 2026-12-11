// Package memstat reads the Go runtime's memory and collector counters,
// so that the harnesses in bench/ can say what a piece of work allocated.
//
// Two limits come with the counters. They are the whole process's, so a
// figure for a span of work is only that work's while nothing else in the
// process allocates at the same time: the harnesses that use this run one
// pipeline at a time, and measure a node's allocations only with the
// graph's parallelism at 1. And the runtime moves them a span (8 KiB) at
// a time per size class per processor, so a span of work that allocated a
// few hundred bytes can report 0. Over a batch of thousands of rows the
// lag is noise; over a handful of rows it is the whole figure.
package memstat

import "runtime/metrics"

// The metric names this package reads.
const (
	allocsBytes   = "/gc/heap/allocs:bytes"
	allocsObjects = "/gc/heap/allocs:objects"
	liveBytes     = "/gc/heap/live:bytes"
	heapObjects   = "/memory/classes/heap/objects:bytes"
	gcCycles      = "/gc/cycles/total:gc-cycles"
	gcSeconds     = "/cpu/classes/gc/total:cpu-seconds"
)

// A Counter measures what one span of work allocated. Start begins the
// span and Since ends it; a Counter may be started again. Reading the
// counters allocates nothing, so a Counter does not disturb what it
// measures.
//
// The zero Counter is ready to use. It is not safe for concurrent use.
type Counter struct {
	samples        [2]metrics.Sample
	bytes, objects uint64
}

func (counter *Counter) read() (bytes, objects uint64) {
	counter.samples[0].Name, counter.samples[1].Name = allocsBytes, allocsObjects
	metrics.Read(counter.samples[:])
	return counter.samples[0].Value.Uint64(), counter.samples[1].Value.Uint64()
}

// Start begins a span.
func (counter *Counter) Start() { counter.bytes, counter.objects = counter.read() }

// Since ends the span Start began and returns the heap bytes and objects
// allocated in it.
func (counter *Counter) Since() (bytes, objects uint64) {
	nowBytes, nowObjects := counter.read()
	return nowBytes - counter.bytes, nowObjects - counter.objects
}

// Allocs returns the heap bytes and objects the process has allocated
// since it started. Both only grow.
func (counter *Counter) Allocs() (bytes, objects uint64) { return counter.read() }

// A Gauge reads the memory and collector figures of the moment. Like
// Counter it allocates nothing, and is not safe for concurrent use.
//
// The zero Gauge is ready to use.
type Gauge struct {
	samples [4]metrics.Sample
}

// Heap returns the bytes of heap objects now, live and not yet collected.
// It is the figure a peak-heap sampler watches.
func (gauge *Gauge) Heap() uint64 {
	gauge.samples[0].Name = heapObjects
	metrics.Read(gauge.samples[:1])
	return gauge.samples[0].Value.Uint64()
}

// All returns the bytes of live heap objects at the last collection, the
// bytes of heap objects now (live and not yet collected), the number of
// completed collection cycles, and the CPU seconds the collector has used.
func (gauge *Gauge) All() (live, heap, cycles uint64, gcSecs float64) {
	gauge.samples[0].Name, gauge.samples[1].Name, gauge.samples[2].Name, gauge.samples[3].Name = liveBytes, heapObjects, gcCycles, gcSeconds
	metrics.Read(gauge.samples[:])
	return gauge.samples[0].Value.Uint64(), gauge.samples[1].Value.Uint64(), gauge.samples[2].Value.Uint64(), gauge.samples[3].Value.Float64()
}
