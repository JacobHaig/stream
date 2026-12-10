package engine

import (
	"runtime/metrics"
	"time"
)

// Process metrics per epoch. A pipeline that is slow or failing is often
// slow because of the process it runs in, not because of its own work, and
// a dashboard in another process cannot see that process at all. So each
// committed epoch carries a reading of runtime/metrics in its event, which
// goes to the durable event log with everything else.
//
// The numbers are process-wide. When several pipelines run at once, each
// epoch reports what the whole process did over its own window, and the
// windows overlap. That is still the right thing to record: it is the
// evidence that a slow epoch was slow because the process was busy.

// the runtime/metrics this package reads. Names missing from this build
// are skipped, so an older or newer Go runtime still works.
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

// processSample is one reading of the process.
type processSample struct {
	at           time.Time
	heap         int64
	mapped       int64
	allocBytes   uint64  // counter since the process started
	allocObjects uint64  // counter
	gcCycles     uint64  // counter
	gcPause      float64 // counter, seconds
	cpuSeconds   float64 // counter, total minus idle
	goroutines   int64
}

// processReader reads runtime/metrics into a sample. One reader belongs to
// one runner, which reads it from its own goroutine, so it needs no lock.
// The sample slice is reused: metrics.Read fills the histogram buckets of
// the previous read instead of allocating new ones.
type processReader struct {
	samples []metrics.Sample
}

// newProcessReader returns a reader for the names this build knows.
func newProcessReader() *processReader {
	known := map[string]bool{}
	for _, d := range metrics.All() {
		known[d.Name] = true
	}
	r := &processReader{}
	for _, n := range processNames {
		if known[n] {
			r.samples = append(r.samples, metrics.Sample{Name: n})
		}
	}
	return r
}

// read takes a sample.
func (r *processReader) read() processSample {
	if r == nil || len(r.samples) == 0 {
		return processSample{at: time.Now()}
	}
	metrics.Read(r.samples)
	s := processSample{at: time.Now()}
	var cpuTotal, cpuIdle float64
	for i := range r.samples {
		v := r.samples[i].Value
		switch r.samples[i].Name {
		case "/memory/classes/heap/objects:bytes":
			s.heap = int64(uintValue(v))
		case "/memory/classes/total:bytes":
			s.mapped = int64(uintValue(v))
		case "/gc/heap/allocs:bytes":
			s.allocBytes = uintValue(v)
		case "/gc/heap/allocs:objects":
			s.allocObjects = uintValue(v)
		case "/gc/cycles/total:gc-cycles":
			s.gcCycles = uintValue(v)
		case "/sched/pauses/total/gc:seconds":
			s.gcPause = histogramTotal(v)
		case "/cpu/classes/total:cpu-seconds":
			cpuTotal = floatValue(v)
		case "/cpu/classes/idle:cpu-seconds":
			cpuIdle = floatValue(v)
		case "/sched/goroutines:goroutines":
			s.goroutines = int64(uintValue(v))
		}
	}
	s.cpuSeconds = max(cpuTotal-cpuIdle, 0)
	return s
}

// since returns the metrics of the window from start to this sample.
func (s processSample) since(start processSample) *EpochMetrics {
	m := &EpochMetrics{
		HeapBytes:    s.heap,
		MappedBytes:  s.mapped,
		AllocBytes:   int64(s.allocBytes - start.allocBytes),
		AllocObjects: int64(s.allocObjects - start.allocObjects),
		GCCycles:     int64(s.gcCycles - start.gcCycles),
		GCPauseNS:    int64((s.gcPause - start.gcPause) * 1e9),
		CPUSeconds:   max(s.cpuSeconds-start.cpuSeconds, 0),
		Goroutines:   s.goroutines,
	}
	return m
}

func uintValue(v metrics.Value) uint64 {
	if v.Kind() == metrics.KindUint64 {
		return v.Uint64()
	}
	return 0
}

func floatValue(v metrics.Value) float64 {
	if v.Kind() == metrics.KindFloat64 {
		return v.Float64()
	}
	return 0
}

// histogramTotal estimates the sum of a float64 histogram: each bucket's
// count times the middle of the bucket. The first and last buckets are
// open-ended, so they use their finite end.
func histogramTotal(v metrics.Value) float64 {
	if v.Kind() != metrics.KindFloat64Histogram {
		return 0
	}
	h := v.Float64Histogram()
	var total float64
	for i, c := range h.Counts {
		if c == 0 {
			continue
		}
		lo, hi := h.Buckets[i], h.Buckets[i+1]
		mid := (lo + hi) / 2
		switch {
		case lo < -1e300 || lo != lo:
			mid = hi
		case hi > 1e300:
			mid = lo
		}
		total += float64(c) * mid
	}
	return total
}
