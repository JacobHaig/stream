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
	takenAt      time.Time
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
	for _, description := range metrics.All() {
		known[description.Name] = true
	}
	reader := &processReader{}
	for _, name := range processNames {
		if known[name] {
			reader.samples = append(reader.samples, metrics.Sample{Name: name})
		}
	}
	return reader
}

// read takes a sample.
func (reader *processReader) read() processSample {
	if reader == nil || len(reader.samples) == 0 {
		return processSample{takenAt: time.Now()}
	}
	metrics.Read(reader.samples)
	sample := processSample{takenAt: time.Now()}
	var cpuTotal, cpuIdle float64
	for i := range reader.samples {
		value := reader.samples[i].Value
		switch reader.samples[i].Name {
		case "/memory/classes/heap/objects:bytes":
			sample.heap = int64(uintValue(value))
		case "/memory/classes/total:bytes":
			sample.mapped = int64(uintValue(value))
		case "/gc/heap/allocs:bytes":
			sample.allocBytes = uintValue(value)
		case "/gc/heap/allocs:objects":
			sample.allocObjects = uintValue(value)
		case "/gc/cycles/total:gc-cycles":
			sample.gcCycles = uintValue(value)
		case "/sched/pauses/total/gc:seconds":
			sample.gcPause = histogramTotal(value)
		case "/cpu/classes/total:cpu-seconds":
			cpuTotal = floatValue(value)
		case "/cpu/classes/idle:cpu-seconds":
			cpuIdle = floatValue(value)
		case "/sched/goroutines:goroutines":
			sample.goroutines = int64(uintValue(value))
		}
	}
	sample.cpuSeconds = max(cpuTotal-cpuIdle, 0)
	return sample
}

// since returns the metrics of the window from start to this sample.
func (sample processSample) since(start processSample) *EpochMetrics {
	return &EpochMetrics{
		HeapBytes:    sample.heap,
		MappedBytes:  sample.mapped,
		AllocBytes:   int64(sample.allocBytes - start.allocBytes),
		AllocObjects: int64(sample.allocObjects - start.allocObjects),
		GCCycles:     int64(sample.gcCycles - start.gcCycles),
		GCPauseNS:    int64((sample.gcPause - start.gcPause) * 1e9),
		CPUSeconds:   max(sample.cpuSeconds-start.cpuSeconds, 0),
		Goroutines:   sample.goroutines,
	}
}

func uintValue(value metrics.Value) uint64 {
	if value.Kind() == metrics.KindUint64 {
		return value.Uint64()
	}
	return 0
}

func floatValue(value metrics.Value) float64 {
	if value.Kind() == metrics.KindFloat64 {
		return value.Float64()
	}
	return 0
}

// histogramTotal estimates the sum of a float64 histogram: each bucket's
// count times the middle of the bucket. The first and last buckets are
// open-ended, so they use their finite end.
func histogramTotal(value metrics.Value) float64 {
	if value.Kind() != metrics.KindFloat64Histogram {
		return 0
	}
	histogram := value.Float64Histogram()
	var total float64
	for i, count := range histogram.Counts {
		if count == 0 {
			continue
		}
		low, high := histogram.Buckets[i], histogram.Buckets[i+1]
		mid := (low + high) / 2
		switch {
		case low < -1e300 || low != low:
			mid = high
		case high > 1e300:
			mid = low
		}
		total += float64(count) * mid
	}
	return total
}
