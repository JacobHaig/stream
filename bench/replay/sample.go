package replay

import (
	"runtime/metrics"
	"sync"
	"time"

	"github.com/uhstray-io/stream/bench"
)

// StageNames are the steps of an epoch, in the order of BatchStat.Stages
// (see engine.StageEvent).
var StageNames = [...]string{"plan", "read", "compute", "write", "checkpoint"}

// sampler measures the cost of one update: CPU time of the process, CPU
// time of the garbage collector, and the peak heap, read every 2 ms.
type sampler struct {
	mu     sync.Mutex
	peak   uint64
	stop   chan struct{}
	done   sync.WaitGroup
	cpu0   time.Duration
	gccpu0 float64
}

var heapMetric = "/memory/classes/heap/objects:bytes"
var gcCPUMetric = "/cpu/classes/gc/total:cpu-seconds"

func readMetric(name string) metrics.Value {
	s := []metrics.Sample{{Name: name}}
	metrics.Read(s)
	return s[0].Value
}

// startSample starts measuring an update.
func startSample() *sampler {
	s := &sampler{stop: make(chan struct{}), peak: readMetric(heapMetric).Uint64()}
	s.cpu0, s.gccpu0 = bench.CPUTime(), readMetric(gcCPUMetric).Float64()
	s.done.Go(func() {
		t := time.NewTicker(2 * time.Millisecond)
		defer t.Stop()
		for {
			select {
			case <-s.stop:
				return
			case <-t.C:
				h := readMetric(heapMetric).Uint64()
				s.mu.Lock()
				s.peak = max(s.peak, h)
				s.mu.Unlock()
			}
		}
	})
	return s
}

// end stops the sampler and records what the update cost in st.
func (s *sampler) end(st *BatchStat) {
	st.CPU = bench.CPUTime() - s.cpu0
	// The GC's CPU time is an estimate the runtime updates at each cycle.
	st.GCCPU = time.Duration((readMetric(gcCPUMetric).Float64() - s.gccpu0) * float64(time.Second))
	close(s.stop)
	s.done.Wait()
	s.mu.Lock()
	st.PeakHeap = max(s.peak, readMetric(heapMetric).Uint64())
	s.mu.Unlock()
}
