package replay

import (
	"sync"
	"time"

	"github.com/uhstray-io/stream/bench"
	"github.com/uhstray-io/stream/internal/memstat"
)

// StageNames are the steps of an epoch, in the order of BatchStat.Stages
// (see engine.StageEvent).
var StageNames = [...]string{"plan", "offset_log", "read", "compute", "audit", "write", "checkpoint"}

// sampler measures the cost of one update: CPU time of the process, CPU
// time of the garbage collector, what the update allocated, how many
// collections ran, and the peak heap, read every 2 ms.
type sampler struct {
	mu     sync.Mutex
	peak   uint64
	stop   chan struct{}
	done   sync.WaitGroup
	cpu0   time.Duration
	gccpu0 float64
	cycles uint64
	alloc  memstat.Counter
	gauge  memstat.Gauge
}

// startSample starts measuring an update.
func startSample() *sampler {
	sample := &sampler{stop: make(chan struct{})}
	_, sample.peak, sample.cycles, sample.gccpu0 = sample.gauge.All()
	sample.cpu0 = bench.CPUTime()
	sample.alloc.Start()
	sample.done.Go(func() {
		var gauge memstat.Gauge
		t := time.NewTicker(2 * time.Millisecond)
		defer t.Stop()
		for {
			select {
			case <-sample.stop:
				return
			case <-t.C:
				heap := gauge.Heap()
				sample.mu.Lock()
				sample.peak = max(sample.peak, heap)
				sample.mu.Unlock()
			}
		}
	})
	return sample
}

// end stops the sampler and records what the update cost in st.
func (s *sampler) end(st *BatchStat) {
	st.CPU = bench.CPUTime() - s.cpu0
	st.AllocBytes, st.AllocObjects = s.alloc.Since()
	live, heap, cycles, gccpu := s.gauge.All()
	// The GC's CPU time is an estimate the runtime updates at each cycle.
	st.GCCPU = time.Duration((gccpu - s.gccpu0) * float64(time.Second))
	st.GCCycles = cycles - s.cycles
	st.LiveHeap = live
	close(s.stop)
	s.done.Wait()
	s.mu.Lock()
	st.PeakHeap = max(s.peak, heap)
	s.mu.Unlock()
}
