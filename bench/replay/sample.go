package replay

import (
	"sync"
	"time"

	"github.com/uhstray-io/stream/bench"
	"github.com/uhstray-io/stream/internal/memstat"
)

// StageNames are the steps of an epoch, in the order of BatchStat.Stages
// (see engine.StageEvent).
var StageNames = [...]string{"plan", "read", "compute", "write", "checkpoint"}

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
	s := &sampler{stop: make(chan struct{})}
	_, s.peak, s.cycles, s.gccpu0 = s.gauge.All()
	s.cpu0 = bench.CPUTime()
	s.alloc.Start()
	s.done.Go(func() {
		var g memstat.Gauge
		t := time.NewTicker(2 * time.Millisecond)
		defer t.Stop()
		for {
			select {
			case <-s.stop:
				return
			case <-t.C:
				h := g.Heap()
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
