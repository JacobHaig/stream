package bind_test

import (
	"runtime/metrics"
	"testing"
	"time"
)

// Track heap objects across setup and the measured update. Keep sampling
// outside the hot loop and include the final reading even on short runs.
func sampleHeap(bench *testing.B) func() {
	stop := make(chan struct{})
	result := make(chan uint64)
	go func() {
		ticker := time.NewTicker(2 * time.Millisecond)
		defer ticker.Stop()
		samples := []metrics.Sample{{Name: "/memory/classes/heap/objects:bytes"}}
		var peak uint64
		read := func() { metrics.Read(samples); peak = max(peak, samples[0].Value.Uint64()) }
		for {
			select {
			case <-ticker.C:
				read()
			case <-stop:
				read()
				result <- peak
				return
			}
		}
	}()
	return func() { close(stop); bench.ReportMetric(float64(<-result), "peak-B") }
}
