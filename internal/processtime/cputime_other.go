//go:build !unix && !windows

package processtime

import (
	"runtime/metrics"
	"time"
)

// CPU retains the Go runtime estimate where no OS counter is available.
func CPU() time.Duration {
	samples := []metrics.Sample{{Name: "/cpu/classes/total:cpu-seconds"}, {Name: "/cpu/classes/idle:cpu-seconds"}}
	metrics.Read(samples)
	return time.Duration(max(0, samples[0].Value.Float64()-samples[1].Value.Float64()) * float64(time.Second))
}
