//go:build unix || windows

package observe

import (
	"runtime/debug"
	"testing"
	"time"
)

func TestProcessCPUAdvancesBetweenCollections(t *testing.T) {
	defer debug.SetGCPercent(debug.SetGCPercent(-1))
	reader := newRuntimeReader()
	start := reader.read()
	// Keep one core busy past the reader's cache interval and OS clock tick.
	for time.Since(start.at) < 150*time.Millisecond {
	}
	end := reader.read()
	if end.cpuSeconds <= start.cpuSeconds {
		t.Fatalf("CPU counter did not advance during busy interval: %v -> %v", start.cpuSeconds, end.cpuSeconds)
	}
}
