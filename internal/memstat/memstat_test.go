package memstat

import "testing"

// Neither a Counter nor a Gauge may allocate: they are used to measure
// allocations, so an allocation of their own would be counted as the
// work's.
func TestReadingDoesNotAllocate(t *testing.T) {
	var counter Counter
	if allocs := testing.AllocsPerRun(100, func() {
		counter.Start()
		counter.Since()
	}); allocs != 0 {
		t.Errorf("a start and a read allocated %.0f objects, want 0", allocs)
	}
	var gauge Gauge
	if allocs := testing.AllocsPerRun(100, func() { gauge.Heap() }); allocs != 0 {
		t.Errorf("Heap allocated %.0f objects, want 0", allocs)
	}
	if allocs := testing.AllocsPerRun(100, func() { gauge.All() }); allocs != 0 {
		t.Errorf("All allocated %.0f objects, want 0", allocs)
	}
}

func TestCounterSeesAnAllocation(t *testing.T) {
	var counter Counter
	counter.Start()
	data := make([]byte, 1<<20)
	bytes, objects := counter.Since()
	if bytes < 1<<20 {
		t.Errorf("a 1 MiB allocation counted %d bytes", bytes)
	}
	if objects < 1 {
		t.Errorf("a 1 MiB allocation counted %d objects", objects)
	}
	if len(data) != 1<<20 {
		t.Fatal("unreachable")
	}
}

func TestGaugeAll(t *testing.T) {
	var gauge Gauge
	_, heap, _, secs := gauge.All()
	if heap == 0 {
		t.Error("heap objects is 0")
	}
	if secs < 0 {
		t.Errorf("gc cpu seconds is %v", secs)
	}
}
