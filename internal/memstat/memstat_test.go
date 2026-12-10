package memstat

import "testing"

// Neither a Counter nor a Gauge may allocate: they are used to measure
// allocations, so an allocation of their own would be counted as the
// work's.
func TestReadingDoesNotAllocate(t *testing.T) {
	var c Counter
	if n := testing.AllocsPerRun(100, func() {
		c.Start()
		c.Since()
	}); n != 0 {
		t.Errorf("a start and a read allocated %.0f objects, want 0", n)
	}
	var g Gauge
	if n := testing.AllocsPerRun(100, func() { g.Heap() }); n != 0 {
		t.Errorf("Heap allocated %.0f objects, want 0", n)
	}
	if n := testing.AllocsPerRun(100, func() { g.All() }); n != 0 {
		t.Errorf("All allocated %.0f objects, want 0", n)
	}
}

func TestCounterSeesAnAllocation(t *testing.T) {
	var c Counter
	c.Start()
	b := make([]byte, 1<<20)
	bytes, objects := c.Since()
	if bytes < 1<<20 {
		t.Errorf("a 1 MiB allocation counted %d bytes", bytes)
	}
	if objects < 1 {
		t.Errorf("a 1 MiB allocation counted %d objects", objects)
	}
	if len(b) != 1<<20 {
		t.Fatal("unreachable")
	}
}

func TestGaugeAll(t *testing.T) {
	var g Gauge
	_, heap, _, secs := g.All()
	if heap == 0 {
		t.Error("heap objects is 0")
	}
	if secs < 0 {
		t.Errorf("gc cpu seconds is %v", secs)
	}
}
