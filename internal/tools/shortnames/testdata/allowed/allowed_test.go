package allowed

import "testing"

// The three testing parameters are the only short names a test file adds to
// the list, and only when their type is the matching testing type.

func TestCounter(t *testing.T) {
	if counter(3) != 3+3 {
		t.Fatal("counter")
	}
}

func BenchmarkCounter(b *testing.B) {
	for i := 0; i < b.N; i++ {
		counter(3)
	}
}

func FuzzCounter(f *testing.F) {
	f.Add(3)
	f.Fuzz(func(t *testing.T, limit int) {
		counter(limit)
	})
}
