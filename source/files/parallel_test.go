package files

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"runtime"
	"slices"
	"testing"
	"time"
)

// A model of decoding files whose schema evolves: unit i, started from
// state s, outputs (i, s); it moves the state to s+1 when bump[i], and it
// fails when fail[i] is the state it started from.
type orderedModel struct {
	bump  []bool
	fail  []int // -1: never
	delay []time.Duration
}

func (m orderedModel) decode(_ context.Context, i, from int) unitResult[int, string] {
	time.Sleep(m.delay[i])
	if m.fail[i] == from {
		return unitResult[int, string]{err: fmt.Errorf("unit %d failed from state %d", i, from)}
	}
	end := from
	if m.bump[i] {
		end++
	}
	return unitResult[int, string]{out: fmt.Sprintf("%d@%d", i, from), end: end}
}

func (m orderedModel) run(t *testing.T, workers, window int, budget int64, alone bool) ([]string, int, error) {
	t.Helper()
	var got []string
	cfg := orderedConfig{workers: workers, window: window, budget: budget, cost: func(int) int64 { return 10 }, firstAlone: alone}
	end, err := decodeOrdered(t.Context(), len(m.bump), cfg, 0, func(a, b int) bool { return a == b }, m.decode,
		func(i int, out string) error {
			if want := fmt.Sprintf("%d@", i); out[:len(want)] != want {
				t.Fatalf("accepted %q for unit %d", out, i)
			}
			got = append(got, out)
			return nil
		})
	return got, end, err
}

// The parallel decode accepts exactly what the sequential decode gives:
// the same outputs in order, the same final state and the same first
// error, for any pattern of state changes and failures.
func TestDecodeOrderedMatchesSequential(t *testing.T) {
	before := runtime.NumGoroutine()
	rng := rand.New(rand.NewPCG(1, 2))
	for trial := range 300 {
		n := rng.IntN(40)
		m := orderedModel{bump: make([]bool, n), fail: make([]int, n), delay: make([]time.Duration, n)}
		pBump := []float64{0, 0.05, 0.3, 1}[trial%4]
		for i := range n {
			m.bump[i] = rng.Float64() < pBump
			m.fail[i] = -1
			if rng.IntN(60) == 0 {
				m.fail[i] = rng.IntN(4) // fails only from that state
			}
			m.delay[i] = time.Duration(rng.IntN(200)) * time.Microsecond
		}
		want, wantEnd, wantErr := m.run(t, 1, 1, 0, false)
		for _, cfg := range []struct {
			workers, window int
			budget          int64
			alone           bool
		}{{2, 2, 0, false}, {4, 16, 0, true}, {8, 32, 0, false}, {8, 3, 25, true}, {16, 64, 10, false}} {
			got, end, err := m.run(t, cfg.workers, cfg.window, cfg.budget, cfg.alone)
			if fmt.Sprint(err) != fmt.Sprint(wantErr) {
				t.Fatalf("trial %d %+v: error %v, sequential %v", trial, cfg, err, wantErr)
			}
			if !slices.Equal(got, want) {
				t.Fatalf("trial %d %+v: accepted\n%v\nsequential\n%v", trial, cfg, got, want)
			}
			if wantErr == nil && end != wantEnd {
				t.Fatalf("trial %d %+v: end state %d, sequential %d", trial, cfg, end, wantEnd)
			}
		}
	}
	waitGoroutines(t, before)
}

// An error from accept stops the work, and a canceled context stops it
// too; no goroutine is left behind.
func TestDecodeOrderedStops(t *testing.T) {
	before := runtime.NumGoroutine()
	n := 50
	m := orderedModel{bump: make([]bool, n), fail: make([]int, n), delay: make([]time.Duration, n)}
	for i := range n {
		m.fail[i] = -1
		m.delay[i] = time.Millisecond
	}
	stop := errors.New("stop")
	cfg := orderedConfig{workers: 8, window: 32}
	_, err := decodeOrdered(t.Context(), n, cfg, 0, func(a, b int) bool { return a == b }, m.decode,
		func(i int, _ string) error {
			if i == 5 {
				return stop
			}
			return nil
		})
	if !errors.Is(err, stop) {
		t.Fatalf("got %v, want the accept error", err)
	}

	ctx, cancel := context.WithCancel(t.Context())
	accepted := 0
	_, err = decodeOrdered(ctx, n, cfg, 0, func(a, b int) bool { return a == b }, m.decode,
		func(i int, _ string) error {
			accepted++
			if i == 3 {
				cancel()
			}
			return nil
		})
	if !errors.Is(err, context.Canceled) || accepted >= n {
		t.Fatalf("got %v after %d units, want context.Canceled", err, accepted)
	}
	waitGoroutines(t, before)
}

// One large JSON Lines file in an epoch is split into parts, at line
// starts; many files, or a CSV file, are not.
func TestUnits(t *testing.T) {
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(8))
	parts := func(f Format, sizes ...int64) []int {
		var files []fileEntry
		for i, n := range sizes {
			files = append(files, fileEntry{Key: fmt.Sprint(i), Size: n})
		}
		var out []int
		for _, u := range (&RowsSource{format: f}).units(files, false) {
			if u.part == 0 {
				out = append(out, u.parts)
			}
		}
		return out
	}
	for _, c := range []struct {
		f     Format
		sizes []int64
		want  []int
	}{
		{JSON, []int64{2_200_000}, []int{8}},
		{JSON, []int64{2_200_000, 100}, []int{8, 1}},
		{JSON, []int64{400_000}, []int{1}},
		{CSV, []int64{2_200_000}, []int{1}},
		{JSON, slices.Repeat([]int64{2_200_000}, 8), slices.Repeat([]int{1}, 8)},
	} {
		if got := parts(c.f, c.sizes...); !slices.Equal(got, c.want) {
			t.Errorf("%s %v: parts %v, want %v", c.f.Name, c.sizes, got, c.want)
		}
	}

	data := []byte("ab\ncd\n\nlong line\n")
	for x, want := range []int{0, 3, 3, 3, 6, 6, 6, 7, 17, 17, 17, 17, 17, 17, 17, 17, 17, 17} {
		if got := lineStart(data, x); got != want {
			t.Errorf("lineStart(%d) = %d, want %d", x, got, want)
		}
	}
}

func waitGoroutines(t *testing.T, want int) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for runtime.NumGoroutine() > want {
		if time.Now().After(deadline) {
			t.Fatalf("%d goroutines, want at most %d", runtime.NumGoroutine(), want)
		}
		time.Sleep(time.Millisecond)
	}
}
