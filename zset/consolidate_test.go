package zset_test

import (
	"fmt"
	"math/rand/v2"
	"reflect"
	"runtime"
	"testing"

	"github.com/uhstray-io/stream/zset"
)

// strRow has the shape of row.Row: a struct around one string.
type strRow struct{ s string }

// TestConsolidateLargeMatchesMap checks the table path of Consolidate (large
// batches of string-shaped rows) against ConsolidateBy, which uses a map:
// the same rows, weights and order.
func TestConsolidateLargeMatchesMap(t *testing.T) {
	for _, procs := range []int{1, 3, 8} {
		prev := runtime.GOMAXPROCS(procs)
		consolidateLarge(t, procs)
		runtime.GOMAXPROCS(prev)
	}
}

// consolidateLarge is TestConsolidateLargeMatchesMap at one GOMAXPROCS.
// Batches from 1<<16 rows are consolidated on several cores.
func consolidateLarge(t *testing.T, procs int) {
	t.Helper()
	rng := rand.New(rand.NewPCG(3, 4))
	for _, n := range []int{300, 5000, 100_000, 300_000} {
		b := make(zset.Batch[strRow], n)
		s := make(zset.Batch[string], n)
		for i := range b {
			v := fmt.Sprintf("row-%d", rng.IntN(n/3+1))
			w := rng.Int64N(5) - 2
			b[i] = zset.Change[strRow]{Row: strRow{v}, Weight: w}
			s[i] = zset.Change[string]{Row: v, Weight: w}
		}
		want := zset.ConsolidateBy(b, func(r strRow) strRow { return r })
		if got := zset.Consolidate(b); !reflect.DeepEqual(got, want) {
			t.Fatalf("procs %d, n=%d: struct rows: table and map consolidation differ", procs, n)
		}
		wantS := zset.ConsolidateBy(s, func(r string) string { return r })
		if got := zset.Consolidate(s); !reflect.DeepEqual(got, wantS) {
			t.Fatalf("procs %d, n=%d: string rows: table and map consolidation differ", procs, n)
		}
	}
}

func BenchmarkConsolidate(b *testing.B) {
	rng := rand.New(rand.NewPCG(5, 6))
	in := make(zset.Batch[strRow], 1_000_000)
	for i := range in {
		in[i] = zset.Change[strRow]{Row: strRow{fmt.Sprintf("user-%07d,page-%d", rng.IntN(800_000), i%97)}, Weight: 1}
	}
	b.Run("table", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			zset.Consolidate(in)
		}
	})
	b.Run("map", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			zset.ConsolidateBy(in, func(r strRow) strRow { return r })
		}
	})
}
