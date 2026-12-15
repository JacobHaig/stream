package spine

import (
	"fmt"
	"testing"
)

// BenchmarkGetAcrossRuns measures a point lookup in a spine of many runs,
// each holding its own keys, so a key lives in one run and every other run
// is a probe that finds nothing. Fanout is above the run count, so no run
// is merged away. The cache holds every block: what is timed is the work
// of probing a run, not the disk.
//
// probes/op is the blocks a lookup asked the cache for, hit or miss. It is
// exact, so it compares two builds without a quiet machine.
func BenchmarkGetAcrossRuns(b *testing.B) {
	for _, runs := range []int{8, 32} {
		store := benchSpine(b, runs)
		for _, present := range []bool{true, false} {
			name := fmt.Sprintf("runs=%d/present=%v", runs, present)
			b.Run(name, func(b *testing.B) { benchLookups(b, store, runs, present) })
		}
		store.Close()
	}
}

const (
	benchKeysPerRun = 2000
	benchRowsPerKey = 2
	benchGroups     = 4096
)

func benchKey(run, index int) string { return fmt.Sprintf("key-%04d-%06d", run, index) }

// benchSpine writes runs runs of benchKeysPerRun keys each.
func benchSpine(b *testing.B, runs int) *Spine {
	b.Helper()
	store, err := Open(b.TempDir(), Options{MemBudget: 64 << 20, CacheBudget: 256 << 20, Fanout: runs + 1, Groups: benchGroups})
	if err != nil {
		b.Fatal(err)
	}
	for run := range runs {
		for index := range benchKeysPerRun {
			key := benchKey(run, index)
			group := GroupOf(key, benchGroups)
			for row := range benchRowsPerKey {
				entry := Entry{Group: group, Key: key, Row: fmt.Sprintf("row-%02d-%s", row, key), Weight: 1}
				if err := store.Add(entry); err != nil {
					b.Fatal(err)
				}
			}
		}
		if err := store.Checkpoint(uint64(run + 1)); err != nil {
			b.Fatal(err)
		}
	}
	if got := store.Runs(); len(got) != 1 || got[0] != runs {
		b.Fatalf("runs per level are %v, want %d at level 0", got, runs)
	}
	return store
}

// benchLookups looks up keys that are present, one run each, or absent.
// The keys are made before the timer starts, so the timed loop is Get.
func benchLookups(b *testing.B, store *Spine, runs int, present bool) {
	const distinct = 4096
	keys := make([]string, distinct)
	groups := make([]uint16, distinct)
	for index := range keys {
		if present {
			keys[index] = benchKey(index%runs, (index*7919)%benchKeysPerRun)
		} else {
			keys[index] = benchKey(runs+index%runs, index)
		}
		groups[index] = GroupOf(keys[index], benchGroups)
	}
	for index := range keys {
		if _, err := store.Get(groups[index], keys[index]); err != nil {
			b.Fatal(err)
		}
	}
	before := store.Stats()
	b.ReportAllocs()
	b.ResetTimer()
	for iteration := 0; iteration < b.N; iteration++ {
		slot := iteration % distinct
		changes, err := store.Get(groups[slot], keys[slot])
		if err != nil {
			b.Fatal(err)
		}
		if present != (len(changes) == benchRowsPerKey) {
			b.Fatalf("%q holds %d rows, present=%v", keys[slot], len(changes), present)
		}
	}
	b.StopTimer()
	after := store.Stats()
	probes := (after.CacheHits + after.CacheMisses) - (before.CacheHits + before.CacheMisses)
	b.ReportMetric(float64(probes)/float64(b.N), "probes/op")
}
