package spine

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// randomKeys returns count distinct random keys of random length, with
// their key groups.
func randomKeys(seed uint64, count int) ([]string, []uint16) {
	random := rand.New(rand.NewPCG(seed, 99))
	seen := map[string]bool{}
	keys := make([]string, 0, count)
	groups := make([]uint16, 0, count)
	for len(keys) < count {
		raw := make([]byte, 1+random.IntN(40))
		for index := range raw {
			raw[index] = byte(random.Uint32())
		}
		key := string(raw)
		if seen[key] {
			continue
		}
		seen[key] = true
		keys = append(keys, key)
		groups = append(groups, uint16(random.IntN(DefaultGroups)))
	}
	return keys, groups
}

// A filter must never rule out a key it was given: that would be a lookup
// that misses a row the spine holds. Its false-positive rate must be what
// bloom.go promises for the bits it spends.
func TestFilterNeverMissesAKeyItHolds(t *testing.T) {
	for _, count := range []int{1, 7, 1000, 50_000} {
		t.Run(fmt.Sprint(count), func(t *testing.T) {
			keys, groups := randomKeys(uint64(count), 2*count+100_000)
			held, heldGroups := keys[:count], groups[:count]
			filter := newBloomFilter(int64(count))
			for index, key := range held {
				filter.add(filterHash(heldGroups[index], key))
			}
			for index, key := range held {
				if !filter.mayContain(filterHash(heldGroups[index], key), bloomProbes) {
					t.Fatalf("key %d of %d (%q) is ruled out by the filter that holds it", index, count, key)
				}
			}
			passed := 0
			absent, absentGroups := keys[count:], groups[count:]
			for index, key := range absent {
				if filter.mayContain(filterHash(absentGroups[index], key), bloomProbes) {
					passed++
				}
			}
			// Ten bits a key and seven probes is 0.82%; the power-of-two
			// length only adds bits.
			if rate := float64(passed) / float64(len(absent)); rate > 0.0082*1.25 {
				t.Fatalf("false-positive rate %.4f%% over %d absent keys, want at most 0.82%%", 100*rate, len(absent))
			}
		})
	}
}

// A writer sizes its filter for an upper bound and folds it down. The
// folded filter must be, byte for byte, the filter built at the right size
// from the start, or a run's bytes would depend on the bound.
func TestFoldingMatchesBuildingAtSize(t *testing.T) {
	for _, count := range []int{1, 3, 640, 641, 10_000} {
		keys, groups := randomKeys(uint64(count)+7, count)
		direct := newBloomFilter(int64(count))
		oversized := newBloomFilter(int64(count) * 37)
		for index, key := range keys {
			hash := filterHash(groups[index], key)
			direct.add(hash)
			oversized.add(hash)
		}
		if folded := oversized.foldTo(int64(count)); !bytes.Equal(folded, direct) {
			t.Fatalf("%d keys: the folded filter (%d bytes) differs from the one built at size (%d bytes)", count, len(folded), len(direct))
		}
	}
}

// Over many runs, with retractions, a lookup of any key ever written must
// return exactly what the oracle holds, and the filters must have skipped
// runs along the way.
func TestLookupNeverMissesAPresentKeyAcrossRuns(t *testing.T) {
	store, err := Open(t.TempDir(), Options{MemBudget: 1 << 20, BlockSize: 512, Fanout: 6, Groups: 64})
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	want := oracle{}
	written := map[triple]bool{}
	for index := range 60_000 {
		entry := gen(23, index, 4000, 3, 64)
		if err := store.Add(entry); err != nil {
			t.Fatal(err)
		}
		want.add(entry)
		written[triple{group: entry.Group, key: entry.Key}] = true
		if index%2000 == 1999 {
			if err := store.Checkpoint(uint64(index / 2000)); err != nil {
				t.Fatal(err)
			}
		}
	}
	if runs := len(store.Files()); runs < 4 {
		t.Fatalf("the spine has %d runs, want several for this test to mean anything", runs)
	}
	checkLookups(t, store, want, written)
	if stats := store.Stats(); stats.RunsSkipped == 0 {
		t.Fatalf("no run was skipped over %d lookups (%d probed)", stats.Lookups, stats.RunsProbed)
	}
}

// The filter's bytes are a function of the keys a run holds: the same
// changes split into runs differently must compact into the same file.
func TestCompactedRunDoesNotDependOnHowRunsWereSplit(t *testing.T) {
	compacted := func(memBudget int64, fanout int) []byte {
		dir := t.TempDir()
		store, err := Open(dir, Options{MemBudget: memBudget, BlockSize: 1024, Fanout: fanout, Groups: 64})
		if err != nil {
			t.Fatal(err)
		}
		defer store.Close()
		for index := range 30_000 {
			if err := store.Add(gen(31, index, 3000, 4, 64)); err != nil {
				t.Fatal(err)
			}
		}
		if err := store.Compact(); err != nil {
			t.Fatal(err)
		}
		files := store.Files()
		if len(files) != 1 {
			t.Fatalf("compaction left %d runs", len(files))
		}
		data, err := os.ReadFile(filepath.Join(dir, runsDir, files[0]))
		if err != nil {
			t.Fatal(err)
		}
		return data
	}
	few := compacted(4<<20, 4)
	many := compacted(64<<10, 3)
	if !bytes.Equal(few, many) {
		t.Fatalf("the same changes compacted into different runs: %d and %d bytes", len(few), len(many))
	}
}

// writtenRun writes one run and returns its path.
func writtenRun(t *testing.T, dir string) string {
	t.Helper()
	store, err := Open(dir, Options{MemBudget: 1 << 20, BlockSize: 256, Groups: 16})
	if err != nil {
		t.Fatal(err)
	}
	for index := range 2000 {
		if err := store.Add(gen(9, index, 80, 4, 16)); err != nil {
			t.Fatal(err)
		}
	}
	if err := store.Checkpoint(1); err != nil {
		t.Fatal(err)
	}
	files := store.Files()
	store.Close()
	return filepath.Join(dir, runsDir, files[0])
}

func patchFile(t *testing.T, path string, patch func([]byte)) {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	patch(data)
	if err := os.WriteFile(path, data, 0o666); err != nil {
		t.Fatal(err)
	}
}

// A run of the format before the filter must be refused with an error that
// says so, not misread.
func TestVersionOneRunIsRefused(t *testing.T) {
	dir := t.TempDir()
	path := writtenRun(t, dir)
	patchFile(t, path, func(data []byte) { data[4] = 1 })
	_, err := Open(dir, Options{Groups: 16})
	if !errors.Is(err, ErrFormat) || !strings.Contains(err.Error(), "version 1") {
		t.Fatalf("opening a version 1 run gave %v, want a format error naming version 1", err)
	}
}

// A damaged filter could rule out a key the run holds, so it must be caught.
func TestCorruptFilterIsCaught(t *testing.T) {
	dir := t.TempDir()
	path := writtenRun(t, dir)
	patchFile(t, path, func(data []byte) {
		footer := data[len(data)-footerSize:]
		indexOffset := int(binary.LittleEndian.Uint64(footer[0:]))
		filterLength := int(binary.LittleEndian.Uint32(footer[16:]))
		data[indexOffset-filterLength] ^= 0xFF
	})
	_, err := Open(dir, Options{Groups: 16})
	if !errors.Is(err, ErrFormat) || !strings.Contains(err.Error(), "filter checksum") {
		t.Fatalf("opening a run with a damaged filter gave %v, want a filter checksum error", err)
	}
}

// Filters are held inside the block cache's budget, at most half of it. A
// run whose filter does not fit is probed without one, and lookups stay
// right. A writer's filter is given back when its run is closed, and
// closing the spine gives back the rest.
func TestFiltersStayInsideTheCacheBudget(t *testing.T) {
	const cacheBudget = 8 << 10
	store, err := Open(t.TempDir(), Options{MemBudget: 1 << 20, CacheBudget: cacheBudget, BlockSize: 512, Fanout: 64, Groups: 64})
	if err != nil {
		t.Fatal(err)
	}
	want := oracle{}
	written := map[triple]bool{}
	for index := range 40_000 {
		entry := gen(41, index, 5000, 2, 64)
		if err := store.Add(entry); err != nil {
			t.Fatal(err)
		}
		want.add(entry)
		written[triple{group: entry.Group, key: entry.Key}] = true
		if index%4000 == 3999 {
			if err := store.Checkpoint(uint64(index / 4000)); err != nil {
				t.Fatal(err)
			}
		}
	}
	if pinned := store.cache.pinned; pinned > cacheBudget/filterShare {
		t.Fatalf("filters hold %d bytes, over their %d-byte share of the cache", pinned, cacheBudget/filterShare)
	}
	withFilter, without, resident := 0, 0, int64(0)
	for _, level := range store.levels {
		for _, run := range level {
			if run.filter == nil {
				without++
			} else {
				withFilter++
			}
			resident += int64(len(run.filter))
		}
	}
	if pinned := store.cache.pinned; pinned != resident {
		t.Fatalf("the cache holds %d bytes for filters, but the open runs' filters are %d: a writer did not give its filter back", pinned, resident)
	}
	if withFilter == 0 || without == 0 {
		t.Fatalf("%d runs have a filter and %d do not, want some of each at this budget", withFilter, without)
	}
	checkLookups(t, store, want, written)
	store.Close()
	if pinned := store.cache.pinned; pinned != 0 {
		t.Fatalf("after Close the filters still hold %d bytes of the cache", pinned)
	}
}

// checkLookups looks up every key ever written, by (group, key) with no
// row, and compares each with the oracle's rows of that key.
func checkLookups(t *testing.T, store *Spine, want oracle, written map[triple]bool) {
	t.Helper()
	bags := map[triple][]Change{}
	for _, entry := range want.entries() {
		key := triple{group: entry.Group, key: entry.Key}
		bags[key] = append(bags[key], Change{Row: entry.Row, Weight: entry.Weight})
	}
	for key := range written {
		got, err := store.Get(key.group, key.key)
		if err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(got, bags[key]) {
			t.Fatalf("Get(%d, %q) = %v, want %v", key.group, key.key, got, bags[key])
		}
	}
}
