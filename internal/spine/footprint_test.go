package spine

import (
	"fmt"
	"path/filepath"
	"strings"
	"testing"
)

// Footprint is what a worker derives its runtime memory limit from, so it
// has to name every buffer the spine may hold at once and it has to be
// the same arithmetic however the options were filled in.
func TestFootprintCountsEveryBuffer(t *testing.T) {
	opt := Options{MemBudget: 64 << 20, CacheBudget: 32 << 20, BlockSize: 64 << 10, Fanout: 4, ScanBuffer: 1 << 20}
	want := int64(64<<20) + int64(32<<20) + int64(1<<20) + 6*int64(64<<10) + runWriteAhead
	if got := opt.Footprint(); got != want {
		t.Fatalf("footprint is %d, want %d", got, want)
	}
}

// The zero value is usable, so its footprint must be the footprint of the
// defaults and not zero.
func TestFootprintOfTheZeroValue(t *testing.T) {
	zero := Options{}
	if got, want := zero.Footprint(), zero.withDefaults().Footprint(); got != want {
		t.Fatalf("zero-value footprint is %d, want %d", got, want)
	}
	if zero.Footprint() <= 0 {
		t.Fatal("the zero value's footprint is not positive")
	}
}

// Each budget has to move the footprint by what it is worth, or a worker
// that raises one gets a limit that does not cover it.
func TestFootprintFollowsEachBudget(t *testing.T) {
	base := Options{MemBudget: 8 << 20, CacheBudget: 4 << 20, BlockSize: 4 << 10, Fanout: 4, ScanBuffer: 1 << 20}
	cases := []struct {
		name   string
		raised Options
		delta  int64
	}{
		{"write buffer", withMem(base, base.MemBudget+(1<<20)), 1 << 20},
		{"block cache", withCache(base, base.CacheBudget+(1<<20)), 1 << 20},
		{"scan buffer", withScan(base, base.ScanBuffer+(1<<20)), 1 << 20},
		{"fanout", withFanout(base, base.Fanout+1), int64(base.BlockSize)},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			if got := test.raised.Footprint() - base.Footprint(); got != test.delta {
				t.Fatalf("raising the %s moved the footprint by %d, want %d", test.name, got, test.delta)
			}
		})
	}
}

func withMem(opt Options, bytes int64) Options   { opt.MemBudget = bytes; return opt }
func withCache(opt Options, bytes int64) Options { opt.CacheBudget = bytes; return opt }
func withScan(opt Options, bytes int) Options    { opt.ScanBuffer = bytes; return opt }
func withFanout(opt Options, fanout int) Options { opt.Fanout = fanout; return opt }

// The read-ahead of a merge is split across the runs it reads, so a
// compaction over many runs reads ahead no further than a scan over one.
// Without this the footprint above is a guess: the spine would hold one
// scan buffer per run and the resident set would grow with the number of
// runs a level happened to hold.
func TestReadAheadIsSplitAcrossTheRuns(t *testing.T) {
	store := &Spine{opt: Options{ScanBuffer: 1 << 20, BlockSize: 64 << 10}.withDefaults()}
	budget, block := store.opt.ScanBuffer, store.opt.BlockSize
	for _, sources := range []int{0, 1, 2, 4, 16, 64, 1024} {
		ahead := store.readAhead(sources)
		// Each source needs a whole block, because a block is read whole
		// to check its checksum. Below that floor the budget is what
		// bounds the total.
		if floor := max(sources, 1) * block; ahead*max(sources, 1) > max(budget, floor) {
			t.Fatalf("%d sources read ahead %d bytes each, %d in total, over both the %d-byte budget and the %d-byte floor",
				sources, ahead, ahead*max(sources, 1), budget, floor)
		}
		if ahead < block {
			t.Fatalf("%d sources read ahead %d bytes each, below one %d-byte block", sources, ahead, block)
		}
	}
	// The whole point: more runs must not buy more read-ahead.
	if one, many := store.readAhead(1), store.readAhead(8); many > one {
		t.Fatalf("eight runs read ahead %d bytes each against %d for one", many, one)
	}
}

// A merge reads its sources through one reused block buffer each, so the
// entry it is about to yield stops being readable the moment a source
// steps to its next block. That happens in the middle of adding the
// weights of equal triples, so the sum has to survive it. Blocks here hold
// about one entry, and every run holds the same triples, which puts a
// block boundary inside every group of equal triples that is merged.
func TestMergeHoldsItsEntryAcrossBlocks(t *testing.T) {
	dir := t.TempDir()
	const (
		runs = 6
		keys = 40
		rows = 3
	)
	opt := Options{MemBudget: 1 << 10, BlockSize: 48, Fanout: runs + 1, Groups: 8, ScanBuffer: 4096}
	spine, err := Open(dir, opt)
	if err != nil {
		t.Fatal(err)
	}
	defer spine.Close()
	for range runs {
		for key := range keys {
			for row := range rows {
				entry := paddedEntry(key, row, 1, opt.Groups)
				if err := spine.Add(entry); err != nil {
					t.Fatal(err)
				}
			}
		}
		if err := spine.Checkpoint(uint64(1)); err != nil {
			t.Fatal(err)
		}
	}
	if err := spine.Compact(); err != nil {
		t.Fatal(err)
	}
	var seen int
	for entry, err := range spine.ScanAll() {
		if err != nil {
			t.Fatal(err)
		}
		if entry.Weight != runs {
			t.Fatalf("%v has weight %d, want %d", entry, entry.Weight, runs)
		}
		if !strings.HasPrefix(entry.Key, "key") || !strings.HasPrefix(entry.Row, "row") {
			t.Fatalf("entry %v does not hold its own key and row", entry)
		}
		if entry.Group != GroupOf(entry.Key, uint16(opt.Groups)) {
			t.Fatalf("%v is in group %d, want %d", entry, entry.Group, GroupOf(entry.Key, uint16(opt.Groups)))
		}
		seen++
	}
	if seen != keys*rows {
		t.Fatalf("scanned %d entries, want %d", seen, keys*rows)
	}
	for key := range keys {
		want := paddedEntry(key, 0, 0, opt.Groups)
		got, err := spine.Weight(want.Group, want.Key, want.Row)
		if err != nil {
			t.Fatal(err)
		}
		if got != runs {
			t.Fatalf("%s/%s has weight %d, want %d", want.Key, want.Row, got, runs)
		}
	}
	if left, err := filepath.Glob(filepath.Join(dir, runsDir, "*.run")); err != nil || len(left) == 0 {
		t.Fatalf("the compacted spine has %d run files (%v)", len(left), err)
	}
}

// paddedEntry is one entry with a key and row long enough to cross the tiny
// blocks the merge test uses.
func paddedEntry(key, row int, weight int64, groups int) Entry {
	name := fmt.Sprintf("key%04d", key)
	return Entry{
		Group:  GroupOf(name, uint16(groups)),
		Key:    name,
		Row:    fmt.Sprintf("row%04d%s", row, strings.Repeat("x", 12)),
		Weight: weight,
	}
}
