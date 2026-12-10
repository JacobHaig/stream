package spine

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"testing"
)

// build writes a spine from a fixed sequence of changes and returns the
// bytes of every run file it ends up with, by file name.
func build(t *testing.T, dir string, opt Options, changes, keys, rows, groups, perEpoch int) map[string][]byte {
	t.Helper()
	s, err := Open(dir, opt)
	if err != nil {
		t.Fatal(err)
	}
	epoch := uint64(0)
	for i := range changes {
		if err := s.Add(gen(17, i, keys, rows, groups)); err != nil {
			t.Fatal(err)
		}
		if i%perEpoch == perEpoch-1 {
			epoch++
			if err := s.Checkpoint(epoch); err != nil {
				t.Fatal(err)
			}
		}
	}
	epoch++
	if err := s.Checkpoint(epoch); err != nil {
		t.Fatal(err)
	}
	names := s.Files()
	s.Close()
	out := map[string][]byte{}
	for _, n := range names {
		b, err := os.ReadFile(filepath.Join(dir, runsDir, n))
		if err != nil {
			t.Fatal(err)
		}
		out[n] = b
	}
	m, err := os.ReadFile(filepath.Join(dir, manifestName(epoch)))
	if err != nil {
		t.Fatal(err)
	}
	out["manifest"] = m
	return out
}

// AGENTS.md rule 10 says output must not depend on the number of cores. For
// the spine that means the run files themselves: the same changes must give
// byte-identical runs at any GOMAXPROCS, because in phase 2 two machines
// must be able to produce the same run for the same key groups.
//
// It holds by construction, not by luck: the write path is one goroutine,
// a run's bytes are a function only of the entries given to it, and the
// write buffer's consolidation adds weights, which does not depend on the
// order the sort leaves equal triples in.
func TestRunsAreByteIdenticalAtAnyGOMAXPROCS(t *testing.T) {
	opt := Options{MemBudget: 24 << 10, BlockSize: 512, Fanout: 3, Groups: 128, KeepManifests: 2}
	const (
		changes  = 60000
		keys     = 900
		rows     = 7
		groups   = 128
		perEpoch = 7000
	)
	old := runtime.GOMAXPROCS(1)
	defer runtime.GOMAXPROCS(old)

	runtime.GOMAXPROCS(1)
	one := build(t, t.TempDir(), opt, changes, keys, rows, groups, perEpoch)
	runtime.GOMAXPROCS(8)
	many := build(t, t.TempDir(), opt, changes, keys, rows, groups, perEpoch)

	oneNames := slices.Sorted(maps(one))
	manyNames := slices.Sorted(maps(many))
	if !slices.Equal(oneNames, manyNames) {
		t.Fatalf("GOMAXPROCS=1 wrote %v, GOMAXPROCS=8 wrote %v", oneNames, manyNames)
	}
	if len(oneNames) < 3 {
		t.Fatalf("only %d files were written; the test is not exercising compaction", len(oneNames))
	}
	for _, n := range oneNames {
		if !bytes.Equal(one[n], many[n]) {
			t.Fatalf("%s differs: %d bytes at GOMAXPROCS=1, %d at 8", n, len(one[n]), len(many[n]))
		}
	}
}

// maps yields a map's keys.
func maps(m map[string][]byte) func(func(string) bool) {
	return func(yield func(string) bool) {
		for k := range m {
			if !yield(k) {
				return
			}
		}
	}
}

// A key whose rows fill more than one block must come back whole. This is
// the case that a block search for the *last* block starting at the key
// silently loses.
func TestKeyAcrossManyBlocks(t *testing.T) {
	dir := t.TempDir()
	s, err := Open(dir, Options{MemBudget: 1 << 20, BlockSize: 128, Groups: 16})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	const n = 500
	for i := range n {
		if err := s.Add(Entry{Group: 1, Key: "hot", Row: fmt.Sprintf("r%06d", i), Weight: 1}); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.Add(Entry{Group: 1, Key: "aaa", Row: "r", Weight: 1}); err != nil {
		t.Fatal(err)
	}
	if err := s.Add(Entry{Group: 1, Key: "zzz", Row: "r", Weight: 1}); err != nil {
		t.Fatal(err)
	}
	if err := s.Checkpoint(1); err != nil {
		t.Fatal(err)
	}
	s.DropCache()
	got, err := s.Get(1, "hot")
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != n {
		t.Fatalf("Get returned %d rows for a key that spans blocks, want %d", len(got), n)
	}
	for _, k := range []string{"aaa", "zzz"} {
		b, err := s.Get(1, k)
		if err != nil {
			t.Fatal(err)
		}
		if len(b) != 1 {
			t.Fatalf("Get(%q) returned %d rows, want 1", k, len(b))
		}
	}
	if b, err := s.Get(1, "mmm"); err != nil || len(b) != 0 {
		t.Fatalf("Get of a missing key returned %v, %v", b, err)
	}
}
