package spine

import (
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// The oracle is a plain map from a triple to its weight: the state the
// spine must hold, built from the same changes with no files and no
// merging. Every property test compares the two.
type triple struct {
	group uint16
	key   string
	row   string
}

type oracle map[triple]int64

func (o oracle) add(e Entry) {
	if e.Weight == 0 {
		return
	}
	t := triple{e.Group, e.Key, e.Row}
	w := o[t] + e.Weight
	if w == 0 {
		delete(o, t)
		return
	}
	o[t] = w
}

func (o oracle) clone() oracle {
	out := make(oracle, len(o))
	for k, v := range o {
		out[k] = v
	}
	return out
}

// entries returns the oracle in (group, key, row) order.
func (o oracle) entries() []Entry {
	out := make([]Entry, 0, len(o))
	for t, w := range o {
		out = append(out, Entry{Group: t.group, Key: t.key, Row: t.row, Weight: w})
	}
	slices.SortFunc(out, compare)
	return out
}

// bag returns the rows of one key, as Get returns them.
func (o oracle) bag(g uint16, key string) []Change {
	var out []Change
	for t, w := range o {
		if t.group == g && t.key == key {
			out = append(out, Change{Row: t.row, Weight: w})
		}
	}
	slices.SortFunc(out, func(a, b Change) int { return strings.Compare(a.Row, b.Row) })
	return out
}

// scanned reads every entry of a spine.
func scanned(t *testing.T, s *Spine) []Entry {
	t.Helper()
	var out []Entry
	for e, err := range s.ScanAll() {
		if err != nil {
			t.Fatalf("scan: %v", err)
		}
		out = append(out, Entry{Group: e.Group, Key: strings.Clone(e.Key), Row: strings.Clone(e.Row), Weight: e.Weight})
	}
	return out
}

func wantEntries(t *testing.T, got, want []Entry, what string) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("%s: %d entries, want %d", what, len(got), len(want))
	}
	for i := range got {
		if got[i] != want[i] {
			t.Fatalf("%s: entry %d is %v, want %v", what, i, got[i], want[i])
		}
	}
}

// gen is the deterministic change generator the property, determinism and
// crash tests share: change i of a seed is always the same change.
func gen(seed uint64, i int, keys, rows, groups int) Entry {
	r := rand.New(rand.NewPCG(seed, uint64(i)*2654435761+1))
	k := fmt.Sprintf("k%09d", r.IntN(keys))
	row := fmt.Sprintf("r%09d-%04d", r.IntN(rows), r.IntN(16))
	w := int64(1)
	switch r.IntN(10) {
	case 0, 1, 2:
		w = -1
	case 3:
		w = int64(r.IntN(5)) - 2
	}
	if w == 0 {
		w = 1
	}
	return Entry{Group: GroupOf(k, uint16(groups)), Key: k, Row: row, Weight: w}
}

func TestEmptySpine(t *testing.T) {
	dir := t.TempDir()
	s, err := Open(dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	if got := scanned(t, s); len(got) != 0 {
		t.Fatalf("a new spine holds %d entries", len(got))
	}
	if err := s.Checkpoint(1); err != nil {
		t.Fatal(err)
	}
	s.Close()
	s2, err := Open(dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer s2.Close()
	if s2.Epoch() != 1 {
		t.Fatalf("epoch %d after reopening, want 1", s2.Epoch())
	}
	if got := scanned(t, s2); len(got) != 0 {
		t.Fatalf("the reopened spine holds %d entries", len(got))
	}
}

// Z-set addition must drop a triple whose weight reaches zero, whether the
// cancelling changes meet in the write buffer or in a merge of two runs.
func TestZeroWeightsDropOutAcrossRuns(t *testing.T) {
	dir := t.TempDir()
	s, err := Open(dir, Options{MemBudget: 1, BlockSize: 64, Fanout: 2})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	// A checkpoint between the two changes puts them in different runs, so
	// they can only cancel in the merge.
	e := Entry{Group: 3, Key: "k", Row: "r", Weight: 1}
	if err := s.Add(e); err != nil {
		t.Fatal(err)
	}
	if err := s.Checkpoint(1); err != nil {
		t.Fatal(err)
	}
	e.Weight = -1
	if err := s.Add(e); err != nil {
		t.Fatal(err)
	}
	if err := s.Checkpoint(2); err != nil {
		t.Fatal(err)
	}
	if st := s.Stats(); st.RunsWritten < 2 || st.Compactions < 1 {
		t.Fatalf("%d runs written and %d compactions; the two changes must reach separate runs and cancel in a merge", st.RunsWritten, st.Compactions)
	}
	if got := scanned(t, s); len(got) != 0 {
		t.Fatalf("after +1 and -1 the spine holds %v", got)
	}
	bag, err := s.Get(3, "k")
	if err != nil {
		t.Fatal(err)
	}
	if len(bag) != 0 {
		t.Fatalf("Get returned %v, want nothing", bag)
	}
	if err := s.Compact(); err != nil {
		t.Fatal(err)
	}
	if got := scanned(t, s); len(got) != 0 {
		t.Fatalf("after compaction the spine holds %v", got)
	}
}

// A key group's sub-range must come back on its own, and in order.
func TestRangeByKeyGroup(t *testing.T) {
	dir := t.TempDir()
	s, err := Open(dir, Options{MemBudget: 4 << 10, BlockSize: 256, Fanout: 3, Groups: 64})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	o := oracle{}
	for i := range 20000 {
		e := gen(7, i, 500, 6, 64)
		if err := s.Add(e); err != nil {
			t.Fatal(err)
		}
		o.add(e)
	}
	if err := s.Checkpoint(1); err != nil {
		t.Fatal(err)
	}
	all := o.entries()
	for _, g := range []uint16{0, 1, 17, 63} {
		var want []Entry
		for _, e := range all {
			if e.Group == g {
				want = append(want, e)
			}
		}
		var got []Entry
		for e, err := range s.Scan(g, g) {
			if err != nil {
				t.Fatal(err)
			}
			got = append(got, Entry{Group: e.Group, Key: strings.Clone(e.Key), Row: strings.Clone(e.Row), Weight: e.Weight})
		}
		wantEntries(t, got, want, fmt.Sprintf("group %d", g))
	}
	var got []Entry
	for e, err := range s.Scan(10, 20) {
		if err != nil {
			t.Fatal(err)
		}
		got = append(got, Entry{Group: e.Group, Key: strings.Clone(e.Key), Row: strings.Clone(e.Row), Weight: e.Weight})
	}
	var want []Entry
	for _, e := range all {
		if e.Group >= 10 && e.Group <= 20 {
			want = append(want, e)
		}
	}
	wantEntries(t, got, want, "groups 10..20")
}

// Compaction must not change what the spine holds.
func TestCompactionKeepsTheZSet(t *testing.T) {
	dir := t.TempDir()
	s, err := Open(dir, Options{MemBudget: 2 << 10, BlockSize: 128, Fanout: 2, Groups: 32})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	o := oracle{}
	for i := range 30000 {
		e := gen(11, i, 300, 5, 32)
		if err := s.Add(e); err != nil {
			t.Fatal(err)
		}
		o.add(e)
	}
	if err := s.Checkpoint(1); err != nil {
		t.Fatal(err)
	}
	before := scanned(t, s)
	wantEntries(t, before, o.entries(), "before compaction")
	if err := s.Compact(); err != nil {
		t.Fatal(err)
	}
	if runs := s.Runs(); len(runs) != 1 || runs[0] != 1 {
		t.Fatalf("after Compact the levels are %v, want one run at level 0", runs)
	}
	wantEntries(t, scanned(t, s), before, "after compaction")
}

// The property test: random inserts, retractions, lookups, flushes,
// checkpoints and reopens against the map oracle.
func TestPropertyAgainstOracle(t *testing.T) {
	for seed := range 12 {
		t.Run(fmt.Sprintf("seed%d", seed), func(t *testing.T) {
			r := rand.New(rand.NewPCG(uint64(seed)+1, 0x5eed))
			dir := t.TempDir()
			groups := 1 << (3 + r.IntN(5))
			opt := Options{
				MemBudget:     int64(1<<10) << r.IntN(4),
				CacheBudget:   int64([]int{-1, 1 << 12, 1 << 16}[r.IntN(3)]),
				BlockSize:     64 << r.IntN(5),
				Fanout:        2 + r.IntN(3),
				Groups:        groups,
				KeepManifests: 1 + r.IntN(3),
			}
			s, err := Open(dir, opt)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { s.Close() }()
			live, committed := oracle{}, oracle{}
			keys, rows := 40+r.IntN(200), 3+r.IntN(6)
			epoch := uint64(0)
			n := 0
			for step := range 4000 {
				switch {
				case r.IntN(100) < 80:
					e := gen(uint64(seed), n, keys, rows, groups)
					n++
					if err := s.Add(e); err != nil {
						t.Fatalf("step %d: add: %v", step, err)
					}
					live.add(e)
				case r.IntN(100) < 60:
					k := fmt.Sprintf("k%09d", r.IntN(keys))
					g := GroupOf(k, uint16(groups))
					got, err := s.Get(g, k)
					if err != nil {
						t.Fatalf("step %d: get: %v", step, err)
					}
					want := live.bag(g, k)
					if len(got) != len(want) {
						t.Fatalf("step %d: Get(%d, %q) returned %d rows, want %d", step, g, k, len(got), len(want))
					}
					for i := range got {
						if got[i] != want[i] {
							t.Fatalf("step %d: Get(%d, %q) row %d is %v, want %v", step, g, k, i, got[i], want[i])
						}
					}
				case r.IntN(100) < 50:
					wantEntries(t, scanned(t, s), live.entries(), fmt.Sprintf("step %d: scan", step))
				case r.IntN(100) < 70:
					epoch++
					if err := s.Checkpoint(epoch); err != nil {
						t.Fatalf("step %d: checkpoint: %v", step, err)
					}
					committed = live.clone()
					wantEntries(t, scanned(t, s), live.entries(), fmt.Sprintf("step %d: after checkpoint", step))
				default:
					// Reopen without a checkpoint: the uncommitted
					// changes must be gone and the last checkpoint must
					// come back whole.
					s.Close()
					s, err = Open(dir, opt)
					if err != nil {
						t.Fatalf("step %d: reopen: %v", step, err)
					}
					live = committed.clone()
					if s.Epoch() != epoch {
						t.Fatalf("step %d: reopened at epoch %d, want %d", step, s.Epoch(), epoch)
					}
					wantEntries(t, scanned(t, s), live.entries(), fmt.Sprintf("step %d: after reopen", step))
				}
			}
			epoch++
			if err := s.Checkpoint(epoch); err != nil {
				t.Fatal(err)
			}
			wantEntries(t, scanned(t, s), live.entries(), "final")
			s.Close()
			s, err = Open(dir, opt)
			if err != nil {
				t.Fatal(err)
			}
			wantEntries(t, scanned(t, s), live.entries(), "final reopen")
			for key := range keys {
				k := fmt.Sprintf("k%09d", key)
				g := GroupOf(k, uint16(groups))
				got, err := s.Get(g, k)
				if err != nil {
					t.Fatal(err)
				}
				want := live.bag(g, k)
				if len(got) != len(want) {
					t.Fatalf("final Get(%d, %q): %d rows, want %d", g, k, len(got), len(want))
				}
				for i := range got {
					if got[i] != want[i] {
						t.Fatalf("final Get(%d, %q) row %d is %v, want %v", g, k, i, got[i], want[i])
					}
				}
			}
		})
	}
}

// A checkpoint must leave behind only the runs that the checkpoints it
// keeps name: no file of a crashed attempt and no run a compaction
// replaced two checkpoints ago.
func TestPruneKeepsOnlyLiveRuns(t *testing.T) {
	dir := t.TempDir()
	opt := Options{MemBudget: 1 << 10, BlockSize: 128, Fanout: 2, Groups: 16}
	s, err := Open(dir, opt)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	for i := range 20000 {
		if err := s.Add(gen(3, i, 100, 4, 16)); err != nil {
			t.Fatal(err)
		}
		if i%5000 == 4999 {
			if err := s.Checkpoint(uint64(i / 5000)); err != nil {
				t.Fatal(err)
			}
		}
	}
	if err := s.Checkpoint(99); err != nil {
		t.Fatal(err)
	}
	ents, err := os.ReadDir(filepath.Join(dir, runsDir))
	if err != nil {
		t.Fatal(err)
	}
	var onDisk []string
	for _, e := range ents {
		onDisk = append(onDisk, e.Name())
	}
	slices.Sort(onDisk)

	names, err := manifestNames(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(names) > opt.withDefaults().KeepManifests {
		t.Fatalf("%d manifests were kept, want at most %d", len(names), opt.withDefaults().KeepManifests)
	}
	live := map[string]bool{}
	for _, n := range names {
		m, err := readManifest(dir, n)
		if err != nil {
			t.Fatalf("a kept manifest does not read: %v", err)
		}
		for _, l := range m.Levels {
			for _, r := range l.Runs {
				live[r.File] = true
			}
		}
	}
	for _, f := range onDisk {
		if !live[f] {
			t.Fatalf("run %s is on disk but no kept checkpoint names it", f)
		}
	}
	for _, f := range s.Files() {
		if !slices.Contains(onDisk, f) {
			t.Fatalf("the spine holds run %s open but it is not on disk", f)
		}
	}
}

// A torn manifest must not be read; the checkpoint before it must be.
func TestTornManifestFallsBack(t *testing.T) {
	dir := t.TempDir()
	opt := Options{MemBudget: 1 << 10, BlockSize: 128, Groups: 16} // the default keeps enough for the fallback
	s, err := Open(dir, opt)
	if err != nil {
		t.Fatal(err)
	}
	o := oracle{}
	for i := range 2000 {
		e := gen(5, i, 50, 4, 16)
		if err := s.Add(e); err != nil {
			t.Fatal(err)
		}
		o.add(e)
	}
	if err := s.Checkpoint(1); err != nil {
		t.Fatal(err)
	}
	at1 := o.clone()
	for i := 2000; i < 3000; i++ {
		e := gen(5, i, 50, 4, 16)
		if err := s.Add(e); err != nil {
			t.Fatal(err)
		}
		o.add(e)
	}
	if err := s.Checkpoint(2); err != nil {
		t.Fatal(err)
	}
	s.Close()
	path := filepath.Join(dir, manifestName(2))
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, data[:len(data)-7], 0o666); err != nil {
		t.Fatal(err)
	}
	s2, err := Open(dir, opt)
	if err != nil {
		t.Fatal(err)
	}
	defer s2.Close()
	if s2.Epoch() != 1 {
		t.Fatalf("opened at epoch %d, want 1", s2.Epoch())
	}
	wantEntries(t, scanned(t, s2), at1.entries(), "after a torn manifest")
}

// A run whose bytes are damaged must be reported, not read as data.
func TestCorruptBlockIsCaught(t *testing.T) {
	dir := t.TempDir()
	s, err := Open(dir, Options{MemBudget: 1 << 20, BlockSize: 256, Groups: 16})
	if err != nil {
		t.Fatal(err)
	}
	for i := range 5000 {
		if err := s.Add(gen(9, i, 80, 4, 16)); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.Checkpoint(1); err != nil {
		t.Fatal(err)
	}
	files := s.Files()
	s.Close()
	path := filepath.Join(dir, runsDir, files[0])
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	data[headerSize+10] ^= 0xFF
	if err := os.WriteFile(path, data, 0o666); err != nil {
		t.Fatal(err)
	}
	s2, err := Open(dir, Options{MemBudget: 1 << 20, BlockSize: 256, Groups: 16})
	if err != nil {
		t.Fatal(err)
	}
	defer s2.Close()
	var scanErr error
	for _, err := range s2.ScanAll() {
		if err != nil {
			scanErr = err
			break
		}
	}
	if scanErr == nil {
		t.Fatal("a damaged block was read without an error")
	}
	if !strings.Contains(scanErr.Error(), "checksum") {
		t.Fatalf("error is %v, want a checksum error", scanErr)
	}
}

// The run header must record the key groups the run actually covers, which
// is what makes moving one group a bounded read in phase 2.
func TestRunHeaderRecordsItsKeyGroupRange(t *testing.T) {
	dir := t.TempDir()
	s, err := Open(dir, Options{MemBudget: 1 << 20, BlockSize: 256, Groups: 4096})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	for _, g := range []uint16{5, 9, 4000} {
		if err := s.Add(Entry{Group: g, Key: fmt.Sprintf("k%d", g), Row: "r", Weight: 1}); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.Checkpoint(1); err != nil {
		t.Fatal(err)
	}
	m := s.Manifest(1)
	if len(m.Levels) != 1 || len(m.Levels[0].Runs) != 1 {
		t.Fatalf("manifest holds %v", m.Levels)
	}
	if ref := m.Levels[0].Runs[0]; ref.Lo != 5 || ref.Hi != 4000 {
		t.Fatalf("run covers key groups %d..%d, want 5..4000", ref.Lo, ref.Hi)
	}
}

// PartitionKey is the routing hash of prototype P3: it must not move.
func TestPartitionKeyIsStable(t *testing.T) {
	cases := map[string]uint64{
		"":    0xcbf29ce484222325,
		"a":   0xaf63dc4c8601ec8c,
		"abc": 0xe71fa2190541574b,
	}
	for in, want := range cases {
		if got := PartitionKey(in); got != want {
			t.Errorf("PartitionKey(%q) = %#x, want %#x", in, got, want)
		}
	}
}
