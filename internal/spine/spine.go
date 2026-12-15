package spine

import (
	"fmt"
	"iter"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"
)

// DefaultGroups is the number of key groups a spine uses when Options does
// not name one. It bounds the bookkeeping of a key group while allowing up
// to this many workers in the later phases, and it is recorded in the
// manifest because it cannot change without a full refresh.
const DefaultGroups = 4096

// Options configure a spine. The zero value is usable: every field has a
// default.
type Options struct {
	// MemBudget is the bytes the write buffer may hold before it is
	// flushed to a run. Default 64 MiB.
	MemBudget int64
	// CacheBudget is the bytes kept for point lookups: decoded blocks, and
	// the runs' Bloom filters, which may take up to half of it. A negative
	// value disables the cache, and with it the filters. Default 32 MiB.
	CacheBudget int64
	// BlockSize is the target size of a run's blocks. Default 64 KiB.
	BlockSize int
	// Fanout is the number of runs a level holds before they are merged
	// into one run of the next level. Default 4.
	Fanout int
	// Groups is the number of key groups, recorded in the manifest.
	// Default DefaultGroups. It is fixed for the life of a spine.
	Groups int
	// KeepManifests is how many checkpoints are kept. Default and
	// minimum 2: Open falls back to the checkpoint before a torn one, so
	// keeping only the newest would delete the runs that fallback needs.
	KeepManifests int
	// ScanBuffer is the read-ahead of one scan or merge *in total*, not
	// per run: it is split across the runs that scan or merge reads, so a
	// compaction of twelve runs reads ahead as far as a scan of one and
	// Footprint stays true however many runs a level holds. Default 1 MiB.
	ScanBuffer int
	// WriteAhead is the run writer's output buffer. Default 1 MiB. A
	// spine with a small budget sets it small: a megabyte of write-ahead
	// in a four-megabyte spine is a quarter of the budget spent on one
	// buffer.
	WriteAhead int
}

// Footprint is the bytes of memory the spine may hold at once:
//
//	write buffer + block cache + the read-ahead of one scan or merge
//	+ a block buffer for each source of that merge and for the run it
//	  writes + the run writer's output buffer
//	+ the block buffers the cache keeps to hand back to the next read
//
// A merge reads Fanout runs plus the write buffer and writes one run, so
// Fanout+2 block buffers are in hand at the worst moment. The runs' Bloom
// filters, and the filter of the run being written, are held inside the
// block cache's budget. Everything else the spine holds is a slice header
// or an index record, which is why the write buffer and the block cache
// are nearly the whole of it.
//
// This is the number a worker derives its runtime memory limit from. The
// collector decides the resident set otherwise: at the default GOGC it
// lets the heap reach twice the live data, so a spine told to hold 96 MiB
// sits at about 250 MiB resident. A limit is what turns a budget into a
// resident set.
func (opt Options) Footprint() int64 {
	opt = opt.withDefaults()
	return opt.MemBudget + opt.CacheBudget + int64(opt.ScanBuffer) +
		int64(opt.Fanout+2+cacheFreeSlots)*int64(opt.BlockSize) + int64(opt.WriteAhead)
}

// Fixed is the part of Footprint that is neither the write buffer nor the
// block cache: the read-ahead of one scan or merge, the block buffers in
// hand at the worst moment, and the run writer's output buffer. A caller
// that has a budget and wants options that fit in it sizes MemBudget and
// CacheBudget from budget minus this.
func (opt Options) Fixed() int64 {
	opt = opt.withDefaults()
	return int64(opt.ScanBuffer) +
		int64(opt.Fanout+2+cacheFreeSlots)*int64(opt.BlockSize) + int64(opt.WriteAhead)
}

func (o Options) withDefaults() Options {
	if o.MemBudget <= 0 {
		o.MemBudget = 64 << 20
	}
	if o.CacheBudget < 0 {
		o.CacheBudget = 0
	} else if o.CacheBudget == 0 {
		o.CacheBudget = 32 << 20
	}
	if o.BlockSize <= 0 {
		o.BlockSize = defaultBlockSize
	}
	if o.Fanout < 2 {
		o.Fanout = 4
	}
	if o.Groups <= 0 || o.Groups > 1<<16 {
		o.Groups = DefaultGroups
	}
	if o.KeepManifests < 2 {
		o.KeepManifests = 2
	}
	if o.ScanBuffer <= 0 {
		o.ScanBuffer = 1 << 20
	}
	if o.WriteAhead <= 0 {
		o.WriteAhead = runWriteAhead
	}
	return o
}

// Stats records what the spine did, for the measurement harness. Every
// field is a count or a duration in nanoseconds, so a report can name the
// limiting cost instead of quoting one throughput.
type Stats struct {
	Adds           int64
	Flushes        int64
	Compactions    int64
	RunsWritten    int64
	EntriesWritten int64
	BytesWritten   int64
	EntriesMerged  int64
	Lookups        int64
	// RunsProbed counts the runs a lookup searched, and RunsSkipped the
	// runs it passed over because their filter rules the key out.
	RunsProbed  int64
	RunsSkipped int64
	SortNanos   int64
	FlushNanos  int64
	MergeNanos  int64
	CacheHits   int64
	CacheMisses int64
}

// Spine is a Z-set of (key group, key, row, weight) kept in sorted
// immutable runs on disk, with a bounded in-memory part. It is not safe for
// concurrent use.
type Spine struct {
	dir     string
	opt     Options
	buf     buffer
	levels  [][]*runReader
	cache   *blockCache
	epoch   uint64
	seq     uint64
	stats   Stats
	scratch []Change
}

// Open opens or creates a spine in dir. It restores the newest checkpoint
// that is whole; files that no checkpoint names are left for prune.
func Open(dir string, opt Options) (*Spine, error) {
	s, err := openEmpty(dir, opt)
	if err != nil {
		return nil, err
	}
	m, err := latestManifest(dir)
	if err != nil {
		return nil, err
	}
	if m == nil {
		return s, nil
	}
	if err := s.adopt(m); err != nil {
		return nil, err
	}
	return s, nil
}

// OpenAt opens the spine in dir holding exactly the runs that manifest
// names, whatever manifests the directory itself holds. It is for a caller
// that keeps the manifest somewhere else, as the engine does: the engine's
// own checkpoint names the runs of the epoch it restores, which is not
// always the newest epoch the directory has a manifest for. A nil manifest
// opens an empty spine.
//
// It is an error when a run the manifest names is missing: the caller asked
// for a state that is no longer whole, and silently returning less of it
// would lose rows without a word.
func OpenAt(dir string, opt Options, manifest *Manifest) (*Spine, error) {
	store, err := openEmpty(dir, opt)
	if err != nil {
		return nil, err
	}
	if err := store.adopt(manifest); err != nil {
		return nil, err
	}
	return store, nil
}

// openEmpty prepares a spine over dir without reading any manifest.
func openEmpty(dir string, opt Options) (*Spine, error) {
	opt = opt.withDefaults()
	if err := os.MkdirAll(filepath.Join(dir, runsDir), 0o777); err != nil {
		return nil, err
	}
	store := &Spine{dir: dir, opt: opt, cache: newBlockCache(opt.CacheBudget)}
	store.buf.reserve(opt.MemBudget)
	next, err := nextSeq(dir)
	if err != nil {
		return nil, err
	}
	store.seq = next
	return store, nil
}

// adopt opens the runs of a manifest and makes them the spine's levels.
func (s *Spine) adopt(m *Manifest) error {
	if m == nil {
		return nil
	}
	s.epoch = m.Epoch
	if m.Groups > 0 {
		s.opt.Groups = m.Groups
	}
	for _, l := range m.Levels {
		for len(s.levels) <= l.Level {
			s.levels = append(s.levels, nil)
		}
		for _, ref := range l.Runs {
			id, _ := runSeq(ref.File)
			r, err := openRun(filepath.Join(s.dir, runsDir, ref.File), id, s.cache)
			if err != nil {
				s.Close()
				return err
			}
			s.levels[l.Level] = append(s.levels[l.Level], r)
		}
	}
	return nil
}

// nextSeq returns a run sequence number above every run file in dir, so a
// new run never overwrites one left by a crash.
func nextSeq(dir string) (uint64, error) {
	ents, err := os.ReadDir(filepath.Join(dir, runsDir))
	if err != nil {
		return 0, err
	}
	var top uint64
	for _, e := range ents {
		if n, ok := runSeq(e.Name()); ok && n >= top {
			top = n + 1
		}
	}
	return top, nil
}

func runName(seq uint64) string { return fmt.Sprintf("%020d.run", seq) }

func runSeq(name string) (uint64, bool) {
	s, ok := strings.CutSuffix(name, ".run")
	if !ok {
		return 0, false
	}
	n, err := strconv.ParseUint(s, 10, 64)
	return n, err == nil
}

// Close releases the spine's file handles. It writes nothing: a checkpoint
// is written by Checkpoint and by nothing else.
func (s *Spine) Close() error {
	for _, lvl := range s.levels {
		for _, r := range lvl {
			r.Close()
		}
	}
	s.levels = nil
	return nil
}

// Dir is the spine's directory.
func (s *Spine) Dir() string { return s.dir }

// Epoch is the epoch of the last checkpoint.
func (s *Spine) Epoch() uint64 { return s.epoch }

// Stats returns what the spine has done so far.
func (s *Spine) Stats() Stats {
	st := s.stats
	if s.cache != nil {
		st.CacheHits, st.CacheMisses = s.cache.hits, s.cache.misses
	}
	return st
}

// Runs returns the number of runs at each level.
func (s *Spine) Runs() []int {
	out := make([]int, len(s.levels))
	for i, lvl := range s.levels {
		out[i] = len(lvl)
	}
	return out
}

// Add records one change. A zero weight is not a change. The key and row
// are copied into the write buffer, so the caller may reuse their memory.
// When the buffer passes the memory budget it is written out as a run.
func (s *Spine) Add(e Entry) error {
	if e.Weight == 0 {
		return nil
	}
	s.stats.Adds++
	if s.buf.full(tripleBytes(e)) {
		if err := s.flush(); err != nil {
			return err
		}
	}
	s.buf.add(e)
	return nil
}

// Get returns the rows of one key with their weights, summed over the write
// buffer and every run, with zero weights dropped and rows in order. The
// strings are copies, so a bag survives later writes.
//
// There is no early exit here, and there is none to be had. In a
// log-structured merge tree the newest run that holds a key wins, so a
// lookup stops at the first hit; in a Z-set the weights of every run add
// up, so a lookup must read every run that holds the key. Order among the
// runs does not matter. What a lookup can skip is a run that does not hold
// the key: one whose key-group range leaves the key out, or whose Bloom
// filter does.
func (s *Spine) Get(g uint16, key string) ([]Change, error) {
	s.stats.Lookups++
	dst := s.scratch[:0]
	dst = s.buf.lookup(g, key, dst)
	hash := filterHash(g, key)
	for _, lvl := range s.levels {
		for _, r := range lvl {
			if g < r.hdr.Lo || g > r.hdr.Hi {
				continue
			}
			if !r.mayHold(hash) {
				s.stats.RunsSkipped++
				continue
			}
			s.stats.RunsProbed++
			var err error
			if dst, err = r.lookup(s.cache, g, key, dst); err != nil {
				s.scratch = dst[:0]
				return nil, err
			}
		}
	}
	s.scratch = dst[:0]
	return consolidate(dst), nil
}

// consolidate sums the weights of equal rows, drops the zeros, and copies
// what is left so it does not share the spine's memory.
func consolidate(cs []Change) []Change {
	if len(cs) == 0 {
		return nil
	}
	sort.Slice(cs, func(i, j int) bool { return cs[i].Row < cs[j].Row })
	out := make([]Change, 0, len(cs))
	for i := 0; i < len(cs); {
		sum := cs[i].Weight
		j := i + 1
		for j < len(cs) && cs[j].Row == cs[i].Row {
			sum += cs[j].Weight
			j++
		}
		if sum != 0 {
			out = append(out, Change{Row: strings.Clone(cs[i].Row), Weight: sum})
		}
		i = j
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

// Weight returns the weight of one row of one key.
func (s *Spine) Weight(g uint16, key, row string) (int64, error) {
	cs, err := s.Get(g, key)
	if err != nil {
		return 0, err
	}
	for _, c := range cs {
		if c.Row == row {
			return c.Weight, nil
		}
	}
	return 0, nil
}

// Scan yields the spine's entries of key groups lo..hi in
// (group, key, row) order, with equal triples added and zero weights
// dropped. An entry shares the spine's memory and is valid only until the
// next step of the scan: the runs are read through reused block buffers.
// Copy a key or a row that has to outlive the step it came from.
//
// Reading one key group costs what that group holds plus one block per run,
// not what the spine holds, because a run is ordered by key group before
// key and its block index is a sparse index of that order.
func (s *Spine) Scan(lo, hi uint16) iter.Seq2[Entry, error] {
	return func(yield func(Entry, error) bool) {
		if lo > hi {
			return
		}
		s.buf.prepare()
		var inRange []*runReader
		for _, lvl := range s.levels {
			for _, r := range lvl {
				if hi < r.hdr.Lo || lo > r.hdr.Hi {
					continue
				}
				inRange = append(inRange, r)
			}
		}
		ahead := s.readAhead(len(inRange))
		srcs := []source{newBufSource(&s.buf, lo, hi)}
		for _, reader := range inRange {
			sc, err := reader.openScan(lo, hi, ahead)
			if err != nil {
				for _, o := range srcs {
					o.close()
				}
				yield(Entry{}, err)
				return
			}
			srcs = append(srcs, sc)
		}
		m := newMerger(srcs)
		defer m.close()
		for m.next() {
			if !yield(m.cur(), nil) {
				return
			}
		}
		if err := m.err(); err != nil {
			yield(Entry{}, err)
		}
	}
}

// ScanAll yields every entry of the spine.
func (s *Spine) ScanAll() iter.Seq2[Entry, error] { return s.Scan(0, ^uint16(0)) }

// flush writes the write buffer out as a run of level 0 and then applies
// the level policy. It is called when the budget is reached and by
// Checkpoint.
func (s *Spine) flush() error {
	start := time.Now()
	sortStart := time.Now()
	s.buf.prepare()
	s.stats.SortNanos += time.Since(sortStart).Nanoseconds()
	if s.buf.len() == 0 {
		s.buf.reset()
		return nil
	}
	w, path, err := s.newRun(int64(s.buf.len()))
	if err != nil {
		return err
	}
	for i := range s.buf.len() {
		if err := w.add(s.buf.at(i)); err != nil {
			w.abandon()
			return err
		}
	}
	r, err := s.closeRun(w, path)
	if err != nil {
		return err
	}
	s.buf.reset()
	if len(s.levels) == 0 {
		s.levels = append(s.levels, nil)
	}
	if r != nil {
		s.levels[0] = append(s.levels[0], r)
	}
	s.stats.Flushes++
	s.stats.FlushNanos += time.Since(start).Nanoseconds()
	return s.compactLevels()
}

// newRun starts a run file with the next sequence number, for at most
// keyBound distinct keys.
func (s *Spine) newRun(keyBound int64) (*runWriter, string, error) {
	name := runName(s.seq)
	s.seq++
	path := filepath.Join(s.dir, runsDir, name)
	w, err := newRunWriter(path, s.opt.BlockSize, s.opt.WriteAhead, keyBound, s.cache)
	return w, path, err
}

// closeRun finishes a run and opens it for reading. A run with no entries
// is deleted and nil is returned: an empty run is not worth a manifest
// line, and a Z-set that cancels out entirely must leave nothing behind.
func (s *Spine) closeRun(w *runWriter, path string) (*runReader, error) {
	entries, size := w.entries, int64(0)
	size, err := w.close()
	if err != nil {
		return nil, err
	}
	if entries == 0 {
		return nil, os.Remove(path)
	}
	s.stats.RunsWritten++
	s.stats.EntriesWritten += entries
	s.stats.BytesWritten += size
	id, _ := runSeq(filepath.Base(path))
	return openRun(path, id, s.cache)
}

// compactLevels merges a level into the next while it holds Fanout runs.
// Merging is Z-set addition, so a compaction never changes what the spine
// holds, only how many files hold it.
func (s *Spine) compactLevels() error {
	for l := 0; l < len(s.levels); l++ {
		if len(s.levels[l]) < s.opt.Fanout {
			continue
		}
		old := s.levels[l]
		merged, err := s.mergeRuns(old)
		if err != nil {
			return err
		}
		s.levels[l] = nil
		for len(s.levels) <= l+1 {
			s.levels = append(s.levels, nil)
		}
		if merged != nil {
			s.levels[l+1] = append(s.levels[l+1], merged)
		}
		s.retire(old)
		s.stats.Compactions++
	}
	return nil
}

// retire closes runs that a compaction replaced. Their files stay until a
// checkpoint that does not name them has been written, and two more after
// it, so a crash before that checkpoint still finds them.
func (s *Spine) retire(old []*runReader) {
	for _, r := range old {
		s.cache.drop(r.id)
		r.Close()
	}
}

// readAhead splits the scan budget across the runs a scan or a merge
// reads, so the read-ahead of a compaction over twelve runs is the read-
// ahead of a scan over one and not twelve times it. Each source keeps a
// floor of one block, because a block is read whole to check its
// checksum, and that floor is what Footprint counts per source.
func (store *Spine) readAhead(sources int) int {
	if sources < 1 {
		sources = 1
	}
	return max(store.opt.BlockSize, store.opt.ScanBuffer/sources)
}

// mergeRuns writes the Z-set sum of runs as one new run.
func (s *Spine) mergeRuns(runs []*runReader) (*runReader, error) {
	start := time.Now()
	srcs := make([]source, 0, len(runs))
	ahead := s.readAhead(len(runs))
	// A merged run holds no key that none of its runs held.
	var keyBound int64
	for _, r := range runs {
		sc, err := r.openScan(0, ^uint16(0), ahead)
		if err != nil {
			for _, o := range srcs {
				o.close()
			}
			return nil, err
		}
		srcs = append(srcs, sc)
		s.stats.EntriesMerged += r.hdr.Entries
		keyBound += r.hdr.Keys
	}
	m := newMerger(srcs)
	w, path, err := s.newRun(keyBound)
	if err != nil {
		m.close()
		return nil, err
	}
	for m.next() {
		if err := w.add(m.cur()); err != nil {
			m.close()
			w.abandon()
			return nil, err
		}
	}
	if err := m.err(); err != nil {
		m.close()
		w.abandon()
		return nil, err
	}
	if err := m.close(); err != nil {
		w.abandon()
		return nil, err
	}
	r, err := s.closeRun(w, path)
	s.stats.MergeNanos += time.Since(start).Nanoseconds()
	return r, err
}

// Compact merges every level into one run. It is not part of the level
// policy; the harness calls it to measure merge throughput, and an operator
// would call it when a spine is about to be moved.
func (s *Spine) Compact() error {
	if err := s.flush(); err != nil {
		return err
	}
	var all []*runReader
	for _, lvl := range s.levels {
		all = append(all, lvl...)
	}
	if len(all) <= 1 {
		return nil
	}
	merged, err := s.mergeRuns(all)
	if err != nil {
		return err
	}
	s.levels = [][]*runReader{nil}
	if merged != nil {
		s.levels[0] = append(s.levels[0], merged)
	}
	s.retire(all)
	s.stats.Compactions++
	return nil
}

// Manifest returns the manifest the spine would write at an epoch.
func (s *Spine) Manifest(epoch uint64) *Manifest {
	m := &Manifest{Version: manifestVersion, Epoch: epoch, Groups: s.opt.Groups}
	for i, lvl := range s.levels {
		if len(lvl) == 0 {
			continue
		}
		level := Level{Level: i}
		for _, r := range lvl {
			level.Runs = append(level.Runs, RunRef{
				File:    filepath.Base(r.path),
				Lo:      int(r.hdr.Lo),
				Hi:      int(r.hdr.Hi),
				Bytes:   r.size,
				Entries: r.hdr.Entries,
			})
		}
		m.Levels = append(m.Levels, level)
	}
	return m
}

// Checkpoint makes the spine's state durable at an epoch: the write buffer
// becomes a run, every run is already synced, then the manifest that names
// them is written and synced. Nothing is copied, because the runs are the
// checkpoint.
//
// The order is the engine's: the runs are the deferred writes of the epoch
// and the manifest is written after them. A crash before the manifest
// leaves runs no manifest names, and the replay of the epoch writes them
// again. A crash after the manifest replays from the previous one, whose
// runs are untouched, because a run is never changed once written.
func (s *Spine) Checkpoint(epoch uint64) error {
	if err := s.flush(); err != nil {
		return err
	}
	if err := syncDir(filepath.Join(s.dir, runsDir)); err != nil {
		return err
	}
	if err := writeManifest(s.dir, s.Manifest(epoch)); err != nil {
		return err
	}
	if err := syncDir(s.dir); err != nil {
		return err
	}
	s.epoch = epoch
	return s.prune()
}

// prune deletes the manifests before the kept ones, then every run that no
// kept manifest names and that the spine does not hold open. It is the same
// liveness rule the engine's pruneState already uses.
func (s *Spine) prune() error {
	names, err := manifestNames(s.dir)
	if err != nil {
		return err
	}
	keepFrom := max(0, len(names)-s.opt.KeepManifests)
	for _, n := range names[:keepFrom] {
		if err := os.Remove(filepath.Join(s.dir, n)); err != nil && !os.IsNotExist(err) {
			return err
		}
	}
	live := map[string]bool{}
	for _, n := range names[keepFrom:] {
		m, err := readManifest(s.dir, n)
		if err != nil {
			continue
		}
		for _, l := range m.Levels {
			for _, r := range l.Runs {
				live[r.File] = true
			}
		}
	}
	for _, lvl := range s.levels {
		for _, r := range lvl {
			live[filepath.Base(r.path)] = true
		}
	}
	ents, err := os.ReadDir(filepath.Join(s.dir, runsDir))
	if err != nil {
		return err
	}
	for _, e := range ents {
		if _, ok := runSeq(e.Name()); !ok || live[e.Name()] {
			continue
		}
		// A run no kept manifest names is garbage, and failing to collect
		// garbage must not fail an epoch: on Windows a run another spine
		// over this directory still holds open cannot be deleted, and the
		// next prune gets it once that spine is closed.
		_ = os.Remove(filepath.Join(s.dir, runsDir, e.Name()))
	}
	return nil
}

// Files returns the run files the spine holds open, for a test that wants
// to know what a checkpoint named.
func (s *Spine) Files() []string {
	var out []string
	for _, lvl := range s.levels {
		for _, r := range lvl {
			out = append(out, filepath.Base(r.path))
		}
	}
	slices.Sort(out)
	return out
}

// DropCache empties the block cache, for a cold measurement.
func (s *Spine) DropCache() { s.cache.clear() }
