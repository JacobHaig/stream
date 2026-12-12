// Command spinebench measures the disk-backed spine prototype against the
// checks of prototype P1 in
// plans/development/2026-12-09-distributed-compute-plan.md §5: correctness
// against a map oracle, memory against a budget, write and merge
// throughput, point-lookup latency cold and warm, the cost of reading one
// key group, and the garbage collector's share of the CPU.
//
// One command runs every check:
//
//	go run ./internal/spine/cmd/spinebench -dir <scratch> -changes 50000000 \
//	    -keys 5000000 -mem 200MiB -cache 64MiB -label "quiet machine"
//
// Every number it prints names what limits it, because a throughput on its
// own cannot be acted on (AGENTS.md rule 12).
//
// The changes are generated in this process from the seed, so the command
// reads no input file. The spine directory is removed when the command
// ends, on success, on an error and on Ctrl-C, unless -keep is given. The
// report says what the run held on disk at its peak and what is left.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io/fs"
	"math/rand/v2"
	"os"
	"os/signal"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"runtime/metrics"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unsafe"

	"github.com/uhstray-io/stream/internal/memstat"
	"github.com/uhstray-io/stream/internal/spine"
)

type config struct {
	dir       string
	changes   int
	keys      int
	rowsPer   int
	keySize   int
	rowSize   int
	groups    int
	perEpoch  int
	mem       int64
	cache     int64
	block     int
	fanout    int
	lookups   int
	seed      uint64
	label     string
	jsonPath  string
	keep      bool
	verify    bool
	fullScan  bool
	compact   bool
	memLimit  int64
	autoLimit bool
	batchSize int
}

// collectorHeadroomShare is how much room above the spine's own budget the
// runtime memory limit leaves the collector, as a fraction of that budget.
//
// A limit below the live heap cannot be met, so the collector runs without
// stopping and the resident set settles above the limit anyway: measured
// on this benchmark, limits of 112 MiB and 96 MiB over a 103 MiB live heap
// both landed at about 125 MiB resident and cost eighteen times the
// collection cycles of a limit that fit. The limit has to clear the live
// heap, and what it clears it by is the room the collector works in.
const collectorHeadroomShare = 8

// deriveMemoryLimit is the runtime memory limit that belongs with a spine
// budget: what the spine may hold, what the process already held before it
// opened one, and the collector's room above both.
func deriveMemoryLimit(footprint, baseRSS, harness int64) int64 {
	return baseRSS + harness + footprint + footprint/collectorHeadroomShare
}

func main() { os.Exit(run()) }

// run parses the flags, measures, and returns the exit code. It returns
// instead of exiting, so that its deferred cleanup always removes the
// spine directory. A measurement that leaves gigabytes behind is one
// nobody runs twice.
func run() int {
	var (
		memStr   = flag.String("mem", "64MiB", "write-buffer budget before a flush")
		cacheStr = flag.String("cache", "32MiB", "block-cache budget (0 disables the cache)")
		blockStr = flag.String("block", "64KiB", "target block size inside a run")
		limitStr = flag.String("gomemlimit", "", `set GOMEMLIMIT for the run: a size, "auto" to derive it from the spine's budget, or empty to leave it alone`)
		cfg      config
	)
	flag.StringVar(&cfg.dir, "dir", "", "where to put the spine, empty or new (default: a new folder under the temp directory)")
	flag.IntVar(&cfg.changes, "changes", 2_000_000, "number of changes to feed in")
	flag.IntVar(&cfg.keys, "keys", 200_000, "number of distinct keys")
	flag.IntVar(&cfg.rowsPer, "rows", 4, "distinct rows per key")
	flag.IntVar(&cfg.keySize, "keysize", 16, "bytes per key")
	flag.IntVar(&cfg.rowSize, "rowsize", 64, "bytes per row")
	flag.IntVar(&cfg.groups, "groups", 4096, "number of key groups")
	flag.IntVar(&cfg.perEpoch, "epoch", 500_000, "changes per checkpoint")
	flag.IntVar(&cfg.fanout, "fanout", 4, "runs at a level before they are merged")
	flag.IntVar(&cfg.lookups, "lookups", 20_000, "point lookups per measurement")
	flag.Uint64Var(&cfg.seed, "seed", 1, "generator seed")
	flag.StringVar(&cfg.label, "label", "", "a note recorded with the results")
	flag.StringVar(&cfg.jsonPath, "json", "", "also write the report as JSON to this file")
	flag.BoolVar(&cfg.keep, "keep", false, "keep the spine directory afterwards (default: remove it, however the run ends)")
	flag.BoolVar(&cfg.verify, "verify", true, "check the whole spine against the oracle")
	flag.BoolVar(&cfg.fullScan, "fullscan", true, "time a full scan, to compare with one key group")
	flag.BoolVar(&cfg.compact, "compact", true, "merge everything into one run and time it")
	flag.IntVar(&cfg.batchSize, "batch", 8192, "changes generated per batch")
	flag.Parse()

	var err error
	if cfg.mem, err = parseSize(*memStr); err != nil {
		return fail("-mem: %v", err)
	}
	if cfg.cache, err = parseSize(*cacheStr); err != nil {
		return fail("-cache: %v", err)
	}
	var block int64
	if block, err = parseSize(*blockStr); err != nil {
		return fail("-block: %v", err)
	}
	cfg.block = int(block)
	cfg.autoLimit = *limitStr == "auto"
	if *limitStr != "" && !cfg.autoLimit {
		if cfg.memLimit, err = parseSize(*limitStr); err != nil {
			return fail("-gomemlimit: %v", err)
		}
		debug.SetMemoryLimit(cfg.memLimit)
	}
	if cfg.rowsPer < 1 || cfg.rowsPer > 9999 {
		return fail("-rows must be between 1 and 9999")
	}
	if cfg.keySize < 10 {
		cfg.keySize = 10
	}
	if cfg.rowSize < 5 {
		cfg.rowSize = 5
	}
	if cfg.dir == "" {
		if cfg.dir, err = os.MkdirTemp("", "spinebench-"); err != nil {
			return fail("make a scratch directory: %v", err)
		}
	} else if abs, err := filepath.Abs(cfg.dir); err == nil {
		cfg.dir = abs
	}
	defer cleanup(cfg)

	// Ctrl-C cancels the measurement instead of killing the process, so
	// the cleanup above still runs. The measurement notices at the next
	// batch or phase boundary.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	watch := watchDisk(cfg.dir, 500*time.Millisecond)
	rep, err := measure(ctx, cfg)
	peak := watch.stop()
	if err != nil {
		return fail("%v", err)
	}
	rep.Dir, rep.PeakDiskBytes = cfg.dir, peak
	rep.FinalDiskBytes, _ = dirBytes(cfg.dir)
	fmt.Print(rep.text())
	if cfg.jsonPath != "" {
		data, _ := json.MarshalIndent(rep, "", "  ")
		if err := os.WriteFile(cfg.jsonPath, append(data, '\n'), 0o666); err != nil {
			return fail("write %s: %v", cfg.jsonPath, err)
		}
	}
	return 0
}

// fail reports the error and returns the exit code, so that the caller's
// deferred cleanup still runs.
func fail(format string, args ...any) int {
	fmt.Fprintf(os.Stderr, "spinebench: "+format+"\n", args...)
	return 1
}

// cleanup removes the spine directory unless -keep was given, then says
// what is left, so the reader does not have to take the removal on trust.
func cleanup(cfg config) {
	if cfg.keep {
		keptBytes, _ := dirBytes(cfg.dir)
		fmt.Printf("\nspine kept in %s, %s on disk\n", cfg.dir, size(keptBytes))
		return
	}
	if err := os.RemoveAll(cfg.dir); err != nil {
		fmt.Fprintf(os.Stderr, "spinebench: remove %s: %v\n", cfg.dir, err)
		return
	}
	leftBytes, _ := dirBytes(cfg.dir)
	fmt.Printf("\nremoved %s, %s left on disk\n", cfg.dir, size(leftBytes))
}

// dirBytes is the bytes the files under dir take. A missing directory is
// zero bytes, and so is a file that a compaction deleted mid-walk.
func dirBytes(dir string) (int64, error) {
	var total int64
	err := filepath.WalkDir(dir, func(_ string, dirEntry fs.DirEntry, err error) error {
		switch {
		case os.IsNotExist(err):
			return nil
		case err != nil:
			return err
		case dirEntry.IsDir():
			return nil
		}
		info, err := dirEntry.Info()
		if os.IsNotExist(err) {
			return nil
		}
		if err != nil {
			return err
		}
		total += info.Size()
		return nil
	})
	if os.IsNotExist(err) {
		return 0, nil
	}
	return total, err
}

// diskWatch samples the bytes the spine holds, so the report can say what
// the run cost on disk at its peak and not only what it left. The peak is
// reached inside a compaction, where the old runs and the merged run are
// both on disk, which no sample at an epoch boundary would see.
type diskWatch struct {
	dir  string
	peak atomic.Int64
	done chan struct{}
	gone chan struct{}
}

func watchDisk(dir string, every time.Duration) *diskWatch {
	watch := &diskWatch{dir: dir, done: make(chan struct{}), gone: make(chan struct{})}
	go func() {
		defer close(watch.gone)
		ticker := time.NewTicker(every)
		defer ticker.Stop()
		for {
			watch.sample()
			select {
			case <-watch.done:
				return
			case <-ticker.C:
			}
		}
	}()
	return watch
}

func (watch *diskWatch) sample() {
	if diskBytes, err := dirBytes(watch.dir); err == nil && diskBytes > watch.peak.Load() {
		watch.peak.Store(diskBytes)
	}
}

// stop ends the sampling, takes one last sample, and returns the peak.
func (watch *diskWatch) stop() int64 {
	close(watch.done)
	<-watch.gone
	watch.sample()
	return watch.peak.Load()
}

// stopped turns a cancelled context into an error the reader can act on.
func stopped(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("stopped before the measurement finished: %w", err)
	}
	return nil
}

// Report is everything one run measured.
type Report struct {
	Label      string `json:"label,omitempty"`
	When       string `json:"when"`
	Go         string `json:"go"`
	OSArch     string `json:"os_arch"`
	GOMAXPROCS int    `json:"gomaxprocs"`
	Clock      string `json:"clock"`

	Changes    int   `json:"changes"`
	Keys       int   `json:"keys"`
	RowsPerKey int   `json:"rows_per_key"`
	KeySize    int   `json:"key_size"`
	RowSize    int   `json:"row_size"`
	Groups     int   `json:"groups"`
	PerEpoch   int   `json:"changes_per_epoch"`
	MemBudget  int64 `json:"mem_budget_bytes"`
	Cache      int64 `json:"cache_budget_bytes"`
	BlockSize  int   `json:"block_size_bytes"`
	Fanout     int   `json:"fanout"`
	MemLimit   int64 `json:"gomemlimit_bytes,omitempty"`

	LoadSeconds      float64 `json:"load_seconds"`
	GenSeconds       float64 `json:"generate_seconds"`
	SortSeconds      float64 `json:"sort_seconds"`
	FlushSeconds     float64 `json:"flush_seconds"`
	MergeSeconds     float64 `json:"merge_seconds"`
	ChangesPerSecond float64 `json:"changes_per_second"`
	LogicalMBPerSec  float64 `json:"logical_mb_per_second"`
	WrittenMBPerSec  float64 `json:"written_mb_per_second"`
	LogicalBytes     int64   `json:"logical_bytes"`
	BytesWritten     int64   `json:"bytes_written"`
	WriteAmp         float64 `json:"write_amplification"`
	Flushes          int64   `json:"flushes"`
	Compactions      int64   `json:"compactions"`
	RunsWritten      int64   `json:"runs_written"`
	Limiting         string  `json:"limiting_cost"`

	CheckpointBytes   int64   `json:"checkpoint_bytes"`
	CheckpointEntries int64   `json:"checkpoint_entries"`
	RunsPerLevel      []int   `json:"runs_per_level"`
	BytesPerEntry     float64 `json:"bytes_per_entry"`

	CompactSeconds   float64 `json:"compact_seconds,omitempty"`
	CompactMBPerSec  float64 `json:"compact_mb_per_second,omitempty"`
	CompactEntriesPS float64 `json:"compact_entries_per_second,omitempty"`

	OracleBytes  int64   `json:"oracle_bytes,omitempty"`
	Verified     bool    `json:"verified"`
	VerifySecs   float64 `json:"verify_seconds,omitempty"`
	ScannedCount int64   `json:"scanned_entries"`
	OracleCount  int64   `json:"oracle_entries"`
	Mismatches   int64   `json:"mismatches"`

	Lookups       int     `json:"lookups"`
	ColdP50Micros float64 `json:"cold_lookup_p50_us"`
	ColdP99Micros float64 `json:"cold_lookup_p99_us"`
	ColdHitRate   float64 `json:"cold_cache_hit_rate"`
	WarmP50Micros float64 `json:"warm_lookup_p50_us"`
	WarmP99Micros float64 `json:"warm_lookup_p99_us"`
	CacheHitRate  float64 `json:"warm_cache_hit_rate"`

	FullScanSeconds  float64 `json:"full_scan_seconds,omitempty"`
	FullScanEntries  int64   `json:"full_scan_entries,omitempty"`
	GroupScanSeconds float64 `json:"group_scan_seconds"`
	GroupScanEntries int64   `json:"group_scan_entries"`
	GroupTimeShare   float64 `json:"group_time_share,omitempty"`
	GroupEntryShare  float64 `json:"group_entry_share,omitempty"`

	GCCPUShare    float64 `json:"gc_cpu_share"`
	GCCycles      uint64  `json:"gc_cycles"`
	GCPauseP50Ms  float64 `json:"gc_pause_p50_ms"`
	GCPauseP99Ms  float64 `json:"gc_pause_p99_ms"`
	GCPauseMaxMs  float64 `json:"gc_pause_max_ms"`
	HeapLiveBytes uint64  `json:"heap_live_bytes"`
	RuntimeBytes  uint64  `json:"runtime_total_bytes"`
	BaseRSSBytes  int64   `json:"base_rss_bytes"`
	PeakRSSBytes  int64   `json:"peak_rss_bytes"`
	RSSCeiling    int64   `json:"rss_ceiling_bytes"`
	RSSOverBudget float64 `json:"peak_rss_over_ceiling"`
	SpineBudget   int64   `json:"spine_footprint_bytes"`
	HarnessBytes  int64   `json:"harness_bytes"`

	SampledPeakRSS   int64         `json:"sampled_peak_rss_bytes"`
	SampledPeakPhase string        `json:"sampled_peak_phase"`
	PeakClasses      memoryClasses `json:"peak_memory_classes"`

	Dir            string  `json:"dir"`
	PeakDiskBytes  int64   `json:"peak_disk_bytes"`
	FinalDiskBytes int64   `json:"final_disk_bytes"`
	StateOverMem   float64 `json:"state_over_mem_budget"`
}

func measure(ctx context.Context, cfg config) (*Report, error) {
	rep := &Report{
		Label: cfg.label, When: time.Now().Format(time.RFC3339), Go: runtime.Version(),
		OSArch: runtime.GOOS + "/" + runtime.GOARCH, GOMAXPROCS: runtime.GOMAXPROCS(0),
		Clock:   clockName(),
		Changes: cfg.changes, Keys: cfg.keys, RowsPerKey: cfg.rowsPer, KeySize: cfg.keySize,
		RowSize: cfg.rowSize, Groups: cfg.groups, PerEpoch: cfg.perEpoch, MemBudget: cfg.mem,
		Cache: cfg.cache, BlockSize: cfg.block, Fanout: cfg.fanout, MemLimit: cfg.memLimit,
	}
	opt := spine.Options{
		MemBudget: cfg.mem, CacheBudget: cfg.cache, BlockSize: cfg.block,
		Fanout: cfg.fanout, Groups: cfg.groups,
	}
	// What the spine may hold, and what the harness holds beside it: one
	// batch of generated changes and the key index of every probe. The
	// harness's share is named separately because the memory check is
	// about the spine.
	rep.SpineBudget = opt.Footprint()
	rep.HarnessBytes = int64(cfg.batchSize)*int64(cfg.keySize+cfg.rowSize+48) + int64(cfg.lookups)*8
	before := readGC()
	baseRSS, _ := memstat.Resident()
	if cfg.autoLimit {
		cfg.memLimit = deriveMemoryLimit(rep.SpineBudget, baseRSS, rep.HarnessBytes)
		debug.SetMemoryLimit(cfg.memLimit)
	}
	rep.MemLimit = cfg.memLimit
	watch := watchMemory(50 * time.Millisecond)
	defer watch.stop()
	watch.enter("opening the spine")
	s, err := spine.Open(cfg.dir, opt)
	if err != nil {
		return nil, err
	}
	// Close whatever spine the variable holds, on every path. On Windows
	// a run file that is still open cannot be deleted, so the cleanup
	// needs this even when the measurement fails.
	defer func() { s.Close() }()

	// The oracle is one int64 per (key, row) cell, so it costs 8 bytes a
	// cell rather than a Go map entry, and it is exact. It is not built
	// when nothing checks it, because the memory measurement must see the
	// spine's resident set and not the harness's.
	var oracle []int64
	if cfg.verify {
		oracle = make([]int64, cfg.keys*cfg.rowsPer)
		rep.OracleBytes = int64(len(oracle)) * 8
	}
	g := newGen(cfg)
	batch := make([]spine.Entry, 0, cfg.batchSize)
	epoch := uint64(0)
	var genNanos int64
	watch.enter("loading changes")
	loadStart := time.Now()
	for done := 0; done < cfg.changes; {
		if err := stopped(ctx); err != nil {
			return nil, err
		}
		n := min(cfg.batchSize, cfg.changes-done)
		t0 := time.Now()
		batch = g.fill(batch[:0], done, n, oracle)
		genNanos += time.Since(t0).Nanoseconds()
		for i := range batch {
			if err := s.Add(batch[i]); err != nil {
				return nil, err
			}
		}
		done += n
		if done%cfg.perEpoch == 0 || done == cfg.changes {
			epoch++
			if err := s.Checkpoint(epoch); err != nil {
				return nil, err
			}
		}
	}
	load := time.Since(loadStart)
	st := s.Stats()

	rep.LoadSeconds = load.Seconds()
	rep.GenSeconds = float64(genNanos) / 1e9
	rep.SortSeconds = float64(st.SortNanos) / 1e9
	rep.FlushSeconds = float64(st.FlushNanos-st.SortNanos) / 1e9
	rep.MergeSeconds = float64(st.MergeNanos) / 1e9
	rep.LogicalBytes = int64(cfg.changes) * int64(cfg.keySize+cfg.rowSize+10)
	rep.BytesWritten = st.BytesWritten
	rep.Flushes, rep.Compactions, rep.RunsWritten = st.Flushes, st.Compactions, st.RunsWritten
	rep.ChangesPerSecond = float64(cfg.changes) / load.Seconds()
	rep.LogicalMBPerSec = float64(rep.LogicalBytes) / load.Seconds() / (1 << 20)
	rep.WrittenMBPerSec = float64(rep.BytesWritten) / load.Seconds() / (1 << 20)
	if rep.LogicalBytes > 0 {
		rep.WriteAmp = float64(rep.BytesWritten) / float64(rep.LogicalBytes)
	}
	rep.Limiting = limiting(rep)

	m := s.Manifest(epoch)
	rep.CheckpointBytes, rep.CheckpointEntries = m.Bytes(), m.Entries()
	rep.RunsPerLevel = s.Runs()
	if rep.CheckpointEntries > 0 {
		rep.BytesPerEntry = float64(rep.CheckpointBytes) / float64(rep.CheckpointEntries)
	}

	if err := stopped(ctx); err != nil {
		return nil, err
	}
	if cfg.compact {
		watch.enter("full compaction")
		t0 := time.Now()
		if err := s.Compact(); err != nil {
			return nil, err
		}
		epoch++
		if err := s.Checkpoint(epoch); err != nil {
			return nil, err
		}
		d := time.Since(t0)
		rep.CompactSeconds = d.Seconds()
		after := s.Manifest(epoch)
		rep.CompactMBPerSec = float64(after.Bytes()) / d.Seconds() / (1 << 20)
		rep.CompactEntriesPS = float64(after.Entries()) / d.Seconds()
		rep.CheckpointBytes, rep.CheckpointEntries = after.Bytes(), after.Entries()
		rep.RunsPerLevel = s.Runs()
	}
	// The ratio the run is about: the state the spine holds, against the
	// write-buffer budget it holds it behind.
	if cfg.mem > 0 {
		rep.StateOverMem = float64(rep.CheckpointBytes) / float64(cfg.mem)
	}

	if err := stopped(ctx); err != nil {
		return nil, err
	}
	if cfg.verify {
		watch.enter("verifying against the oracle")
		t0 := time.Now()
		scanned, mismatches, err := verify(s, g, oracle, cfg)
		if err != nil {
			return nil, err
		}
		rep.VerifySecs = time.Since(t0).Seconds()
		rep.Verified = true
		rep.ScannedCount, rep.Mismatches = scanned, mismatches
		for _, w := range oracle {
			if w != 0 {
				rep.OracleCount++
			}
		}
		if rep.ScannedCount != rep.OracleCount {
			rep.Mismatches += abs64(rep.ScannedCount - rep.OracleCount)
		}
	}

	if err := stopped(ctx); err != nil {
		return nil, err
	}
	// Cold: reopen so the block cache is empty, and empty it again before
	// every lookup, so no probe is served by a block an earlier probe
	// left behind. The reported cold hit rate is the evidence, and it is
	// zero. The operating system's own page cache is still warm, so this
	// is a cold block cache and not a cold disk; a cold disk needs the
	// page cache dropped from outside the process.
	s.Close()
	s, err = spine.Open(cfg.dir, opt)
	if err != nil {
		return nil, err
	}
	watch.enter("cold point lookups")
	probes := g.probes(cfg.lookups)
	rep.Lookups = len(probes)
	hits0, misses0 := s.Stats().CacheHits, s.Stats().CacheMisses
	rep.ColdP50Micros, rep.ColdP99Micros, err = timeLookups(s, g, probes, true)
	if err != nil {
		return nil, err
	}
	st = s.Stats()
	if coldHits, coldMisses := st.CacheHits-hits0, st.CacheMisses-misses0; coldHits+coldMisses > 0 {
		rep.ColdHitRate = float64(coldHits) / float64(coldHits+coldMisses)
	}

	watch.enter("warm point lookups")
	// Warm: one pass to fill the cache, then the same probes timed. The
	// first pass is needed because the cold pass above left the cache
	// empty on purpose.
	if _, _, err = timeLookups(s, g, probes, false); err != nil {
		return nil, err
	}
	st = s.Stats()
	hits0, misses0 = st.CacheHits, st.CacheMisses
	rep.WarmP50Micros, rep.WarmP99Micros, err = timeLookups(s, g, probes, false)
	if err != nil {
		return nil, err
	}
	st = s.Stats()
	if h, mi := st.CacheHits-hits0, st.CacheMisses-misses0; h+mi > 0 {
		rep.CacheHitRate = float64(h) / float64(h+mi)
	}

	if err := stopped(ctx); err != nil {
		return nil, err
	}
	// A key group's share of the time should track its share of the
	// entries, not the size of the spine.
	watch.enter("range reads")
	group := uint16(rand.New(rand.NewPCG(cfg.seed, 99)).IntN(cfg.groups))
	sw := startStopwatch()
	var groupEntries int64
	for e, err := range s.Scan(group, group) {
		if err != nil {
			return nil, err
		}
		_ = e
		groupEntries++
	}
	rep.GroupScanSeconds = sw.elapsed().Seconds()
	rep.GroupScanEntries = groupEntries
	if cfg.fullScan {
		sw = startStopwatch()
		var all int64
		for _, err := range s.ScanAll() {
			if err != nil {
				return nil, err
			}
			all++
		}
		rep.FullScanSeconds = sw.elapsed().Seconds()
		rep.FullScanEntries = all
		if rep.FullScanSeconds > 0 && all > 0 {
			rep.GroupTimeShare = rep.GroupScanSeconds / rep.FullScanSeconds
			rep.GroupEntryShare = float64(groupEntries) / float64(all)
		}
	}
	s.Close()

	after := readGC()
	rep.GCCPUShare = after.cpuShare(before)
	rep.GCCycles = after.cycles - before.cycles
	rep.GCPauseP50Ms, rep.GCPauseP99Ms, rep.GCPauseMaxMs = pausePercentiles(before.pauses, after.pauses)
	rep.HeapLiveBytes, rep.RuntimeBytes = after.heapLive, after.total
	_, peak := memstat.Resident()
	rep.BaseRSSBytes = baseRSS
	rep.PeakRSSBytes = peak
	// What the run should cost on top of whatever the process already
	// held: everything the spine may hold, by its own arithmetic, plus the
	// one batch of changes the harness holds beside it. The arithmetic
	// lives in spine.Options.Footprint so that the limit the run sets and
	// the ceiling it is judged against cannot drift apart.
	rep.RSSCeiling = baseRSS + rep.SpineBudget + rep.HarnessBytes
	if peak > 0 && rep.RSSCeiling > 0 {
		rep.RSSOverBudget = float64(peak) / float64(rep.RSSCeiling)
	}
	watch.stop()
	rep.SampledPeakRSS, rep.SampledPeakPhase, rep.PeakClasses = watch.peak, watch.peakPhase, watch.classes
	runtime.KeepAlive(oracle)
	return rep, nil
}

// limiting names the cost that most of the load time went into, so the
// throughput above it can be acted on.
func limiting(r *Report) string {
	parts := []struct {
		name string
		secs float64
	}{
		{"generating the input (harness, not the spine)", r.GenSeconds},
		{"sorting the write buffer", r.SortSeconds},
		{"encoding, writing and fsyncing runs", r.FlushSeconds},
		{"merging runs", r.MergeSeconds},
	}
	rest := r.LoadSeconds
	top, topName := 0.0, "bookkeeping in Add"
	for _, p := range parts {
		rest -= p.secs
		if p.secs > top {
			top, topName = p.secs, p.name
		}
	}
	if rest > top {
		top, topName = rest, "bookkeeping in Add"
	}
	if r.LoadSeconds <= 0 {
		return topName
	}
	return fmt.Sprintf("%s, %.0f%% of the load", topName, 100*top/r.LoadSeconds)
}

func abs64(x int64) int64 {
	if x < 0 {
		return -x
	}
	return x
}

// verify walks the whole spine and checks every entry against the oracle.
func verify(s *spine.Spine, g *generator, oracle []int64, cfg config) (scanned, mismatches int64, err error) {
	for e, err := range s.ScanAll() {
		if err != nil {
			return scanned, mismatches, err
		}
		ki, ri, ok := g.parse(e.Key, e.Row)
		if !ok {
			mismatches++
			continue
		}
		if want := oracle[ki*cfg.rowsPer+ri]; want != e.Weight {
			mismatches++
		}
		if e.Group != spine.GroupOf(e.Key, uint16(cfg.groups)) {
			mismatches++
		}
		scanned++
	}
	return scanned, mismatches, nil
}

// timeLookups returns the p50 and p99 of a point lookup, in microseconds.
// With cold set, the block cache is emptied before each lookup, so the
// measurement is of a lookup that the cache cannot serve. Emptying it is
// outside the stopwatch.
//
// A probe holds the index of its key, not the key, and the key is written
// into one reused buffer before the stopwatch starts. A hundred thousand
// probes would otherwise be a hundred thousand strings the collector walks
// while the resident set is being measured, and that memory is the
// harness's, not the spine's.
func timeLookups(store *spine.Spine, gen *generator, probes []probe, cold bool) (p50, p99 float64, err error) {
	taken := make([]time.Duration, len(probes))
	var scratch []byte
	for i, lookup := range probes {
		scratch = gen.appendKey(scratch[:0], int(lookup.key))
		key := unsafe.String(&scratch[0], len(scratch))
		if cold {
			store.DropCache()
		}
		sw := startStopwatch()
		if _, err := store.Get(lookup.group, key); err != nil {
			return 0, 0, err
		}
		taken[i] = sw.elapsed()
	}
	slices.Sort(taken)
	return micros(taken, 0.50), micros(taken, 0.99), nil
}

func micros(d []time.Duration, q float64) float64 {
	if len(d) == 0 {
		return 0
	}
	i := min(int(q*float64(len(d))), len(d)-1)
	return float64(d[i].Nanoseconds()) / 1000
}

// ---- the generator -------------------------------------------------

// probe is one key to look up, as the index the generator builds it from
// rather than as the key itself. See timeLookups.
type probe struct {
	group uint16
	key   int32
}

// generator builds the changes. Keys and rows are written into a buffer
// that each batch reuses, so generating fifty million changes does not
// leave fifty million strings for the collector to walk: the measurement
// of the collector must be about the spine, not about the harness.
type generator struct {
	cfg    config
	arena  []byte
	filler []byte
}

func newGen(cfg config) *generator {
	g := &generator{cfg: cfg, filler: make([]byte, 4096)}
	r := rand.New(rand.NewPCG(cfg.seed, 0xf111e5))
	for i := range g.filler {
		g.filler[i] = byte('a' + r.IntN(26))
	}
	return g
}

// change returns the key index, row index and weight of change i. It is a
// pure function of the seed and i, so a crash or a rerun gives the same
// input.
func (g *generator) change(i int) (ki, ri int, w int64) {
	r := rand.New(rand.NewPCG(g.cfg.seed, uint64(i)*2654435761+1))
	ki = r.IntN(g.cfg.keys)
	ri = r.IntN(g.cfg.rowsPer)
	w = 1
	if r.IntN(10) < 3 {
		w = -1
	}
	return ki, ri, w
}

// fill appends n changes starting at index from, and applies them to the
// oracle.
func (g *generator) fill(dst []spine.Entry, from, n int, oracle []int64) []spine.Entry {
	g.arena = g.arena[:0]
	need := n * (g.cfg.keySize + g.cfg.rowSize)
	if cap(g.arena) < need {
		g.arena = make([]byte, 0, need)
	}
	for i := from; i < from+n; i++ {
		ki, ri, w := g.change(i)
		ko := len(g.arena)
		g.arena = g.appendKey(g.arena, ki)
		ro := len(g.arena)
		g.arena = g.appendRow(g.arena, ri)
		key := unsafe.String(&g.arena[ko], ro-ko)
		row := unsafe.String(&g.arena[ro], len(g.arena)-ro)
		if oracle != nil {
			oracle[ki*g.cfg.rowsPer+ri] += w
		}
		dst = append(dst, spine.Entry{
			Group:  spine.GroupOf(key, uint16(g.cfg.groups)),
			Key:    key,
			Row:    row,
			Weight: w,
		})
	}
	return dst
}

// appendKey writes "k", nine digits of the index, then filler.
func (g *generator) appendKey(dst []byte, ki int) []byte {
	dst = append(dst, 'k')
	dst = appendDigits(dst, ki, 9)
	return g.pad(dst, g.cfg.keySize-10, ki)
}

// appendRow writes "r", four digits of the row index, then filler.
func (g *generator) appendRow(dst []byte, ri int) []byte {
	dst = append(dst, 'r')
	dst = appendDigits(dst, ri, 4)
	return g.pad(dst, g.cfg.rowSize-5, ri)
}

func (g *generator) pad(dst []byte, n, salt int) []byte {
	for n > 0 {
		at := (salt * 37) % (len(g.filler) - 1)
		take := min(n, len(g.filler)-at)
		dst = append(dst, g.filler[at:at+take]...)
		n -= take
		salt++
	}
	return dst
}

func appendDigits(dst []byte, v, width int) []byte {
	var buf [20]byte
	n := len(buf)
	for range width {
		n--
		buf[n] = byte('0' + v%10)
		v /= 10
	}
	return append(dst, buf[n:]...)
}

// parse reads back the key and row indexes a generated entry carries.
func (g *generator) parse(key, row string) (ki, ri int, ok bool) {
	if len(key) < 10 || key[0] != 'k' || len(row) < 5 || row[0] != 'r' {
		return 0, 0, false
	}
	ki, err := strconv.Atoi(key[1:10])
	if err != nil {
		return 0, 0, false
	}
	ri, err = strconv.Atoi(row[1:5])
	if err != nil || ki >= g.cfg.keys || ri >= g.cfg.rowsPer {
		return 0, 0, false
	}
	return ki, ri, true
}

// probes returns that many random keys to look up, as key indexes with
// the key group each one hashes to. The key itself is rebuilt at lookup
// time.
func (g *generator) probes(count int) []probe {
	pick := rand.New(rand.NewPCG(g.cfg.seed, 0x10c0))
	out := make([]probe, count)
	var scratch []byte
	for i := range out {
		index := pick.IntN(g.cfg.keys)
		scratch = g.appendKey(scratch[:0], index)
		key := unsafe.String(&scratch[0], len(scratch))
		out[i] = probe{group: spine.GroupOf(key, uint16(g.cfg.groups)), key: int32(index)}
	}
	return out
}

// ---- garbage collector and memory ----------------------------------

type gcSample struct {
	gcCPU    float64
	totalCPU float64
	idleCPU  float64
	cycles   uint64
	heapLive uint64
	total    uint64
	pauses   *metrics.Float64Histogram
}

func readGC() gcSample {
	names := []string{
		"/cpu/classes/gc/total:cpu-seconds",
		"/cpu/classes/total:cpu-seconds",
		"/cpu/classes/idle:cpu-seconds",
		"/gc/cycles/total:gc-cycles",
		"/gc/heap/live:bytes",
		"/memory/classes/total:bytes",
		"/gc/pauses:seconds",
	}
	samples := make([]metrics.Sample, len(names))
	for i, n := range names {
		samples[i].Name = n
	}
	metrics.Read(samples)
	taken := gcSample{
		gcCPU:    samples[0].Value.Float64(),
		totalCPU: samples[1].Value.Float64(),
		idleCPU:  samples[2].Value.Float64(),
		cycles:   samples[3].Value.Uint64(),
		heapLive: samples[4].Value.Uint64(),
		total:    samples[5].Value.Uint64(),
	}
	if hist := samples[6].Value.Float64Histogram(); hist != nil {
		taken.pauses = cloneHistogram(hist)
	}
	return taken
}

func cloneHistogram(hist *metrics.Float64Histogram) *metrics.Float64Histogram {
	return &metrics.Float64Histogram{
		Counts:  slices.Clone(hist.Counts),
		Buckets: slices.Clone(hist.Buckets),
	}
}

// memoryClasses is how the runtime accounts for every byte it has mapped.
// The report prints it at the peak, because peak resident memory is not
// the live heap and the difference is what a memory fix has to act on:
// objects are the live data, unused is the padding inside the spans that
// hold them, free is spans the collector has given up but the scavenger
// has not yet handed back to the operating system, and released is what it
// has handed back and is no longer resident.
type memoryClasses struct {
	Total    uint64 `json:"total"`
	Objects  uint64 `json:"heap_objects"`
	Unused   uint64 `json:"heap_unused"`
	Free     uint64 `json:"heap_free"`
	Released uint64 `json:"heap_released"`
	Stacks   uint64 `json:"stacks"`
	Metadata uint64 `json:"metadata"`
	Other    uint64 `json:"other"`
}

func readMemoryClasses() memoryClasses {
	names := []string{
		"/memory/classes/total:bytes",
		"/memory/classes/heap/objects:bytes",
		"/memory/classes/heap/unused:bytes",
		"/memory/classes/heap/free:bytes",
		"/memory/classes/heap/released:bytes",
		"/memory/classes/heap/stacks:bytes",
		"/memory/classes/os-stacks:bytes",
		"/memory/classes/metadata/mspan/inuse:bytes",
		"/memory/classes/metadata/mcache/inuse:bytes",
		"/memory/classes/metadata/other:bytes",
		"/memory/classes/other:bytes",
	}
	samples := make([]metrics.Sample, len(names))
	for i, name := range names {
		samples[i].Name = name
	}
	metrics.Read(samples)
	value := func(index int) uint64 { return samples[index].Value.Uint64() }
	return memoryClasses{
		Total:    value(0),
		Objects:  value(1),
		Unused:   value(2),
		Free:     value(3),
		Released: value(4),
		Stacks:   value(5) + value(6),
		Metadata: value(7) + value(8) + value(9),
		Other:    value(10),
	}
}

// memWatch samples the resident set often enough to say which phase of the
// measurement reached the peak and how the runtime accounted for its
// memory at that moment. The operating system's own peak is the
// authoritative number; this says what was behind it.
type memWatch struct {
	phase     atomic.Pointer[string]
	peak      int64
	classes   memoryClasses
	peakPhase string
	done      chan struct{}
	gone      chan struct{}
	stopOnce  sync.Once
}

func watchMemory(every time.Duration) *memWatch {
	watch := &memWatch{done: make(chan struct{}), gone: make(chan struct{})}
	watch.enter("starting")
	go func() {
		defer close(watch.gone)
		ticker := time.NewTicker(every)
		defer ticker.Stop()
		for {
			watch.sample()
			select {
			case <-watch.done:
				return
			case <-ticker.C:
			}
		}
	}()
	return watch
}

// enter names the phase the measurement is in, for the peak sample. It is
// called from the measuring goroutine and read by the sampler.
func (watch *memWatch) enter(name string) { watch.phase.Store(&name) }

// sample runs only on the sampler goroutine, so peak, classes and
// peakPhase need no lock of their own; stop reads them after the sampler
// has finished.
func (watch *memWatch) sample() {
	now, _ := memstat.Resident()
	if now <= watch.peak {
		return
	}
	watch.peak, watch.classes = now, readMemoryClasses()
	if name := watch.phase.Load(); name != nil {
		watch.peakPhase = *name
	}
}

// stop ends the sampling and takes one last sample. It is safe to call
// twice, so the measurement can stop it where it reads the result and
// still defer it for the paths that fail first.
func (watch *memWatch) stop() {
	watch.stopOnce.Do(func() {
		close(watch.done)
		<-watch.gone
		watch.sample()
	})
}

// cpuShare is the share of the CPU the process actually used that went
// into collecting, between two samples. It is the number the plan's fail
// condition is about: above about 15% on a large spine, writing our own
// store stops being the right call and bbolt becomes the serious
// alternative.
//
// The idle class has to come out of the denominator.
// /cpu/classes/total:cpu-seconds is the CPU the process *could* have used:
// GOMAXPROCS cores for the whole of the wall clock, the cores that sat
// idle included. The spine's write path is one goroutine, so on a 24-core
// machine most of that total is idle and dividing by it scales the answer
// down by about the core count: a collector costing 3% of the CPU the
// process used reports as 0.13%. The answer would then also move when the
// machine changed size, against AGENTS.md rule 10. /cpu/classes/total
// minus /cpu/classes/idle is the CPU the process really spent, which is
// what a share of CPU means.
func (after gcSample) cpuShare(before gcSample) float64 {
	busy := (after.totalCPU - before.totalCPU) - (after.idleCPU - before.idleCPU)
	collecting := after.gcCPU - before.gcCPU
	if busy <= 0 || collecting <= 0 {
		return 0
	}
	return collecting / busy
}

func pausePercentiles(before, after *metrics.Float64Histogram) (p50, p99, maxMs float64) {
	if after == nil {
		return 0, 0, 0
	}
	counts := slices.Clone(after.Counts)
	if before != nil && len(before.Counts) == len(counts) {
		for i := range counts {
			counts[i] -= before.Counts[i]
		}
	}
	var total uint64
	for _, c := range counts {
		total += c
	}
	if total == 0 {
		return 0, 0, 0
	}
	at := func(q float64) float64 {
		want := uint64(q * float64(total))
		var seen uint64
		for i, c := range counts {
			seen += c
			if seen >= want {
				return after.Buckets[min(i+1, len(after.Buckets)-1)] * 1000
			}
		}
		return after.Buckets[len(after.Buckets)-1] * 1000
	}
	for i := len(counts) - 1; i >= 0; i-- {
		if counts[i] > 0 {
			maxMs = after.Buckets[min(i+1, len(after.Buckets)-1)] * 1000
			break
		}
	}
	return at(0.50), at(0.99), maxMs
}

// ---- output --------------------------------------------------------

func (r *Report) text() string {
	var b strings.Builder
	line := func(format string, args ...any) { fmt.Fprintf(&b, format+"\n", args...) }
	line("spine prototype P1 — measurement")
	if r.Label != "" {
		line("label           %s", r.Label)
	}
	line("when            %s   %s %s   GOMAXPROCS=%d   clock: %s", r.When, r.Go, r.OSArch, r.GOMAXPROCS, r.Clock)
	line("input           %d changes, %d keys x %d rows, %d-byte keys, %d-byte rows, %d key groups",
		r.Changes, r.Keys, r.RowsPerKey, r.KeySize, r.RowSize, r.Groups)
	line("budgets         write buffer %s, block cache %s, block %s, fanout %d, checkpoint every %d changes",
		size(r.MemBudget), size(r.Cache), size(int64(r.BlockSize)), r.Fanout, r.PerEpoch)
	if r.MemLimit > 0 {
		line("                GOMEMLIMIT %s, against a spine footprint of %s", size(r.MemLimit), size(r.SpineBudget))
	}
	line("")
	line("write path")
	line("  load            %.2fs for %d changes = %.0f changes/s", r.LoadSeconds, r.Changes, r.ChangesPerSecond)
	line("  logical in      %s at %.1f MB/s", size(r.LogicalBytes), r.LogicalMBPerSec)
	line("  written to disk %s at %.1f MB/s, write amplification %.2fx",
		size(r.BytesWritten), r.WrittenMBPerSec, r.WriteAmp)
	line("  time split      generate %.2fs, sort %.2fs, encode+write+fsync %.2fs, merge %.2fs",
		r.GenSeconds, r.SortSeconds, r.FlushSeconds, r.MergeSeconds)
	line("  flushes         %d, compactions %d, runs written %d", r.Flushes, r.Compactions, r.RunsWritten)
	line("  limiting cost   %s", r.Limiting)
	line("")
	line("checkpoint")
	line("  size            %s over %d entries, %.1f bytes/entry",
		size(r.CheckpointBytes), r.CheckpointEntries, r.BytesPerEntry)
	if r.MemBudget > 0 {
		line("  state vs memory %.1fx the write-buffer budget, %.1fx the write buffer plus the block cache",
			r.StateOverMem, float64(r.CheckpointBytes)/float64(r.MemBudget+r.Cache))
	}
	line("  runs per level  %v", r.RunsPerLevel)
	if r.CompactSeconds > 0 {
		line("  full compaction %.2fs, %.1f MB/s out, %.0f entries/s", r.CompactSeconds, r.CompactMBPerSec, r.CompactEntriesPS)
	}
	line("")
	line("correctness")
	if r.Verified {
		verdict := "PASS"
		if r.Mismatches != 0 {
			verdict = "FAIL"
		}
		line("  full scan vs map oracle: %s — %d entries scanned, %d in the oracle, %d mismatches (%.1fs)",
			verdict, r.ScannedCount, r.OracleCount, r.Mismatches, r.VerifySecs)
	} else {
		line("  not checked (-verify=false; the oracle is left out so the memory figures are the spine's alone)")
	}
	line("")
	line("point lookups   %d random keys", r.Lookups)
	line("  cold cache      p50 %.1f us, p99 %.1f us, hit rate %.1f%% (the block cache is emptied before every lookup)",
		r.ColdP50Micros, r.ColdP99Micros, 100*r.ColdHitRate)
	line("  warm cache      p50 %.1f us, p99 %.1f us, hit rate %.1f%% (one pass first, to fill the cache)",
		r.WarmP50Micros, r.WarmP99Micros, 100*r.CacheHitRate)
	line("  note            cold means an empty block cache. The operating system's page cache is still warm")
	line("")
	line("range read")
	line("  one key group   %.3fs for %d entries", r.GroupScanSeconds, r.GroupScanEntries)
	if r.FullScanSeconds > 0 {
		line("  whole spine     %.3fs for %d entries", r.FullScanSeconds, r.FullScanEntries)
		line("  shares          %.4f of the time for %.4f of the entries (equal shares means the read is bounded by the group, not by the spine)",
			r.GroupTimeShare, r.GroupEntryShare)
	}
	line("")
	line("garbage collector and memory")
	line("  GC CPU share    %.2f%%   (the plan's fail condition is about 15%% on a spine far larger than memory)", 100*r.GCCPUShare)
	line("  GC cycles       %d", r.GCCycles)
	line("  GC pauses       p50 %.3f ms, p99 %.3f ms, max %.3f ms", r.GCPauseP50Ms, r.GCPauseP99Ms, r.GCPauseMaxMs)
	line("  heap live       %s, mapped by the runtime %s", size(int64(r.HeapLiveBytes)), size(int64(r.RuntimeBytes)))
	if r.PeakRSSBytes > 0 {
		line("  resident set    %s at the start, %s at the peak", size(r.BaseRSSBytes), size(r.PeakRSSBytes))
		line("  against ceiling %s = start %s + spine budget %s + harness %s = %.2fx",
			size(r.RSSCeiling), size(r.BaseRSSBytes), size(r.SpineBudget), size(r.HarnessBytes), r.RSSOverBudget)
		if r.SampledPeakRSS > 0 {
			line("  peak reached in %s (sampled %s, twenty times a second)", r.SampledPeakPhase, size(r.SampledPeakRSS))
			classes := r.PeakClasses
			line("  mapped there    %s = live objects %s + span padding %s + freed, not yet returned %s",
				size(int64(classes.Total)), size(int64(classes.Objects)), size(int64(classes.Unused)), size(int64(classes.Free)))
			line("                  + returned to the OS %s + stacks %s + runtime metadata %s + other %s",
				size(int64(classes.Released)), size(int64(classes.Stacks)), size(int64(classes.Metadata)), size(int64(classes.Other)))
		}
	} else {
		line("  peak RSS        not available on this system; use the runtime figure above")
	}
	if r.PeakDiskBytes > 0 {
		line("")
		line("disk")
		line("  peak            %s under %s, sampled twice a second", size(r.PeakDiskBytes), r.Dir)
		line("  at the end      %s", size(r.FinalDiskBytes))
	}
	return b.String()
}

func size(n int64) string {
	switch {
	case n >= 1<<30:
		return fmt.Sprintf("%.2f GiB", float64(n)/(1<<30))
	case n >= 1<<20:
		return fmt.Sprintf("%.2f MiB", float64(n)/(1<<20))
	case n >= 1<<10:
		return fmt.Sprintf("%.2f KiB", float64(n)/(1<<10))
	}
	return fmt.Sprintf("%d B", n)
}

func parseSize(s string) (int64, error) {
	s = strings.TrimSpace(s)
	if s == "" {
		return 0, fmt.Errorf("empty size")
	}
	mult := int64(1)
	for _, suffix := range []struct {
		s string
		m int64
	}{{"GiB", 1 << 30}, {"MiB", 1 << 20}, {"KiB", 1 << 10}, {"GB", 1 << 30}, {"MB", 1 << 20}, {"KB", 1 << 10}, {"G", 1 << 30}, {"M", 1 << 20}, {"K", 1 << 10}, {"B", 1}} {
		if rest, ok := strings.CutSuffix(s, suffix.s); ok {
			s, mult = strings.TrimSpace(rest), suffix.m
			break
		}
	}
	n, err := strconv.ParseInt(s, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("%q is not a size", s)
	}
	return n * mult, nil
}
