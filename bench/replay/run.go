package replay

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/uhstray-io/stream"
	"github.com/uhstray-io/stream/engine"
	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/storage"
	"github.com/uhstray-io/stream/table"
)

// Config configures Run.
type Config struct {
	Size Size
	Seed uint64
	// Dir is the run's folder: the lake (tables and checkpoints) and, by
	// default, the input. It must be empty or not exist.
	Dir string
	// Landing is where the input files go. Empty means Dir/landing. A
	// mem:// URL keeps the input out of the file system.
	Landing string
	// KeepInput keeps each input file after the engine has read it. By
	// default a file is deleted once the update that read it has
	// committed, so the input in flight is a few batches and not the
	// whole input.
	KeepInput bool
	// Full delivers every file of the schedule before the first update,
	// so the engine loads the whole input at once instead of batch by
	// batch. The per-batch checks do not apply then (the epochs do not
	// line up with the batches); the final tables are compared, and they
	// must equal those of a batched run of the same seed.
	Full bool
	// Measure turns on the engine's per-step and per-operator
	// allocation counts, which costs a little time and runs the
	// operators one at a time (see engine.MeasureAllocations).
	Measure bool
	// Batches, if above 0, runs only the first Batches batches.
	Batches int
	// Log, if set, is told about each batch, after its checks.
	Log func(BatchStat)
	// Continuous writes the batches back to back while an engine with a
	// continuous trigger picks them up, then checks the final tables
	// only. See RunContinuous.
	Continuous bool
	// Guard, if set, is called before each batch is written; an error
	// stops the run (the command stops when the disk is nearly full).
	Guard func() error
	// OnEvent, if set, is called with every engine event.
	OnEvent func(engine.Event)
	// MemoryLimit, above 0, is the engine's memory limit
	// (engine.MemoryLimit), with the state of the joins on local disk
	// instead of in Go maps (engine.StateOnDisk). The golden file is a
	// row count and a weighted checksum of each table, so it does not
	// depend on the order rows are written in and a run with a limit
	// must match the same golden as one without.
	MemoryLimit int64
	// StateScratch is the directory that state lives in. Empty means
	// Dir/state.
	StateScratch string
}

// BatchStat is what one batch did.
type BatchStat struct {
	Batch              int
	Files              int
	Bytes              int64
	ViewRows, UserRows int64 // records delivered
	Epochs             int
	RowsOut            int64 // changes committed to the tables
	// Work is the bound on any node's input rows (see the package
	// documentation), and MaxRowsIn the largest input of a node, MaxNode.
	Work      int64
	MaxRowsIn int64
	MaxNode   string
	// StateBytes is the operator state the update wrote to the
	// checkpoints, and StateNode the node that wrote the most of it.
	StateBytes int64
	StateNode  string
	Wall       time.Duration // the update, not the writing of files
	// Stages is the time of each step of the update's epochs, in the
	// order of StageNames; the rest of Wall is outside epochs (compiling,
	// restoring state after a restart).
	Stages [len(StageNames)]time.Duration
	// CPU is the CPU time of the process during the update, GCCPU the
	// part the garbage collector used, and PeakHeap the largest heap
	// (live and not yet collected objects) seen during it.
	CPU, GCCPU time.Duration
	PeakHeap   uint64
	// AllocBytes and AllocObjects are what the whole update allocated,
	// LiveHeap the live heap just after it, and GCCycles the number of
	// collections during it.
	AllocBytes, AllocObjects uint64
	LiveHeap                 uint64
	GCCycles                 uint64
	// StageBytes and StageObjects are the part of the update's
	// allocations each step of its epochs made, in the order of
	// StageNames. They are 0 without Config.Measure. What is left over
	// is outside epochs: compiling, and restoring state after a restart.
	StageBytes   [len(StageNames)]uint64
	StageObjects [len(StageNames)]uint64
	// LayerBytes, LayerObjects and LayerRowsIn are the same for each
	// layer of the pipeline, summed over the operators of that layer
	// (see Layer). They are 0 without Config.Measure.
	LayerBytes   [NumLayers]uint64
	LayerObjects [NumLayers]uint64
	LayerRowsIn  [NumLayers]int64
	Restarted    bool // the engine was reopened before this batch
	Checked      bool // every table was compared after this batch
}

// Ratio is MaxRowsIn / Work, or 0 for an empty batch.
func (s BatchStat) Ratio() float64 {
	if s.Work == 0 {
		return 0
	}
	return float64(s.MaxRowsIn) / float64(s.Work)
}

// Result is the outcome of Run.
type Result struct {
	Batches  []BatchStat
	Wall     time.Duration // the whole run, with writing files and checks
	Update   time.Duration // the updates only
	PeakLake int64         // largest size of the tables and checkpoints
	// PeakDisk is the largest the run's folder grew to, and PeakInput
	// the largest the input not yet deleted grew to, wherever it was
	// held. DiskAfter is what the folder holds when Run returns.
	PeakDisk, PeakInput, DiskAfter int64
	// InputOn says where the input went: "disk" or the storage URL.
	InputOn string
	Summary Summary
	// Failures lists the failed checks, at most maxFailures.
	Failures []string
}

const maxFailures = 30

// Worst returns the batch with the largest efficiency ratio.
func (r *Result) Worst() BatchStat {
	var w BatchStat
	for _, s := range r.Batches {
		if s.Ratio() > w.Ratio() {
			w = s
		}
	}
	return w
}

// Summary is the golden record of a run: the final numbers, which depend
// only on the size and the seed.
type Summary struct {
	Size       string `json:"size"`
	Seed       uint64 `json:"seed"`
	Batches    int    `json:"batches"`
	Files      int    `json:"files"`
	InputBytes int64  `json:"input_bytes"`
	InputRows  int64  `json:"input_rows"`
	Views      int64  `json:"views"`         // sum of views_per_hour.views
	Latency    int64  `json:"latency_total"` // sum of views_per_hour.latency_total
	Joined     int64  `json:"joined_views"`  // sum of views_per_country.views
	// Revenue is the sum of revenue_per_page.revenue, exactly; only a
	// Money run has it.
	Revenue string              `json:"revenue_total,omitempty"`
	Tables  map[string]TableSum `json:"tables"`
}

// TableSum is a table's row count and checksum.
type TableSum struct {
	Rows     int64  `json:"rows"`
	Checksum string `json:"checksum"`
}

func tableSum(s Sum) TableSum { return TableSum{s.Rows, fmt.Sprintf("%016x", s.Hash)} }

// GoldenPath is the golden file of a size, in the folder of this package
// at dir.
func GoldenPath(dir, size string) string {
	return filepath.Join(dir, "testdata", size+".golden.json")
}

// ReadGolden reads a golden file; ok is false when it does not exist.
func ReadGolden(path string) (s Summary, ok bool, err error) {
	b, err := os.ReadFile(path)
	if errors.Is(err, fs.ErrNotExist) {
		return s, false, nil
	}
	if err != nil {
		return s, false, err
	}
	return s, true, json.Unmarshal(b, &s)
}

// WriteGolden writes s to path.
func WriteGolden(path string, s Summary) error {
	b, err := json.MarshalIndent(s, "", "  ")
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	return os.WriteFile(path, append(b, '\n'), 0o644)
}

// DiffGolden describes how got differs from want, or returns "".
func DiffGolden(got, want Summary) string {
	g, _ := json.MarshalIndent(got, "", "  ")
	w, _ := json.MarshalIndent(want, "", "  ")
	if string(g) == string(w) {
		return ""
	}
	gl, wl := strings.Split(string(g), "\n"), strings.Split(string(w), "\n")
	var out []string
	for i := range max(len(gl), len(wl)) {
		a, b := "", ""
		if i < len(gl) {
			a = gl[i]
		}
		if i < len(wl) {
			b = wl[i]
		}
		if a != b {
			out = append(out, fmt.Sprintf("  got  %s\n  want %s", strings.TrimSpace(a), strings.TrimSpace(b)))
		}
	}
	return strings.Join(out, "\n")
}

var quiet = slog.New(slog.DiscardHandler)

type runner struct {
	cfg          Config
	gen          *Gen
	oracle       *Oracle
	sql          string
	tables       string // table storage
	ckpt         string // checkpoints
	landURL      string // the landing location, a path or a storage URL
	land         storage.Bucket
	buf          []byte           // the file being written, reused for every file
	sizes        map[string]int64 // bytes of each delivered file not yet deleted
	held         int64            // their total
	streamEngine *engine.Engine
	read         map[string]Sum // the tables as last read by compare
	res          *Result
	mutex        sync.Mutex
	evs          []engine.Event
}

// stateScratch is the directory a spine-backed run keeps its operator
// state in. It is inside the run folder, so a kept run keeps its state and
// `stream serve` over the same folder can go on from it.
func (runner *runner) stateScratch() string {
	if runner.cfg.StateScratch != "" {
		return runner.cfg.StateScratch
	}
	return filepath.Join(runner.cfg.Dir, "lake", "state")
}

// Run delivers the schedule of cfg batch by batch, runs one update after
// each, and checks the engine's work against the oracle. Failed checks are
// in Result.Failures; the error is for a run that could not go on.
func Run(ctx context.Context, cfg Config) (*Result, error) {
	if ents, err := os.ReadDir(cfg.Dir); err == nil && len(ents) > 0 {
		return nil, fmt.Errorf("replay: folder %s is not empty", cfg.Dir)
	}
	g := NewGen(cfg.Size, cfg.Seed)
	landing := cfg.Landing
	if landing == "" {
		landing = filepath.Join(cfg.Dir, "landing")
	}
	land, err := storage.Open(ctx, landing)
	if err != nil {
		return nil, fmt.Errorf("replay: landing %s: %w", landing, err)
	}
	r := &runner{
		cfg: cfg, gen: g, oracle: NewOracle(g), sql: SQL(landing, cfg.Size),
		tables: filepath.Join(cfg.Dir, "lake", "tables"), ckpt: filepath.Join(cfg.Dir, "lake", "checkpoints"),
		landURL: landing, land: land, sizes: map[string]int64{},
		res: &Result{InputOn: landing},
	}
	if err := os.MkdirAll(filepath.Join(cfg.Dir, "pipeline"), 0o755); err != nil {
		return nil, err
	}
	// The SQL is written into the run folder too, so that a kept run can
	// be opened with 'stream serve' or 'stream show'.
	if err := os.WriteFile(filepath.Join(cfg.Dir, "pipeline", "pipeline.sql"), []byte(r.sql), 0o644); err != nil {
		return nil, err
	}
	if err := os.WriteFile(filepath.Join(cfg.Dir, "stream.yaml"), []byte(ProjectYAML), 0o644); err != nil {
		return nil, err
	}
	start := time.Now()
	err = r.run(ctx)
	r.res.Wall = time.Since(start)
	if r.streamEngine != nil {
		r.streamEngine.Stop(context.WithoutCancel(ctx))
	}
	r.res.DiskAfter = dirBytes(cfg.Dir)
	return r.res, err
}

// open makes a new engine, which continues from the checkpoints.
func (r *runner) open() error {
	r.streamEngine = r.newEngine()
	return r.streamEngine.Add(r.pipeline(), engine.Triggered())
}

func (r *runner) pipeline() *stream.Pipeline {
	p := stream.NewPipeline(PipelineName, stream.Storage(r.tables))
	p.SQLFile("pipeline.sql", r.sql)
	return p
}

func (r *runner) newEngine() *engine.Engine {
	opts := []engine.Option{engine.Checkpoints(r.ckpt), engine.Logger(quiet), engine.Retries(0), engine.OnEvent(r.collect)}
	if k := r.cfg.Size.KeepCheckpoints; k > 0 {
		opts = append(opts, engine.KeepCheckpoints(k))
	}
	if r.cfg.Measure {
		opts = append(opts, engine.MeasureAllocations())
	}
	if r.cfg.MemoryLimit > 0 {
		opts = append(opts, engine.MemoryLimit(r.cfg.MemoryLimit), engine.StateOnDisk(r.stateScratch()))
	}
	return engine.New(opts...)
}

// put writes the file of d to the landing bucket and returns its size.
// The bytes go through one buffer that the whole run reuses.
func (runner *runner) put(ctx context.Context, delivery Delivery) (int64, error) {
	buf, fileSize, err := runner.gen.WriteTo(ctx, runner.land, delivery, runner.buf)
	runner.buf = buf
	if err != nil {
		return 0, err
	}
	runner.sizes[delivery.Key()] = fileSize
	runner.held += fileSize
	runner.res.PeakInput = max(runner.res.PeakInput, runner.held)
	return fileSize, nil
}

// drop deletes the input files of batches the engine has read and
// committed, so the input never piles up: at the 1g size that is about
// 1 GiB of files that are written, read once and removed.
//
// It is safe because the engine reads each file exactly once: its offset
// names every file it has processed, and the files it still needs are the
// ones it has not read. The two things that would read an old file again
// — replaying an epoch that did not commit, and recomputing a table from
// the start of history — cannot happen here: an update returns only after
// its epoch commits, and the run's checks fail on any recompute or full
// refresh. So a deletion that was wrong shows up as a failed run, not as
// a wrong result.
func (runner *runner) drop(ctx context.Context, batch Batch) error {
	if runner.cfg.KeepInput {
		return nil
	}
	for _, delivery := range batch {
		key := delivery.Key()
		if err := runner.land.Delete(ctx, key); err != nil {
			return fmt.Errorf("delete %s: %w", key, err)
		}
		runner.held -= runner.sizes[key]
		delete(runner.sizes, key)
	}
	return nil
}

// note records the peak sizes after a batch.
func (runner *runner) note() {
	runner.res.PeakLake = max(runner.res.PeakLake, dirBytes(filepath.Join(runner.cfg.Dir, "lake")))
	runner.res.PeakDisk = max(runner.res.PeakDisk, dirBytes(runner.cfg.Dir))
}

func (r *runner) collect(ev engine.Event) {
	r.mutex.Lock()
	r.evs = append(r.evs, ev)
	r.mutex.Unlock()
	if r.cfg.OnEvent != nil {
		r.cfg.OnEvent(ev)
	}
}

func (r *runner) guard() error {
	if r.cfg.Guard == nil {
		return nil
	}
	return r.cfg.Guard()
}

func (r *runner) failf(format string, args ...any) {
	if len(r.res.Failures) < maxFailures {
		r.res.Failures = append(r.res.Failures, fmt.Sprintf(format, args...))
	}
}

func (r *runner) run(ctx context.Context) error {
	switch {
	case r.cfg.Continuous:
		return r.runContinuous(ctx)
	case r.cfg.Full:
		return r.runFull(ctx)
	}
	if err := r.open(); err != nil {
		return err
	}
	sched := r.gen.Schedule()
	if r.cfg.Batches > 0 {
		sched = sched[:min(r.cfg.Batches, len(sched))]
	}
	sum := Summary{Size: r.cfg.Size.Name, Seed: r.cfg.Seed, Batches: len(sched)}
	for b, batch := range sched {
		st := BatchStat{Batch: b, Files: len(batch)}
		if err := r.guard(); err != nil {
			return fmt.Errorf("batch %d: %w", b, err)
		}
		if b > 0 && b%r.cfg.Size.RestartEvery == 0 {
			if err := r.streamEngine.Stop(ctx); err != nil {
				return err
			}
			if err := r.open(); err != nil {
				return err
			}
			st.Restarted = true
		}
		for _, d := range batch {
			fileSize, err := r.put(ctx, d)
			if err != nil {
				return err
			}
			st.Bytes += fileSize
		}
		r.note()
		eff := r.oracle.Apply(batch)
		st.ViewRows, st.UserRows = eff.ViewRows, eff.UserRows
		sum.Files += len(batch)
		sum.InputBytes += st.Bytes
		sum.InputRows += eff.ViewRows + eff.UserRows

		r.evs = nil
		smp := startSample()
		t0 := time.Now()
		_, err := r.streamEngine.RunPipeline(ctx, PipelineName, engine.RunOptions{Cause: "replay"})
		st.Wall = time.Since(t0)
		smp.end(&st)
		r.res.Update += st.Wall
		if err != nil {
			return fmt.Errorf("batch %d: update: %w", b, err)
		}
		r.mutex.Lock()
		evs := r.evs
		r.mutex.Unlock()
		r.checkBatch(b, batch, eff, evs, &st)

		if err := r.drop(ctx, batch); err != nil {
			return fmt.Errorf("batch %d: %w", b, err)
		}
		if (b+1)%r.cfg.Size.CheckEvery == 0 || b == len(sched)-1 {
			st.Checked = true
			if err := r.compare(ctx, b); err != nil {
				return err
			}
		}
		r.note()
		r.res.Batches = append(r.res.Batches, st)
		if r.cfg.Log != nil {
			r.cfg.Log(st)
		}
	}
	r.summarize(sum)
	return nil
}

// summarize completes sum with the tables as compare last read them, and
// the oracle's totals, and stores it in the result.
func (r *runner) summarize(sum Summary) {
	sum.Tables = map[string]TableSum{}
	for name, s := range r.read {
		sum.Tables[name] = tableSum(s)
	}
	for _, a := range r.oracle.hour.m {
		sum.Views += a.n
		sum.Latency += a.sum
	}
	for _, n := range r.oracle.country.m {
		sum.Joined += n
	}
	if r.gen.Size.Money {
		var cents int64
		for _, total := range r.oracle.revenue.m {
			cents += total.cents
		}
		sum.Revenue = string(AppendCents(nil, cents))
	}
	r.res.Summary = sum
}

// checkBatch checks the events of one update against the oracle's effect
// of its batch.
func (r *runner) checkBatch(b int, batch Batch, eff Effect, evs []engine.Event, st *BatchStat) {
	var epochs []engine.Event
	for _, ev := range evs {
		switch ev.Type {
		case engine.EventEpochCommitted:
			epochs = append(epochs, ev)
		case engine.EventFullRefresh:
			r.failf("batch %d: full refresh (%s)", b, ev.Cause)
		case engine.EventEpochFailed, engine.EventRunFailed, engine.EventEpochRetry:
			r.failf("batch %d: %s: %s", b, ev.Type, ev.Error)
		case engine.EventTableDecision:
			switch ev.Decision {
			case engine.DecisionFullRefresh, engine.DecisionRecompute, engine.DecisionBreaking:
				r.failf("batch %d: table %s: decision %s (%s)", b, ev.Table, ev.Decision, ev.Message)
			}
		}
	}
	st.Epochs = len(epochs)
	for _, ep := range epochs {
		r.addEpoch(ep, st)
	}

	// One update of a non-empty batch is one epoch; an empty batch
	// commits nothing.
	if len(batch) > 0 && len(epochs) != 1 {
		r.failf("batch %d: %d files took %d epochs, want 1", b, len(batch), len(epochs))
	}

	srcRows := map[string]int64{}
	got := map[string]Delta{}
	for _, ep := range epochs {
		if ep.Cause == engine.CauseRecompute {
			r.failf("batch %d: epoch %d is a recompute", b, ep.Epoch)
		}
		for _, n := range ep.Nodes {
			if isSource(n.Label) {
				srcRows[n.Label] += int64(n.Rows)
			}
		}
		for _, t := range ep.Tables {
			d := got[t.Name]
			got[t.Name] = Delta{d.Added + t.Added, d.Removed + t.Removed}
			st.RowsOut += int64(t.Rows)
			if len(batch) == 0 && t.Committed {
				r.failf("batch %d: empty batch committed table %s (+%d -%d)", b, t.Name, t.Added, t.Removed)
			}
		}
	}

	// Each source read exactly the rows of the files delivered to it.
	for label, n := range srcRows {
		want := eff.UserRows
		if strings.Contains(label, TRaw) {
			want = eff.ViewRows
		}
		if n != want {
			r.failf("batch %d: source %q read %d rows, the batch delivered %d", b, label, n, want)
		}
	}

	// Each table committed exactly the oracle's difference.
	for _, name := range r.gen.Tables() {
		if got[name] != eff.Tables[name] {
			r.failf("batch %d: table %s committed +%d -%d, the oracle's difference is +%d -%d",
				b, name, got[name].Added, got[name].Removed, eff.Tables[name].Added, eff.Tables[name].Removed)
		}
	}

	// No node reads more rows than the batch's work.
	st.Work = eff.ViewRows + 2*eff.UserRows + eff.Fanout
	for _, d := range eff.Tables {
		st.Work += d.Added + d.Removed
	}
	for _, ep := range epochs {
		for _, n := range ep.Nodes {
			if int64(n.RowsIn) > st.MaxRowsIn {
				st.MaxRowsIn, st.MaxNode = int64(n.RowsIn), n.Label
			}
		}
	}
	if st.MaxRowsIn > st.Work {
		r.failf("batch %d: node %q read %d rows, more than the batch's work %d", b, st.MaxNode, st.MaxRowsIn, st.Work)
	}
	for _, ep := range epochs {
		r.stateWritten(ep.Epoch, st)
	}
}

// stateWritten adds the state files that epoch wrote to st. It reads the
// epoch's state manifest, state/<epoch>.json in the checkpoints, which
// lists each stateful node's files with the epoch that wrote them. A
// missing or unreadable manifest counts nothing: this is a measure, not a
// check.
func (r *runner) stateWritten(epoch uint64, st *BatchStat) {
	b, err := os.ReadFile(filepath.Join(r.ckpt, PipelineName, "state", fmt.Sprintf("%020d.json", epoch)))
	if err != nil {
		return
	}
	var m struct {
		Nodes []struct {
			Label string
			Files []struct {
				Epoch uint64
				Size  int64
			}
		}
	}
	if json.Unmarshal(b, &m) != nil {
		return
	}
	var most int64
	for _, n := range m.Nodes {
		var size int64
		for _, f := range n.Files {
			if f.Epoch == epoch {
				size += f.Size
			}
		}
		st.StateBytes += size
		if size > most {
			most, st.StateNode = size, n.Label
		}
	}
}

// isSource reports whether a node label is that of a file source.
func isSource(label string) bool {
	return strings.HasPrefix(label, "source ")
}

// compare reads every table and compares it with the oracle.
func (r *runner) compare(ctx context.Context, b int) error {
	gold := r.oracle.Gold()
	if d := diffRows(gold, r.oracle.GoldFromScratch()); d != "" {
		r.failf("batch %d: the oracle's gold tables differ from a recomputation: %s", b, d)
	}
	sums := r.oracle.Sums()
	r.read = map[string]Sum{}
	for _, name := range r.gen.Tables() {
		want, isGold := gold[name]
		var rows map[string]int64
		if isGold {
			rows = map[string]int64{}
		}
		s, err := readTable(ctx, filepath.Join(r.tables, name), rows)
		if err != nil {
			return fmt.Errorf("batch %d: %w", b, err)
		}
		if isGold {
			if d := diffRows(map[string]map[string]int64{name: rows}, map[string]map[string]int64{name: want}); d != "" {
				r.failf("batch %d: %s", b, d)
			}
		}
		r.read[name] = s
		if s != sums[name] {
			r.failf("batch %d: table %s has %d rows (checksum %016x), the oracle has %d (checksum %016x)",
				b, name, s.Rows, s.Hash, sums[name].Rows, sums[name].Hash)
		}
	}
	return nil
}

// readTable reads the table at loc, returning its size and checksum; with
// rows set, it also fills rows with its rows as text.
func readTable(ctx context.Context, loc string, rows map[string]int64) (Sum, error) {
	snapshot, err := table.Read(ctx, loc)
	if err != nil {
		return Sum{}, fmt.Errorf("read %s: %w", loc, err)
	}
	var s Sum
	var text Row
	for _, c := range snapshot.Rows {
		text = text[:0]
		for i := range snapshot.Schema.Len() {
			name, v := snapshot.Schema.Column(i).Name, c.Row.Get(i)
			switch v.Kind() {
			case row.KindNull:
				text = text.Null(name)
			case row.KindInt:
				text = text.Int(name, v.Int())
			case row.KindString:
				text = text.Str(name, v.Str())
			case row.KindTimestamp:
				text = text.Int(name, v.Micros())
			case row.KindDecimal:
				text = text.Text(name, v.String()) // its digits, as the oracle writes them
			default:
				return Sum{}, fmt.Errorf("read %s: column %s has unexpected kind %s", loc, name, v.Kind())
			}
		}
		s.add(text, c.Weight)
		if rows != nil {
			rows[string(text)] += c.Weight
		}
	}
	return s, nil
}

// diffRows names the first rows that differ between got and want, table
// by table, or returns "".
func diffRows(got, want map[string]map[string]int64) string {
	var out []string
	for _, name := range slices.Sorted(maps.Keys(want)) {
		g, w := got[name], want[name]
		if maps.Equal(g, w) {
			continue
		}
		var lines []string
		for k, n := range w {
			if g[k] != n {
				lines = append(lines, fmt.Sprintf("    %s: got x%d, want x%d", k, g[k], n))
			}
		}
		for k, n := range g {
			if _, ok := w[k]; !ok {
				lines = append(lines, fmt.Sprintf("    %s: got x%d, want none", k, n))
			}
		}
		slices.Sort(lines)
		if len(lines) > 5 {
			lines = append(lines[:5], fmt.Sprintf("    ... %d more", len(lines)-5))
		}
		out = append(out, fmt.Sprintf("table %s: %d rows, want %d; first differences:\n%s", name, len(g), len(w), strings.Join(lines, "\n")))
	}
	return strings.Join(out, "\n")
}

// dirBytes is the size of the files under dir.
func dirBytes(dir string) int64 {
	var n int64
	filepath.WalkDir(dir, func(_ string, d fs.DirEntry, err error) error {
		if err == nil && !d.IsDir() {
			if info, err := d.Info(); err == nil {
				n += info.Size()
			}
		}
		return nil
	})
	return n
}
