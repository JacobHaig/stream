package shapes

import (
	"context"
	"fmt"
	"hash/fnv"
	"io"
	"io/fs"
	"log/slog"
	"net/url"
	"os"
	"path/filepath"
	"runtime/metrics"
	"strings"
	"sync"
	"time"

	stream "github.com/uhstray-io/stream"
	"github.com/uhstray-io/stream/bench"
	"github.com/uhstray-io/stream/engine"
	"github.com/uhstray-io/stream/source/files"
	"github.com/uhstray-io/stream/storage"
	"github.com/uhstray-io/stream/table"
)

// The URL schemes of a run. They are handed to the engine with
// engine.WithOpener, so nothing is registered process-wide and nothing
// else in the process can reach them.
const (
	genScheme  = "genfiles"  // the generated input
	lakeScheme = "shapelake" // the tables and checkpoints, in memory
)

// Store says where the tables and the checkpoints live.
type Store string

// The stores. Memory is the default: a run then writes nothing at all.
const (
	Memory Store = "mem"
	Disk   Store = "disk"
)

// Source says where the input files come from.
type Source string

// The sources. Generated files never exist; written ones are put in a
// temporary folder first, which is the only way to see what a real file
// system adds to the cost.
const (
	Generated Source = "mem"
	Written   Source = "disk"
)

// Options configures one run of one shape.
type Options struct {
	Shape
	Seed   uint64
	Width  int // bytes per row
	Format Format
	Store  Store
	Source Source
	// Dir is the run folder. It is needed for a Disk store or a Written
	// source, and is where PeakDisk is measured in every case.
	Dir string
	// Alloc runs the engine with engine.MeasureAllocations, which fills
	// in AllocBytes and AllocObjects. It sets the graph's parallelism to
	// 1, so such a run measures allocations, not throughput.
	Alloc bool
	// MaxEpochs caps how many epochs really run. A shape with more is
	// sampled and its totals are scaled up, with Extrapolated set.
	MaxEpochs int
}

// Inside is the split the file source measured by itself: the time it
// spent listing the folder, fetching bytes, decoding them, and encoding
// and decoding its offset. The parts are sums over goroutines, so for
// work that overlapped they can add up to more than Wall.
type Inside struct {
	List    time.Duration `json:"list"`
	Fetch   time.Duration `json:"fetch"`
	Decode  time.Duration `json:"decode"`
	Offset  time.Duration `json:"offset"`
	Listed  int64         `json:"listed_entries"`
	Fetched int64         `json:"fetched_files"`
	Bytes   int64         `json:"fetched_bytes"`
	Offsets int64         `json:"offset_bytes"`
}

// Result is what one run of one shape did.
type Result struct {
	Shape  `json:",inline"`
	Format Format `json:"format"`
	Width  int    `json:"width"`
	Store  Store  `json:"store"`
	Src    Source `json:"source"`

	// Rows is the rows the tables took in, Epochs the epochs that ran.
	Rows   int64 `json:"rows_in"`
	Epochs int   `json:"epochs"`
	// Checksum is of the table the run built, and does not depend on the
	// order the rows were read in. Two runs of the same shape must give
	// the same one whatever GOMAXPROCS is (AGENTS rule 10).
	Checksum uint64 `json:"checksum"`
	// Wall is the time inside updates, CPU the process CPU time over the
	// same span. CPU/Wall is the average number of busy cores.
	Wall time.Duration `json:"wall"`
	CPU  time.Duration `json:"cpu"`
	// Stages is the engine's own split, by stage name. For a file source
	// most of the fetching and decoding falls in "plan", because that is
	// where Latest runs.
	Stages map[string]time.Duration `json:"stages"`
	Inside Inside                   `json:"inside"`
	// AllocBytes and AllocObjects are from the allocation run, and are 0
	// without one.
	AllocBytes   uint64 `json:"alloc_bytes"`
	AllocObjects uint64 `json:"alloc_objects"`
	PeakHeap     uint64 `json:"peak_heap"`
	// PeakDisk is the largest the run folder got, and PeakLake the
	// largest the tables and checkpoints got, wherever they live.
	PeakDisk int64 `json:"peak_disk"`
	PeakLake int64 `json:"peak_lake"`
	// GenWall is the control: how long one pass over the input takes
	// with no engine at all, listing it once and reading every file. The
	// run pays that cost again inside Wall, because the source reads
	// through the same bucket, so GenWall over Wall is how much of the
	// shape is this package rather than the engine.
	GenWall time.Duration `json:"gen_wall"`
	// Extrapolated says the shape was too slow to finish: SampleEpochs
	// epochs really ran and the rest was worked out from them.
	//
	// An epoch of this shape costs more than the one before it, because
	// the offset and the listing both grow with the files already read.
	// So there are two extrapolations. FlatWall scales the sample up in
	// a straight line, which is a lower bound. Wall fits a line through
	// the per-epoch times of the sample and adds it up over all the
	// epochs, which follows that growth. EarlyPerEpoch and LatePerEpoch
	// are the mean epoch time over the first and the last third of the
	// sample, and are how far apart the two are.
	//
	// Every other total is scaled flat, so every other total of an
	// extrapolated shape is a lower bound too.
	Extrapolated  bool          `json:"extrapolated"`
	SampleEpochs  int           `json:"sample_epochs,omitempty"`
	FlatWall      time.Duration `json:"flat_wall,omitempty"`
	EarlyPerEpoch time.Duration `json:"early_per_epoch,omitempty"`
	LatePerEpoch  time.Duration `json:"late_per_epoch,omitempty"`
}

// RowsPerSec is the rows the run took in per second of update time.
func (r Result) RowsPerSec() float64 {
	if r.Wall <= 0 {
		return 0
	}
	return float64(r.Rows) / r.Wall.Seconds()
}

var quiet = slog.New(slog.DiscardHandler)

// Run runs one shape and returns what it did. The caller owns opts.Dir
// and removes it; Run only writes under it, and only for a Disk store or
// a Written source.
func Run(ctx context.Context, opts Options) (Result, error) {
	res := Result{Shape: opts.Shape, Format: opts.Format, Width: opts.Width, Store: opts.Store, Src: opts.Source,
		Stages: map[string]time.Duration{}}
	gen, err := NewGen(opts.Seed, opts.Files, opts.RowsPerFile, opts.Width, opts.Format)
	if err != nil {
		return res, err
	}
	// The control runs on its own bucket, so it does not disturb what the
	// run reveals.
	control, err := NewGen(opts.Seed, opts.Files, opts.RowsPerFile, opts.Width, opts.Format)
	if err != nil {
		return res, err
	}
	control.Reveal(opts.Files)
	if res.GenWall, err = drainAll(ctx, control); err != nil {
		return res, err
	}

	epochs := max(opts.Shape.Epochs, 1)
	run := epochs
	if opts.MaxEpochs > 0 && epochs > opts.MaxEpochs {
		run = opts.MaxEpochs
		res.Extrapolated, res.SampleEpochs = true, run
	}

	r := &shapeRun{opts: opts, gen: gen}
	if err := r.openStorage(); err != nil {
		return res, err
	}
	e := engine.New(r.engineOptions()...)
	defer e.Stop(context.WithoutCancel(ctx))
	if err := e.Add(r.pipeline(), engine.Triggered()); err != nil {
		return res, err
	}

	var tm files.Timings
	files.MeasureInto(&tm)
	defer files.MeasureInto(nil)

	smp := startSample()
	cpu0 := bench.CPUTime()
	var walls []time.Duration
	for b := range run {
		// Reveal this epoch's share of the files. The last epoch of a
		// full run takes whatever is left over.
		upto := (b + 1) * opts.Files / epochs
		if b == epochs-1 {
			upto = opts.Files
		}
		if upto <= gen.Visible() {
			upto = min(gen.Visible()+1, opts.Files)
		}
		if err := r.reveal(ctx, upto); err != nil {
			return res, err
		}
		t0 := time.Now()
		if _, err := e.RunPipeline(ctx, pipelineName, engine.RunOptions{Cause: "shapes"}); err != nil {
			return res, fmt.Errorf("epoch %d of %d: %w", b+1, run, err)
		}
		walls = append(walls, time.Since(t0))
		res.Wall += walls[b]
		// Measuring what is stored costs a walk of the folder or a
		// listing of the bucket, so it happens about fifty times in a
		// run, not once an epoch: often enough to catch the peak,
		// seldom enough not to show up in the CPU time.
		if b%max(run/50, 1) == 0 || b == run-1 {
			res.PeakDisk = max(res.PeakDisk, dirBytes(opts.Dir))
			res.PeakLake = max(res.PeakLake, r.lakeBytes(ctx))
		}
	}
	res.CPU = bench.CPUTime() - cpu0
	res.PeakHeap = smp.stop()
	files.MeasureInto(nil)

	r.mu.Lock()
	evs := r.events
	r.mu.Unlock()
	for _, ev := range evs {
		res.Epochs++
		for _, s := range ev.Stages {
			res.Stages[s.Name] += time.Duration(s.DurationUS) * time.Microsecond
			res.AllocBytes += s.AllocBytes
			res.AllocObjects += s.AllocObjects
		}
		for _, t := range ev.Tables {
			res.Rows += int64(t.Rows)
		}
	}
	res.Inside = inside(&tm)
	if res.Checksum, err = r.checksum(ctx); err != nil {
		return res, err
	}
	if res.Extrapolated {
		res.EarlyPerEpoch, res.LatePerEpoch = thirds(walls)
		grown := growth(walls, epochs)
		scale(&res, float64(epochs)/float64(run))
		res.FlatWall, res.Wall = res.Wall, grown
		res.Epochs = epochs
	}
	return res, nil
}

// growth estimates what n epochs cost, from the times of the first ones.
// It fits a line through the sample's per-epoch times and adds that line
// up over all n epochs, so a cost that rises with every epoch is
// followed instead of ignored. A sample whose cost does not rise gives
// the same answer as scaling it up flat.
func growth(walls []time.Duration, n int) time.Duration {
	k := len(walls)
	if k < 2 {
		return 0
	}
	// Least squares for d(i) = p + q*i over i = 0..k-1.
	var si, sd, sii, sid float64
	for i, d := range walls {
		x, y := float64(i), d.Seconds()
		si, sd, sii, sid = si+x, sd+y, sii+x*x, sid+x*y
	}
	fk := float64(k)
	den := fk*sii - si*si
	if den == 0 {
		return 0
	}
	q := (fk*sid - si*sd) / den
	p := (sd - q*si) / fk
	// Sum of p + q*i over i = 0..n-1. A fit that slopes down must not
	// make a later epoch cost less than nothing.
	total := 0.0
	for i := range n {
		total += max(p+q*float64(i), 0)
	}
	return time.Duration(total * float64(time.Second))
}

// inside reads the file source's own split out of a Timings.
func inside(tm *files.Timings) Inside {
	var in Inside
	in.List, _, in.Listed = tm.List()
	in.Fetch, in.Fetched, in.Bytes = tm.Fetch()
	in.Decode, _, _ = tm.Decode()
	in.Offset, _, in.Offsets = tm.Offset()
	return in
}

// scale multiplies the totals of a sampled run up to the whole shape.
// The peaks are not scaled: they were really seen.
func scale(r *Result, by float64) {
	d := func(v time.Duration) time.Duration { return time.Duration(float64(v) * by) }
	n := func(v int64) int64 { return int64(float64(v) * by) }
	// GenWall is one pass over the input and stays as it is: it is not a
	// per-epoch cost.
	r.Wall, r.CPU = d(r.Wall), d(r.CPU)
	for k, v := range r.Stages {
		r.Stages[k] = d(v)
	}
	r.Inside.List, r.Inside.Fetch = d(r.Inside.List), d(r.Inside.Fetch)
	r.Inside.Decode, r.Inside.Offset = d(r.Inside.Decode), d(r.Inside.Offset)
	r.Inside.Listed, r.Inside.Fetched = n(r.Inside.Listed), n(r.Inside.Fetched)
	r.Inside.Bytes, r.Inside.Offsets = n(r.Inside.Bytes), n(r.Inside.Offsets)
	r.Rows = n(r.Rows)
	r.AllocBytes, r.AllocObjects = uint64(float64(r.AllocBytes)*by), uint64(float64(r.AllocObjects)*by)
}

// thirds returns the mean epoch time over the first and the last third of
// a sample. A rising cost makes the extrapolation a lower bound.
func thirds(walls []time.Duration) (early, late time.Duration) {
	n := len(walls) / 3
	if n == 0 {
		return 0, 0
	}
	mean := func(v []time.Duration) time.Duration {
		var sum time.Duration
		for _, d := range v {
			sum += d
		}
		return sum / time.Duration(len(v))
	}
	return mean(walls[:n]), mean(walls[len(walls)-n:])
}

const pipelineName = "shapes"

// shapeRun holds the storage and the engine events of one run.
type shapeRun struct {
	opts Options
	gen  *Gen

	lake     storage.Bucket // the in-memory lake, for a Memory store
	landing  storage.Bucket // the folder written files go to
	srcURL   string
	tableURL string
	ckptURL  string

	mu     sync.Mutex
	events []engine.Event
}

// openStorage decides the URLs of the run and opens what they need.
func (r *shapeRun) openStorage() error {
	r.srcURL = genScheme + "://input"
	if r.opts.Source == Written {
		dir := filepath.Join(r.opts.Dir, "landing")
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return err
		}
		b, err := storage.NewLocal(dir)
		if err != nil {
			return err
		}
		r.landing, r.srcURL = b, dir
	}
	if r.opts.Store == Disk {
		r.tableURL = filepath.Join(r.opts.Dir, "lake", "tables")
		r.ckptURL = filepath.Join(r.opts.Dir, "lake", "checkpoints")
		return os.MkdirAll(filepath.Join(r.opts.Dir, "lake"), 0o755)
	}
	r.lake = storage.NewMem()
	r.tableURL = lakeScheme + "://lake/tables"
	r.ckptURL = lakeScheme + "://lake/checkpoints"
	return nil
}

// opener maps this run's two schemes to its buckets and leaves every
// other URL to storage.Open, so no scheme is registered process-wide.
func (r *shapeRun) opener() storage.Opener {
	return func(ctx context.Context, raw string) (storage.Bucket, error) {
		if u, err := url.Parse(raw); err == nil {
			switch u.Scheme {
			case genScheme:
				return r.gen, nil
			case lakeScheme:
				return storage.Sub(r.lake, strings.Trim(u.Host+u.Path, "/"))
			}
		}
		return storage.Open(ctx, raw)
	}
}

func (r *shapeRun) engineOptions() []engine.Option {
	opts := []engine.Option{
		engine.Checkpoints(r.ckptURL),
		engine.Logger(quiet),
		engine.Retries(0),
		engine.KeepCheckpoints(2),
		engine.WithOpener(r.opener()),
		engine.OnEvent(r.collect),
	}
	if r.opts.Alloc {
		opts = append(opts, engine.MeasureAllocations())
	}
	return opts
}

// pipeline is the smallest pipeline that ingests the files: one streaming
// table over read_files, with no per-epoch limits, so one batch of files
// is one epoch.
func (r *shapeRun) pipeline() *stream.Pipeline {
	p := stream.NewPipeline(pipelineName, stream.Storage(r.tableURL))
	src := p.ReadFiles("landing", r.srcURL, stream.Format(r.opts.Format),
		stream.MaxFilesPerEpoch(0), stream.MaxBytesPerEpoch(0))
	p.StreamingTable("ingest", src)
	return p
}

func (r *shapeRun) collect(ev engine.Event) {
	if ev.Type != engine.EventEpochCommitted {
		return
	}
	r.mu.Lock()
	r.events = append(r.events, ev)
	r.mu.Unlock()
}

// reveal makes the first n files readable. With a Written source that
// means writing the new ones into the landing folder first.
func (r *shapeRun) reveal(ctx context.Context, n int) error {
	if r.landing != nil {
		for i := r.gen.Visible(); i < n; i++ {
			r.gen.Reveal(i + 1) // Open refuses a file that is not revealed
			rc, err := r.gen.Open(ctx, r.gen.Key(i))
			if err != nil {
				return err
			}
			err = r.landing.Put(ctx, r.gen.Key(i), rc)
			rc.Close()
			if err != nil {
				return err
			}
		}
		return nil
	}
	r.gen.Reveal(n)
	return nil
}

// checksum reads back the table the run built and sums it. The sum is
// over rows, so it does not depend on the order they were read in: it is
// the same whatever GOMAXPROCS was.
func (r *shapeRun) checksum(ctx context.Context) (uint64, error) {
	ctx = storage.WithOpener(ctx, r.opener())
	schema, batch, err := table.RowSnapshot(ctx, stream.TableLocation(r.tableURL, "ingest"))
	if err != nil {
		return 0, fmt.Errorf("read back the table: %w", err)
	}
	var sum uint64
	var text []byte
	for _, c := range batch {
		text = text[:0]
		for i := range schema.Len() {
			text = append(text, schema.Column(i).Name...)
			text = append(text, '=')
			text = append(text, c.Row.Get(i).String()...)
			text = append(text, ';')
		}
		h := fnv.New64a()
		h.Write(text)
		sum += h.Sum64() * uint64(c.Weight)
	}
	return sum, nil
}

// lakeBytes is the size of the tables and the checkpoints.
func (r *shapeRun) lakeBytes(ctx context.Context) int64 {
	if r.lake == nil {
		return dirBytes(filepath.Join(r.opts.Dir, "lake"))
	}
	var n int64
	for info, err := range r.lake.List(ctx, "") {
		if err != nil {
			return n
		}
		n += info.Size
	}
	return n
}

// drainAll lists the bucket once and reads every file, throwing the
// bytes away. It is the control for a shape: everything this package
// does to deliver the input, with no engine in the way. A shape whose
// wall time is near it is a measurement of this package.
//
// It is a floor, not the whole harness cost: a shape that lists many
// times over many epochs pays the listing again each time.
func drainAll(ctx context.Context, g *Gen) (time.Duration, error) {
	buf := make([]byte, 64<<10)
	t0 := time.Now()
	for _, err := range g.List(ctx, "") {
		if err != nil {
			return 0, err
		}
	}
	for i := range g.Files() {
		rc, err := g.Open(ctx, g.Key(i))
		if err != nil {
			return 0, err
		}
		for {
			_, err := rc.Read(buf)
			if err == io.EOF {
				break
			}
			if err != nil {
				rc.Close()
				return 0, err
			}
		}
		rc.Close()
	}
	return time.Since(t0), nil
}

// ClockTick is the smallest gap this machine's clock can show between two
// readings of time.Now. A span shorter than it reads as 0 or as one whole
// tick, so any figure that rests on few samples is coarse. On Windows the
// tick is about half a millisecond, far longer than it takes to read a
// small file.
func ClockTick() time.Duration {
	smallest := time.Second
	deadline := time.Now().Add(50 * time.Millisecond)
	for time.Now().Before(deadline) {
		// Spin until the clock moves: a fixed number of turns can finish
		// inside one tick and find nothing.
		a := time.Now()
		for {
			if d := time.Since(a); d > 0 {
				smallest = min(smallest, d)
				break
			}
		}
	}
	return smallest
}

// dirBytes is the size of the files under dir, 0 when there is none.
func dirBytes(dir string) int64 {
	if dir == "" {
		return 0
	}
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

// sampler watches the heap while a run goes on.
type sampler struct {
	mu   sync.Mutex
	peak uint64
	done chan struct{}
	wg   sync.WaitGroup
}

var heapMetric = "/memory/classes/heap/objects:bytes"

func heapBytes() uint64 {
	s := []metrics.Sample{{Name: heapMetric}}
	metrics.Read(s)
	return s[0].Value.Uint64()
}

func startSample() *sampler {
	s := &sampler{done: make(chan struct{}), peak: heapBytes()}
	s.wg.Go(func() {
		t := time.NewTicker(2 * time.Millisecond)
		defer t.Stop()
		for {
			select {
			case <-s.done:
				return
			case <-t.C:
				h := heapBytes()
				s.mu.Lock()
				s.peak = max(s.peak, h)
				s.mu.Unlock()
			}
		}
	})
	return s
}

func (s *sampler) stop() uint64 {
	close(s.done)
	s.wg.Wait()
	s.mu.Lock()
	defer s.mu.Unlock()
	return max(s.peak, heapBytes())
}
