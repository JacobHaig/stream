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
	"github.com/uhstray-io/stream/internal/filetiming"
	"github.com/uhstray-io/stream/storage"
	"github.com/uhstray-io/stream/storage/s3/s3test"
	"github.com/uhstray-io/stream/table"
)

// The URL schemes of a run. They are handed to the engine with
// engine.Opener, so nothing is registered process-wide and nothing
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
// system adds to the cost. ObjectStore puts the same generated files on an
// in-process fake S3 server (storage/s3/s3test), which is the only way to
// see what listing over HTTP adds.
const (
	Generated   Source = "mem"
	Written     Source = "disk"
	ObjectStore Source = "s3"
)

// s3Bucket is the bucket an ObjectStore run lands its files in, and
// s3Prefix the prefix inside it.
const (
	s3Bucket = "shapes"
	s3Prefix = "landing"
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
	// Partition puts this many files in each landing folder, the way a
	// lake lands a day at a time, instead of one flat folder. It only
	// applies to a source that is written somewhere (Written,
	// ObjectStore); 0 is one flat folder.
	Partition int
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
func (result Result) RowsPerSec() float64 {
	if result.Wall <= 0 {
		return 0
	}
	return float64(result.Rows) / result.Wall.Seconds()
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

	harness := &shapeRun{opts: opts, gen: gen}
	if err := harness.openStorage(); err != nil {
		return res, err
	}
	defer harness.closeStorage()
	runner := engine.New(harness.engineOptions()...)
	defer runner.Stop(context.WithoutCancel(ctx))
	if err := runner.Add(harness.pipeline(), engine.Triggered()); err != nil {
		return res, err
	}

	var timings filetiming.Timings
	filetiming.MeasureInto(&timings)
	defer filetiming.MeasureInto(nil)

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
		if err := harness.reveal(ctx, upto); err != nil {
			return res, err
		}
		started := time.Now()
		if _, err := runner.RunPipeline(ctx, pipelineName, engine.RunOptions{Cause: "shapes"}); err != nil {
			return res, fmt.Errorf("epoch %d of %d: %w", b+1, run, err)
		}
		walls = append(walls, time.Since(started))
		res.Wall += walls[b]
		// Measuring what is stored costs a walk of the folder or a
		// listing of the bucket, so it happens about fifty times in a
		// run, not once an epoch: often enough to catch the peak,
		// seldom enough not to show up in the CPU time.
		if b%max(run/50, 1) == 0 || b == run-1 {
			res.PeakDisk = max(res.PeakDisk, dirBytes(opts.Dir))
			res.PeakLake = max(res.PeakLake, harness.lakeBytes(ctx))
		}
	}
	res.CPU = bench.CPUTime() - cpu0
	res.PeakHeap = smp.stop()
	filetiming.MeasureInto(nil)

	harness.mutex.Lock()
	evs := harness.events
	harness.mutex.Unlock()
	for _, event := range evs {
		res.Epochs++
		for _, stage := range event.Stages {
			res.Stages[stage.Name] += time.Duration(stage.DurationUS) * time.Microsecond
			res.AllocBytes += stage.AllocBytes
			res.AllocObjects += stage.AllocObjects
		}
		for _, tableEvent := range event.Tables {
			res.Rows += int64(tableEvent.Rows)
		}
	}
	res.Inside = inside(&timings)
	if res.Checksum, err = harness.checksum(ctx); err != nil {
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
func growth(walls []time.Duration, epochs int) time.Duration {
	sampleCount := len(walls)
	if sampleCount < 2 {
		return 0
	}
	// Least squares for d(i) = p + q*i over i = 0..k-1.
	var sumIndex, sumDuration, sii, sid float64
	for i, wall := range walls {
		index, seconds := float64(i), wall.Seconds()
		sumIndex, sumDuration, sii, sid = sumIndex+index, sumDuration+seconds, sii+index*index, sid+index*seconds
	}
	sampleCountFloat := float64(sampleCount)
	den := sampleCountFloat*sii - sumIndex*sumIndex
	if den == 0 {
		return 0
	}
	slope := (sampleCountFloat*sid - sumIndex*sumDuration) / den
	intercept := (sumDuration - slope*sumIndex) / sampleCountFloat
	// Sum of p + q*i over i = 0..n-1. A fit that slopes down must not
	// make a later epoch cost less than nothing.
	total := 0.0
	for i := range epochs {
		total += max(intercept+slope*float64(i), 0)
	}
	return time.Duration(total * float64(time.Second))
}

// inside reads the file source's own split out of a Timings.
func inside(timings *filetiming.Timings) Inside {
	var split Inside
	split.List, _, split.Listed = timings.List()
	split.Fetch, split.Fetched, split.Bytes = timings.Fetch()
	split.Decode, _, _ = timings.Decode()
	split.Offset, _, split.Offsets = timings.Offset()
	return split
}

// scale multiplies the totals of a sampled run up to the whole shape.
// The peaks are not scaled: they were really seen.
func scale(result *Result, factor float64) {
	scaleDuration := func(duration time.Duration) time.Duration { return time.Duration(float64(duration) * factor) }
	scaleCount := func(total int64) int64 { return int64(float64(total) * factor) }
	// GenWall is one pass over the input and stays as it is: it is not a
	// per-epoch cost.
	result.Wall, result.CPU = scaleDuration(result.Wall), scaleDuration(result.CPU)
	for name, duration := range result.Stages {
		result.Stages[name] = scaleDuration(duration)
	}
	result.Inside.List, result.Inside.Fetch = scaleDuration(result.Inside.List), scaleDuration(result.Inside.Fetch)
	result.Inside.Decode, result.Inside.Offset = scaleDuration(result.Inside.Decode), scaleDuration(result.Inside.Offset)
	result.Inside.Listed, result.Inside.Fetched = scaleCount(result.Inside.Listed), scaleCount(result.Inside.Fetched)
	result.Inside.Bytes, result.Inside.Offsets = scaleCount(result.Inside.Bytes), scaleCount(result.Inside.Offsets)
	result.Rows = scaleCount(result.Rows)
	result.AllocBytes, result.AllocObjects = uint64(float64(result.AllocBytes)*factor), uint64(float64(result.AllocObjects)*factor)
}

// thirds returns the mean epoch time over the first and the last third of
// a sample. A rising cost makes the extrapolation a lower bound.
func thirds(walls []time.Duration) (early, late time.Duration) {
	perThird := len(walls) / 3
	if perThird == 0 {
		return 0, 0
	}
	mean := func(durations []time.Duration) time.Duration {
		var sum time.Duration
		for _, duration := range durations {
			sum += duration
		}
		return sum / time.Duration(len(durations))
	}
	return mean(walls[:perThird]), mean(walls[len(walls)-perThird:])
}

const pipelineName = "shapes"

// shapeRun holds the storage and the engine events of one run.
type shapeRun struct {
	opts Options
	gen  *Gen

	lake     storage.Bucket // the in-memory lake, for a Memory store
	landing  storage.Bucket // the folder or bucket written files go to
	objects  *s3test.Server // the fake S3 server, for an ObjectStore source
	srcURL   string
	tableURL string
	ckptURL  string

	mutex  sync.Mutex
	events []engine.Event
}

// openStorage decides the URLs of the run and opens what they need.
func (harness *shapeRun) openStorage() error {
	harness.srcURL = genScheme + "://input"
	switch harness.opts.Source {
	case Written:
		dir := filepath.Join(harness.opts.Dir, "landing")
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return err
		}
		landing, err := storage.NewLocal(dir)
		if err != nil {
			return err
		}
		harness.landing, harness.srcURL = landing, dir
	case ObjectStore:
		harness.objects = s3test.Start()
		harness.objects.CreateBucket(s3Bucket)
		harness.srcURL = "s3://" + s3Bucket + "/" + s3Prefix
		landing, err := harness.objects.Opener()(context.Background(), harness.srcURL)
		if err != nil {
			return err
		}
		harness.landing = landing
	}
	if harness.opts.Store == Disk {
		harness.tableURL = filepath.Join(harness.opts.Dir, "lake", "tables")
		harness.ckptURL = filepath.Join(harness.opts.Dir, "lake", "checkpoints")
		return os.MkdirAll(filepath.Join(harness.opts.Dir, "lake"), 0o755)
	}
	harness.lake = storage.NewMem()
	harness.tableURL = lakeScheme + "://lake/tables"
	harness.ckptURL = lakeScheme + "://lake/checkpoints"
	return nil
}

// closeStorage stops what openStorage started.
func (harness *shapeRun) closeStorage() {
	if harness.objects != nil {
		harness.objects.Close()
		harness.objects = nil
	}
}

// opener maps this run's schemes to its buckets and leaves every other URL
// to storage.Open, so no scheme is registered process-wide.
func (harness *shapeRun) opener() storage.Opener {
	return func(ctx context.Context, raw string) (storage.Bucket, error) {
		if parsed, err := url.Parse(raw); err == nil {
			switch parsed.Scheme {
			case genScheme:
				return harness.gen, nil
			case lakeScheme:
				return storage.Sub(harness.lake, strings.Trim(parsed.Host+parsed.Path, "/"))
			case "s3":
				if harness.objects != nil {
					return harness.objects.Opener()(ctx, raw)
				}
			}
		}
		return storage.Open(ctx, raw)
	}
}

func (harness *shapeRun) engineOptions() []engine.Option {
	opts := []engine.Option{
		engine.Checkpoints(harness.ckptURL),
		engine.Logger(quiet),
		engine.Retries(0),
		engine.KeepCheckpoints(2),
		engine.Opener(harness.opener()),
		engine.OnEvent(harness.collect),
	}
	if harness.opts.Alloc {
		opts = append(opts, engine.MeasureAllocations())
	}
	return opts
}

// pipeline is the smallest pipeline that ingests the files: one streaming
// table over read_files, with no per-epoch limits, so one batch of files
// is one epoch.
func (harness *shapeRun) pipeline() *stream.Pipeline {
	pipeline := stream.NewPipeline(pipelineName, stream.Storage(harness.tableURL))
	src := pipeline.ReadFiles("landing", harness.srcURL, stream.Format(harness.opts.Format),
		stream.MaxFilesPerEpoch(0), stream.MaxBytesPerEpoch(0))
	pipeline.StreamingTable("ingest", src)
	return pipeline
}

func (harness *shapeRun) collect(event engine.Event) {
	if event.Type != engine.EventEpochCommitted {
		return
	}
	harness.mutex.Lock()
	harness.events = append(harness.events, event)
	harness.mutex.Unlock()
}

// landingKey is where file i is written. With Partition set the folders
// fill in key order, so the folders below the newest are finished with,
// which is the shape a date-partitioned lake has.
func (harness *shapeRun) landingKey(file int) string {
	key := harness.gen.Key(file)
	if harness.opts.Partition <= 0 {
		return key
	}
	return fmt.Sprintf("part=%06d/%s", file/harness.opts.Partition, key)
}

// reveal makes the first n files readable. With a Written source that
// means writing the new ones into the landing folder first.
func (harness *shapeRun) reveal(ctx context.Context, upto int) error {
	if harness.landing != nil {
		for i := harness.gen.Visible(); i < upto; i++ {
			harness.gen.Reveal(i + 1) // Open refuses a file that is not revealed
			reader, err := harness.gen.Open(ctx, harness.gen.Key(i))
			if err != nil {
				return err
			}
			err = harness.landing.Put(ctx, harness.landingKey(i), reader)
			reader.Close()
			if err != nil {
				return err
			}
		}
		return nil
	}
	harness.gen.Reveal(upto)
	return nil
}

// checksum reads back the table the run built and sums it. The sum is
// over rows, so it does not depend on the order they were read in: it is
// the same whatever GOMAXPROCS was.
func (harness *shapeRun) checksum(ctx context.Context) (uint64, error) {
	ctx = storage.WithOpener(ctx, harness.opener())
	snapshot, err := table.Read(ctx, stream.TableLocation(harness.tableURL, "ingest"))
	if err != nil {
		return 0, fmt.Errorf("read back the table: %w", err)
	}
	var sum uint64
	var text []byte
	for _, change := range snapshot.Rows {
		text = text[:0]
		for i := range snapshot.Schema.Len() {
			text = append(text, snapshot.Schema.Column(i).Name...)
			text = append(text, '=')
			text = append(text, change.Row.Get(i).String()...)
			text = append(text, ';')
		}
		hasher := fnv.New64a()
		hasher.Write(text)
		sum += hasher.Sum64() * uint64(change.Weight)
	}
	return sum, nil
}

// lakeBytes is the size of the tables and the checkpoints.
func (harness *shapeRun) lakeBytes(ctx context.Context) int64 {
	if harness.lake == nil {
		return dirBytes(filepath.Join(harness.opts.Dir, "lake"))
	}
	var total int64
	for info, err := range harness.lake.List(ctx, "") {
		if err != nil {
			return total
		}
		total += info.Size
	}
	return total
}

// drainAll lists the bucket once and reads every file, throwing the
// bytes away. It is the control for a shape: everything this package
// does to deliver the input, with no engine in the way. A shape whose
// wall time is near it is a measurement of this package.
//
// It is a floor, not the whole harness cost: a shape that lists many
// times over many epochs pays the listing again each time.
func drainAll(ctx context.Context, gen *Gen) (time.Duration, error) {
	buf := make([]byte, 64<<10)
	started := time.Now()
	for _, err := range gen.List(ctx, "") {
		if err != nil {
			return 0, err
		}
	}
	for i := range gen.Files() {
		reader, err := gen.Open(ctx, gen.Key(i))
		if err != nil {
			return 0, err
		}
		for {
			_, err := reader.Read(buf)
			if err == io.EOF {
				break
			}
			if err != nil {
				reader.Close()
				return 0, err
			}
		}
		reader.Close()
	}
	return time.Since(started), nil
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
		start := time.Now()
		for {
			if elapsed := time.Since(start); elapsed > 0 {
				smallest = min(smallest, elapsed)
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
	var total int64
	filepath.WalkDir(dir, func(_ string, dirEntry fs.DirEntry, err error) error {
		if err == nil && !dirEntry.IsDir() {
			if info, err := dirEntry.Info(); err == nil {
				total += info.Size()
			}
		}
		return nil
	})
	return total
}

// sampler watches the heap while a run goes on.
type sampler struct {
	mutex     sync.Mutex
	peak      uint64
	done      chan struct{}
	waitGroup sync.WaitGroup
}

var heapMetric = "/memory/classes/heap/objects:bytes"

func heapBytes() uint64 {
	samples := []metrics.Sample{{Name: heapMetric}}
	metrics.Read(samples)
	return samples[0].Value.Uint64()
}

func startSample() *sampler {
	watcher := &sampler{done: make(chan struct{}), peak: heapBytes()}
	watcher.waitGroup.Go(func() {
		ticker := time.NewTicker(2 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-watcher.done:
				return
			case <-ticker.C:
				heap := heapBytes()
				watcher.mutex.Lock()
				watcher.peak = max(watcher.peak, heap)
				watcher.mutex.Unlock()
			}
		}
	})
	return watcher
}

func (watcher *sampler) stop() uint64 {
	close(watcher.done)
	watcher.waitGroup.Wait()
	watcher.mutex.Lock()
	defer watcher.mutex.Unlock()
	return max(watcher.peak, heapBytes())
}
