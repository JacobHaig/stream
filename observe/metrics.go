package observe

import (
	"context"
	"runtime/metrics"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/uhstray-io/stream/budget"
	m "github.com/uhstray-io/stream/internal/metrics"
	"github.com/uhstray-io/stream/internal/processtime"
	"github.com/uhstray-io/stream/table"
)

// Metrics holds the metric families of the service (plan §4.2). The
// recorder updates the update, flow and expectation families; the
// scheduler the source, state and pipeline families; the sampler the
// table and process families.
type Metrics struct {
	Registry *m.Registry

	Updates            *m.CounterVec   // pipeline, cause, state
	UpdateDuration     *m.HistogramVec // pipeline, cause
	Epochs             *m.CounterVec   // pipeline
	EpochRetries       *m.CounterVec   // pipeline
	RowsWritten        *m.CounterVec   // pipeline, table, sign
	RowsRead           *m.CounterVec   // pipeline, table
	BytesWritten       *m.CounterVec   // pipeline, table
	StageDuration      *m.HistogramVec // pipeline, stage
	ExpectationPassed  *m.CounterVec   // pipeline, table, expectation
	ExpectationFailed  *m.CounterVec   // pipeline, table, expectation
	ExpectationDropped *m.CounterVec   // pipeline, table, expectation
	SourceRetries      *m.CounterVec   // pipeline, source
	SourceSkipped      *m.CounterVec   // pipeline, source, unit
	SourceRowsRead     *m.CounterVec   // pipeline, source
	SourceBytesRead    *m.CounterVec   // pipeline, source
	SourceRead         *m.HistogramVec // pipeline, source
	StateRows          *m.GaugeVec     // pipeline, node
	StateRowsUpdated   *m.CounterVec   // pipeline, node
	StateRowsRemoved   *m.CounterVec   // pipeline, node
	StateRowsExpired   *m.CounterVec   // pipeline, node
	LateRows           *m.CounterVec   // pipeline, node
	StateCommit        *m.HistogramVec // pipeline, node
	TableFilesAdded    *m.CounterVec   // pipeline, table
	TableFilesRemoved  *m.CounterVec   // pipeline, table
	Failures           *m.CounterVec   // pipeline, kind
	EpochAllocBytes    *m.CounterVec   // pipeline
	EpochGCPause       *m.CounterVec   // pipeline
	EpochCPU           *m.CounterVec   // pipeline
	EpochHeapBytes     *m.GaugeVec     // pipeline
	EpochInputRate     *m.GaugeVec     // pipeline
	EpochProcessedRate *m.GaugeVec     // pipeline
	TableDecisions     *m.CounterVec   // pipeline, table, decision
	SchemaChanges      *m.CounterVec   // pipeline, table
	SourceBacklog      *m.GaugeVec     // pipeline, source
	SourcePoll         *m.HistogramVec // pipeline
	StateBytes         *m.GaugeVec     // pipeline, node
	PipelineState      *m.GaugeVec     // pipeline, state
	TableBytes         *m.GaugeVec     // pipeline, table
	TableFiles         *m.GaugeVec     // pipeline, table
	TableRows          *m.GaugeVec     // pipeline, table
	TableVersions      *m.GaugeVec     // pipeline, table
	TableLastCommit    *m.GaugeVec     // pipeline, table
	EventLogDropped    *m.CounterVec   // pipeline
	BudgetLimit        *m.GaugeVec     // pipeline, dimension, window, action, unit, estimated
	BudgetUsage        *m.GaugeVec     // pipeline, dimension, window, estimated
	BudgetRatio        *m.GaugeVec     // pipeline, dimension, window
	BudgetState        *m.GaugeVec     // pipeline, state
	BudgetBreaches     *m.CounterVec   // pipeline, dimension, action

	// budgetSeries remembers which budget series a pipeline has, so that
	// a limit that is taken out of the declaration takes its series with
	// it rather than freezing at its last value.
	budgetMu     sync.Mutex
	budgetSeries map[string][][]string
	// TableFreshness and TableFreshnessState carry a series only for a
	// table that declared a freshness bound.
	TableFreshness      *m.GaugeVec // pipeline, table
	TableFreshnessState *m.GaugeVec // pipeline, table, state

	// The compute pools: how long updates waited for a slot, and how
	// many slots are in use and waited for now.
	PoolQueueTime  *m.HistogramVec // pool
	PoolSlotsInUse *m.GaugeVec     // pool
	PoolSlots      *m.GaugeVec     // pool
	PoolQueued     *m.GaugeVec     // pool

	// Notifications counts the notices sent to webhook targets, by
	// outcome: delivered, failed or dropped.
	Notifications *m.CounterVec // target, event, outcome

	rt *runtimeReader
}

// NewMetrics registers the service's metric families in a new registry,
// with process metrics from the OS and Go runtime.
func NewMetrics() *Metrics {
	reg := m.NewRegistry()
	x := &Metrics{Registry: reg, rt: newRuntimeReader()}
	x.Updates = reg.Counter("stream_updates_total", "Updates that ended, by cause and final state.", "pipeline", "cause", "state")
	x.UpdateDuration = reg.Histogram("stream_update_duration_seconds", "How long updates took.", m.DefBuckets, "pipeline", "cause")
	x.Epochs = reg.Counter("stream_epochs_total", "Epochs committed.", "pipeline")
	x.EpochRetries = reg.Counter("stream_epoch_retries_total", "Epoch attempts that failed and were retried.", "pipeline")
	x.RowsWritten = reg.Counter("stream_flow_rows_written_total", "Changes written to tables: sign is added (positive weights) or removed (negative weights).", "pipeline", "table", "sign")
	x.RowsRead = reg.Counter("stream_flow_rows_read_total", "Changes read by the scans of each table's plan.", "pipeline", "table")
	x.BytesWritten = reg.Counter("stream_flow_bytes_written_total", "Bytes written to tables: data files plus log entries.", "pipeline", "table")
	x.StageDuration = reg.Histogram("stream_epoch_stage_seconds", "How long each stage of a committed epoch took: plan, offset_log, read, compute, write, checkpoint.", m.DefBuckets, "pipeline", "stage")
	x.ExpectationPassed = reg.Counter("stream_expectation_passed_total", "Rows that passed an expectation.", "pipeline", "table", "expectation")
	x.ExpectationFailed = reg.Counter("stream_expectation_failed_total", "Rows that failed an expectation.", "pipeline", "table", "expectation")
	x.ExpectationDropped = reg.Counter("stream_expectation_dropped_total", "Rows kept out of a table by an expectation whose policy is drop.", "pipeline", "table", "expectation")
	x.SourceRetries = reg.Counter("stream_source_retries_total", "File or piece retries across all epoch attempts.", "pipeline", "source")
	x.SourceSkipped = reg.Counter("stream_source_skipped_total", "Units of input skipped by committed epochs.", "pipeline", "source", "unit")
	x.SourceRowsRead = reg.Counter("stream_source_rows_read_total", "Changes read from a source.", "pipeline", "source")
	x.SourceBytesRead = reg.Counter("stream_source_bytes_read_total", "Bytes read from a source, where it can say.", "pipeline", "source")
	x.SourceRead = reg.Histogram("stream_source_read_seconds", "How long reading one epoch's data from a source took.", m.DefBuckets, "pipeline", "source")
	x.StateRows = reg.Gauge("stream_state_rows", "Entries an operator's state holds after the last epoch.", "pipeline", "node")
	x.StateRowsUpdated = reg.Counter("stream_state_rows_updated_total", "State entries added or changed.", "pipeline", "node")
	x.StateRowsRemoved = reg.Counter("stream_state_rows_removed_total", "State entries dropped.", "pipeline", "node")
	x.StateRowsExpired = reg.Counter("stream_state_rows_expired_total", "State entries dropped because a watermark passed them.", "pipeline", "node")
	x.LateRows = reg.Counter("stream_late_rows_total", "Rows a watermark dropped because they came too late.", "pipeline", "node")
	x.StateCommit = reg.Histogram("stream_state_commit_seconds", "How long writing an operator's state took at the end of an epoch.", m.DefBuckets, "pipeline", "node")
	x.TableFilesAdded = reg.Counter("stream_table_files_added_total", "Data files added to a table.", "pipeline", "table")
	x.TableFilesRemoved = reg.Counter("stream_table_files_removed_total", "Data files removed from a table.", "pipeline", "table")
	x.Failures = reg.Counter("stream_failures_total", "Epoch attempts that failed, by where the failure came from.", "pipeline", "kind")
	x.EpochAllocBytes = reg.Counter("stream_epoch_alloc_bytes_total", "Heap bytes the process allocated while epochs of this pipeline ran.", "pipeline")
	x.EpochGCPause = reg.Counter("stream_epoch_gc_pause_seconds_total", "Time the world was stopped for GC while epochs of this pipeline ran.", "pipeline")
	x.EpochCPU = reg.Counter("stream_epoch_cpu_seconds_total", "CPU time the process used while epochs of this pipeline ran.", "pipeline")
	x.EpochHeapBytes = reg.Gauge("stream_epoch_heap_bytes", "Live heap at the end of this pipeline's last epoch.", "pipeline")
	x.EpochInputRate = reg.Gauge("stream_epoch_input_rows_per_second", "Input rows of the last epoch over the time since the epoch before it started: the rate its input arrived at.", "pipeline")
	x.EpochProcessedRate = reg.Gauge("stream_epoch_processed_rows_per_second", "Input rows of the last epoch over how long it took: the rate it processed them at.", "pipeline")
	x.TableDecisions = reg.Counter("stream_table_decisions_total", "Decisions for tables when their pipeline started: new, unchanged, schema_grew, recompute, new_data_only, breaking.", "pipeline", "table", "decision")
	x.SchemaChanges = reg.Counter("stream_schema_changes_total", "Schema changes of tables, after the initial schema.", "pipeline", "table")
	x.SourceBacklog = reg.Gauge("stream_source_backlog", "Files or table versions waiting in a source.", "pipeline", "source")
	x.SourcePoll = reg.Histogram("stream_source_poll_seconds", "How long a check of a pipeline's sources took.", []float64{0.001, 0.005, 0.01, 0.05, 0.1, 0.5, 1, 5, 30}, "pipeline")
	x.StateBytes = reg.Gauge("stream_state_bytes", "Size of the operator state at the last checkpoint; node is empty for the whole pipeline.", "pipeline", "node")
	x.PipelineState = reg.Gauge("stream_pipeline_state", "1 for the pipeline's current state, 0 for the others.", "pipeline", "state")
	x.TableBytes = reg.Gauge("stream_table_bytes", "Bytes of a table's live data files.", "pipeline", "table")
	x.TableFiles = reg.Gauge("stream_table_files", "Live data files of a table.", "pipeline", "table")
	x.TableRows = reg.Gauge("stream_table_rows", "Live rows of a table at its latest version.", "pipeline", "table")
	x.TableVersions = reg.Gauge("stream_table_versions", "Latest version of a table.", "pipeline", "table")
	x.TableLastCommit = reg.Gauge("stream_table_last_commit_timestamp_seconds", "Unix time of a table's last commit.", "pipeline", "table")
	x.EventLogDropped = reg.Counter("stream_event_log_dropped_lines_total", "Lines of the event log that could not be read, such as a line a crash left half written. The run model is missing what they held.", "pipeline")
	x.BudgetLimit = reg.Gauge("stream_budget_limit", "A pipeline's declared limit, in the unit of the label: seconds, bytes or a count. estimated is true for cpu and memory, whose figures are process-wide.", "pipeline", "dimension", "window", "action", "unit", "estimated")
	x.BudgetUsage = reg.Gauge("stream_budget_usage", "What the pipeline has used against a limit in the current window, in the same unit. estimated is true for cpu and memory.", "pipeline", "dimension", "window", "estimated")
	x.BudgetRatio = reg.Gauge("stream_budget_usage_ratio", "Usage over the limit: 1 means the limit has been reached.", "pipeline", "dimension", "window")
	x.BudgetState = reg.Gauge("stream_budget_state", "1 for the pipeline's current budget state, 0 for the others: ok, warned, throttled, paused, failed.", "pipeline", "state")
	x.BudgetBreaches = reg.Counter("stream_budget_breaches_total", "Limits passed, by what the engine did: warn, throttle, pause or fail.", "pipeline", "dimension", "action")

	x.TableFreshness = reg.Gauge("stream_table_freshness_seconds", "Measured lag of a table that declared a freshness bound.", "pipeline", "table")
	x.PoolQueueTime = reg.Histogram("stream_pool_queue_seconds", "How long an update waited for a slot of its compute pool (and of the service) before it ran.", []float64{0.01, 0.1, 1, 5, 15, 60, 300, 900, 3600}, "pool")
	x.PoolSlotsInUse = reg.Gauge("stream_pool_slots_in_use", "Updates of a compute pool that hold a slot now.", "pool")
	x.PoolSlots = reg.Gauge("stream_pool_slots", "How many updates of a compute pool may run at once (max_concurrent_updates); 0 is no limit.", "pool")
	x.PoolQueued = reg.Gauge("stream_pool_queued", "Updates of a compute pool that wait for a slot now.", "pool")
	x.Notifications = reg.Counter("stream_notifications_total", "Notices sent to webhook targets, by outcome: delivered, failed (after its retries) or dropped (the target's queue was full, or the service stopped).", "target", "event", "outcome")
	x.TableFreshnessState = reg.Gauge("stream_table_freshness_state", "1 for the table's current freshness level, 0 for the others: ok, warn or breach.", "pipeline", "table", "state")

	reg.CounterFunc("process_cpu_seconds_total", "User and system CPU seconds used by this process.", func() float64 { return x.rt.read().cpuSeconds })
	reg.GaugeFunc("go_memstats_heap_alloc_bytes", "Bytes of live and unswept heap objects.", func() float64 { return float64(x.rt.read().heap) })
	reg.GaugeFunc("go_memory_total_bytes", "Memory mapped by the Go runtime.", func() float64 { return float64(x.rt.read().total) })
	reg.GaugeFunc("go_goroutines", "Goroutines that exist now.", func() float64 { return float64(x.rt.read().goroutines) })
	reg.CounterFunc("go_gc_cycles_total", "Completed GC cycles.", func() float64 { return float64(x.rt.read().gcCycles) })
	reg.CounterFunc("go_gc_pause_seconds_total", "Approximate total time the world was stopped for GC.", func() float64 { return x.rt.read().gcPause })
	return x
}

// SetPipelineState sets stream_pipeline_state for a pipeline.
func (x *Metrics) SetPipelineState(pipeline string, state PipelineState) {
	for _, s := range []PipelineState{PipelineIdle, PipelineQueued, PipelineRunning, PipelineWaiting, PipelinePaused,
		PipelineFailed, PipelineCompleted, PipelineStopped} {
		v := 0.0
		if s == state {
			v = 1
		}
		x.PipelineState.With(pipeline, string(s)).Set(v)
	}
}

// SetBudget publishes where a pipeline's cost budget stands: one limit
// gauge, one usage gauge and one ratio per declared limit, plus the
// pipeline's overall budget state.
//
// Every usage series carries whether the figure is an estimate. CPU and
// memory are read from the whole process, so a per-pipeline number for
// them is attributed, not measured, and a dashboard that hides that would
// be telling its reader something the engine does not know.
func (metrics *Metrics) SetBudget(pipeline string, status []budget.Status, state budget.State) {
	if metrics == nil {
		return
	}
	series := make([][]string, 0, len(status)*3)
	for _, one := range status {
		dimension, window := string(one.Dimension), string(one.Window)
		estimated := strconv.FormatBool(one.Estimated)
		metrics.BudgetLimit.With(pipeline, dimension, window, string(one.Action), string(one.Unit), estimated).Set(one.Limit)
		metrics.BudgetUsage.With(pipeline, dimension, window, estimated).Set(one.Used)
		metrics.BudgetRatio.With(pipeline, dimension, window).Set(one.Ratio)
		series = append(series,
			[]string{"limit", pipeline, dimension, window, string(one.Action), string(one.Unit), estimated},
			[]string{"usage", pipeline, dimension, window, estimated},
			[]string{"ratio", pipeline, dimension, window})
	}
	for _, name := range budget.States {
		value := 0.0
		if name == state {
			value = 1
		}
		metrics.BudgetState.With(pipeline, string(name)).Set(value)
	}
	metrics.forgetOldBudgetSeries(pipeline, series)
}

// CountBudgetBreach counts one limit the engine acted on.
func (metrics *Metrics) CountBudgetBreach(pipeline string, dimension budget.Dimension, action budget.Action) {
	if metrics == nil {
		return
	}
	metrics.BudgetBreaches.With(pipeline, string(dimension), string(action)).Add(1)
}

// forgetOldBudgetSeries removes the series of limits the pipeline no
// longer declares. A gauge left behind would keep reporting the last
// value of a limit that is gone, which is worse than no value at all.
func (metrics *Metrics) forgetOldBudgetSeries(pipeline string, current [][]string) {
	metrics.budgetMu.Lock()
	defer metrics.budgetMu.Unlock()
	if metrics.budgetSeries == nil {
		metrics.budgetSeries = map[string][][]string{}
	}
	for _, old := range metrics.budgetSeries[pipeline] {
		if slices.ContainsFunc(current, func(now []string) bool { return slices.Equal(now, old) }) {
			continue
		}
		switch old[0] {
		case "limit":
			metrics.BudgetLimit.Delete(old[1:]...)
		case "usage":
			metrics.BudgetUsage.Delete(old[1:]...)
		case "ratio":
			metrics.BudgetRatio.Delete(old[1:]...)
		}
	}
	metrics.budgetSeries[pipeline] = current
}

// runtimeSample is one reading of runtime/metrics.
type runtimeSample struct {
	at         time.Time
	cpuSeconds float64 // user plus system
	heap       int64
	total      int64
	goroutines int64
	gcCycles   int64
	gcPause    float64 // seconds, estimated from the pause histogram
}

// runtimeReader reads runtime/metrics, at most once per 100ms.
type runtimeReader struct {
	mu      sync.Mutex
	samples []metrics.Sample
	last    runtimeSample
}

var runtimeNames = []string{
	"/memory/classes/heap/objects:bytes",
	"/memory/classes/total:bytes",
	"/sched/goroutines:goroutines",
	"/gc/cycles/total:gc-cycles",
	"/sched/pauses/total/gc:seconds",
}

func newRuntimeReader() *runtimeReader {
	rr := &runtimeReader{}
	known := map[string]bool{}
	for _, d := range metrics.All() {
		known[d.Name] = true
	}
	for _, n := range runtimeNames {
		if known[n] {
			rr.samples = append(rr.samples, metrics.Sample{Name: n})
		}
	}
	return rr
}

func (rr *runtimeReader) read() runtimeSample {
	rr.mu.Lock()
	defer rr.mu.Unlock()
	now := time.Now()
	if now.Sub(rr.last.at) < 100*time.Millisecond {
		return rr.last
	}
	metrics.Read(rr.samples)
	s := runtimeSample{at: now}
	// The Go runtime CPU counters update at GC boundaries, which can
	// put many intervals of work into a single sample on idle servers.
	s.cpuSeconds = max(rr.last.cpuSeconds, processtime.CPU().Seconds())
	for _, x := range rr.samples {
		switch x.Name {
		case "/memory/classes/heap/objects:bytes":
			s.heap = int64(uintOf(x.Value))
		case "/memory/classes/total:bytes":
			s.total = int64(uintOf(x.Value))
		case "/sched/goroutines:goroutines":
			s.goroutines = int64(uintOf(x.Value))
		case "/gc/cycles/total:gc-cycles":
			s.gcCycles = int64(uintOf(x.Value))
		case "/sched/pauses/total/gc:seconds":
			if x.Value.Kind() == metrics.KindFloat64Histogram {
				h := x.Value.Float64Histogram()
				for i, c := range h.Counts {
					lo, hi := h.Buckets[i], h.Buckets[i+1]
					mid := (lo + hi) / 2
					if lo < -1e300 || lo != lo {
						mid = hi
					}
					if hi > 1e300 {
						mid = lo
					}
					s.gcPause += float64(c) * mid
				}
			}
		}
	}

	rr.last = s
	return s
}

func uintOf(v metrics.Value) uint64 {
	if v.Kind() == metrics.KindUint64 {
		return v.Uint64()
	}
	return 0
}

// TableSize reads the size of a table from its log: live data bytes,
// files and changes, the latest version and the last commit time.
func TableSize(ctx context.Context, location string) (TableStats, []table.Commit, error) {
	commits, err := table.Log(ctx, location)
	if err != nil {
		return TableStats{}, nil, err
	}
	type file struct{ bytes int64 }
	live := map[string]file{}
	var st TableStats
	for _, c := range commits {
		for _, p := range c.Removes {
			delete(live, p)
		}
		for _, a := range c.Adds {
			live[a.Path] = file{a.Bytes}
		}
		t := c.Timestamp
		st.LastCommit = &t
		st.Versions = c.Version
		st.Rows = c.Rows
	}
	for _, f := range live {
		st.Files++
		st.Bytes += f.bytes
	}
	return st, commits, nil
}

// Sampler keeps time series of the process, of table sizes, of state sizes
// and of source backlogs for GET /api/metrics, one sample per interval.
type Sampler struct {
	interval time.Duration
	keep     int
	rt       *runtimeReader

	mu      sync.Mutex
	runtime []RuntimePoint
	tables  map[TableRef][]TablePoint
	state   map[TableRef][]StatePoint // Table holds the node
	stateOf map[TableRef]string       // the table of a node
	sources map[TableRef]*SourceSeries
	prev    runtimeSample
	rows    int64 // rows written so far, for rows/sec
	prevRow int64
}

// NewSampler returns a sampler that keeps keep samples per series (at
// least 2).
func NewSampler(m *Metrics, interval time.Duration, keep int) *Sampler {
	rt := newRuntimeReader()
	if m != nil {
		rt = m.rt
	}
	return &Sampler{interval: interval, keep: max(keep, 2), rt: rt,
		tables: map[TableRef][]TablePoint{}, state: map[TableRef][]StatePoint{}, stateOf: map[TableRef]string{}, sources: map[TableRef]*SourceSeries{}}
}

func trim[T any](list []T, keep int) []T {
	if n := len(list) - keep; n > 0 {
		return slices.Delete(list, 0, n)
	}
	return list
}

// SampleRuntime adds a process sample. running is the number of running
// updates; rows is the total of changes written so far.
func (s *Sampler) SampleRuntime(now time.Time, running int, rows int64) {
	cur := s.rt.read()
	s.mu.Lock()
	defer s.mu.Unlock()
	p := RuntimePoint{T: now.UTC(), HeapBytes: cur.heap, RSSBytes: cur.total, Goroutines: cur.goroutines,
		GCCount: cur.gcCycles, UpdatesRunning: int64(running)}
	if !s.prev.at.IsZero() {
		secs := cur.at.Sub(s.prev.at).Seconds()
		if secs > 0 {
			p.CPUPct = (cur.cpuSeconds - s.prev.cpuSeconds) / secs * 100
			p.RowsPerSec = float64(rows-s.prevRow) / secs
		}
		p.GCPauseNS = int64((cur.gcPause - s.prev.gcPause) * 1e9)
	}
	s.prev, s.prevRow = cur, rows
	s.runtime = trim(append(s.runtime, p), s.keep)
}

// SampleTable adds a table size sample.
func (s *Sampler) SampleTable(now time.Time, pipeline, tbl string, st TableStats) {
	s.mu.Lock()
	defer s.mu.Unlock()
	k := TableRef{pipeline, tbl}
	s.tables[k] = trim(append(s.tables[k], TablePoint{T: now.UTC(), Version: st.Versions, Rows: st.Rows, Bytes: st.Bytes, Files: st.Files}), s.keep)
}

// SampleState adds a state size sample; node is "" for the whole pipeline,
// else "<id> <label>" of a node of table.
func (s *Sampler) SampleState(now time.Time, pipeline, node, table string, bytes int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	k := TableRef{pipeline, node}
	if table != "" {
		s.stateOf[k] = table
	}
	s.state[k] = trim(append(s.state[k], StatePoint{T: now.UTC(), Bytes: bytes}), s.keep)
}

// SampleSource adds a source sample.
func (s *Sampler) SampleSource(now time.Time, pipeline string, st SourceStatus) {
	s.mu.Lock()
	defer s.mu.Unlock()
	k := TableRef{pipeline, st.Name}
	ss, ok := s.sources[k]
	if !ok {
		ss = &SourceSeries{Pipeline: pipeline, Source: st.Name}
		s.sources[k] = ss
	}
	if st.BacklogUnit != "" {
		ss.Unit = st.BacklogUnit
	}
	var since *int64
	if st.LastNewInput != nil {
		ms := now.Sub(*st.LastNewInput).Milliseconds()
		since = &ms
	}
	ss.Points = trim(append(ss.Points, SourcePoint{T: now.UTC(), Backlog: st.Backlog, PollMS: st.PollMS, SinceNewMS: since}), s.keep)
}

// snapshotPoints allocates once for the requested window. Check each
// timestamp because the wall clock can move backwards between samples.
func snapshotPoints[Point any](points []Point, since time.Time, timestamp func(Point) time.Time) []Point {
	result := []Point{}
	for index, point := range points {
		if !since.IsZero() && timestamp(point).Before(since) {
			continue
		}
		if len(result) == 0 {
			result = make([]Point, 0, len(points)-index)
		}
		result = append(result, point)
	}
	return result
}

// Snapshot returns the series with points at or after since (zero: all).
func (s *Sampler) Snapshot(now, since time.Time) MetricSeries {
	s.mu.Lock()
	defer s.mu.Unlock()

	out := MetricSeries{Now: now.UTC(), IntervalMS: s.interval.Milliseconds(), Runtime: snapshotPoints(s.runtime, since, func(point RuntimePoint) time.Time { return point.T }),
		Tables: []TableSeries{}, State: []StateSeries{}, Sources: []SourceSeries{}}
	for k, pts := range s.tables {
		ts := TableSeries{Pipeline: k.Pipeline, Table: k.Table, Points: snapshotPoints(pts, since, func(point TablePoint) time.Time { return point.T })}
		out.Tables = append(out.Tables, ts)
	}
	for k, pts := range s.state {
		ss := StateSeries{Pipeline: k.Pipeline, Node: k.Table, Table: s.stateOf[k], Points: snapshotPoints(pts, since, func(point StatePoint) time.Time { return point.T })}
		out.State = append(out.State, ss)
	}
	for _, src := range s.sources {
		ss := SourceSeries{Pipeline: src.Pipeline, Source: src.Source, Unit: src.Unit, Points: snapshotPoints(src.Points, since, func(point SourcePoint) time.Time { return point.T })}
		out.Sources = append(out.Sources, ss)
	}
	slices.SortFunc(out.Tables, func(a, b TableSeries) int { return cmp2(a.Pipeline, b.Pipeline, a.Table, b.Table) })
	slices.SortFunc(out.State, func(a, b StateSeries) int { return cmp2(a.Pipeline, b.Pipeline, a.Node, b.Node) })
	slices.SortFunc(out.Sources, func(a, b SourceSeries) int { return cmp2(a.Pipeline, b.Pipeline, a.Source, b.Source) })
	return out
}

func cmp2(a1, b1, a2, b2 string) int {
	switch {
	case a1 < b1:
		return -1
	case a1 > b1:
		return 1
	case a2 < b2:
		return -1
	case a2 > b2:
		return 1
	}
	return 0
}
