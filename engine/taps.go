package engine

import (
	"sync"
	"sync/atomic"
	"time"

	"github.com/uhstray-io/stream/inspect"
	"github.com/uhstray-io/stream/internal/dataflow"
	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/zset"
)

// zsetRows is the shape of a dynamic batch's changes.
type zsetRows = zset.Batch[row.Row]

// A tap is a bounded, deterministic look at the rows that went through a
// node in one epoch. Taps are off unless someone is watching: a runner asks
// the tap set once per epoch whether its pipeline has a watcher, which is
// one atomic load, and does nothing more when the answer is no. Nothing a
// tap does can change what a pipeline computes or writes. It reads the
// output batches the epoch already made, after the epoch committed, and the
// batches are never changed once made.

// DefaultTapRows is how many rows a watched node shows per epoch when the
// watcher asks for no particular number.
const DefaultTapRows = 10

// MaxTapRows is the most rows one watched node may show per epoch.
const MaxTapRows = 500

// DefaultTapHistory is how many epochs a tap set remembers per pipeline, so
// that a panel opened mid-run can compare this epoch with the ones before
// it.
const DefaultTapHistory = 32

// ExpectationTap is what one expectation did to the rows of one epoch.
type ExpectationTap struct {
	Name   string `json:"name"`
	Policy string `json:"policy"`
	Passed int64  `json:"passed"`
	Failed int64  `json:"failed"`
}

// NodeTap is what one node did in one epoch.
type NodeTap struct {
	Node  int    `json:"id"`
	Label string `json:"label"`
	Kind  string `json:"kind"`
	// RowsIn is the changes the node read and RowsOut the changes it
	// wrote. Dropped is the rows a table's expectations kept out of it; it
	// is 0 for every other node, where the panel reads the difference
	// between a step's input and its output instead.
	RowsIn  int   `json:"rows_in"`
	RowsOut int   `json:"rows_out"`
	Dropped int64 `json:"dropped,omitempty"`
	// Added and Removed sum the positive and the negative weights of the
	// output (Removed is positive).
	Added      int64 `json:"added"`
	Removed    int64 `json:"removed"`
	DurationUS int64 `json:"duration_us"`
	// Origin says where the output came from when the node did not run: a
	// recompute by difference gives the nodes of the tables it keeps their
	// stored rows, or does not run them at all. It is empty for a node
	// that ran.
	Origin NodeOrigin `json:"origin,omitempty"`
	// Columns is the output schema, set for a sampled node.
	Columns []inspect.Column `json:"columns,omitempty"`
	// Sample is a bounded sample of the output, set for a sampled node.
	Sample *inspect.Sample `json:"sample,omitempty"`
	// Profiles describes each output column over the sampled rows, not
	// over the whole epoch: a profile of every row of every epoch would
	// cost as much as the pipeline. ProfileRows says how many rows they
	// saw.
	Profiles    []inspect.Profile `json:"profiles,omitempty"`
	ProfileRows int               `json:"profile_rows,omitempty"`
	// Expectations is what each of a table's rules did this epoch.
	Expectations []ExpectationTap `json:"expectations,omitempty"`
}

// Tap is one epoch's data, for every node of a pipeline.
type Tap struct {
	Pipeline string    `json:"pipeline"`
	Epoch    uint64    `json:"epoch"`
	Time     time.Time `json:"time"`
	Nodes    []NodeTap `json:"nodes"`
	// Missed counts the epochs this watcher was too slow to take before
	// this one. It is 0 for a watcher that keeps up.
	Missed int64 `json:"missed,omitempty"`
}

// WatchOptions says what a watcher wants to see.
type WatchOptions struct {
	// Pipeline is the pipeline to watch. It is required.
	Pipeline string
	// Nodes, when it is not empty, holds the only nodes whose rows are
	// sampled. Every node still reports its counts, which are what the
	// graph view needs and cost nothing.
	Nodes []int
	// Rows is how many rows each sampled node shows per epoch, from 1 to
	// MaxTapRows. 0 means DefaultTapRows.
	Rows int
	// Profiles asks for a column profile of each sampled node, over the
	// rows it sampled.
	Profiles bool
}

func (opts WatchOptions) rows() int {
	switch {
	case opts.Rows <= 0:
		return DefaultTapRows
	case opts.Rows > MaxTapRows:
		return MaxTapRows
	}
	return opts.Rows
}

// wants reports whether a node's rows are sampled for this watcher.
func (opts WatchOptions) wants(node int) bool {
	if len(opts.Nodes) == 0 {
		return true
	}
	for _, wanted := range opts.Nodes {
		if wanted == node {
			return true
		}
	}
	return false
}

// Watch is one subscription to a pipeline's taps. Read C until it is
// closed, and call Close when done.
type Watch struct {
	// Frames carries one Tap per epoch. A watcher that does not keep up
	// misses epochs, which the next Tap it takes reports in Missed; it is
	// never blocked and never blocks the pipeline.
	Frames <-chan Tap

	opts   WatchOptions
	taps   *Taps
	frames chan Tap
	missed atomic.Int64
	closed atomic.Bool
}

// Close ends the subscription. It is safe to call more than once.
func (watch *Watch) Close() {
	if watch.closed.Swap(true) {
		return
	}
	watch.taps.remove(watch)
	close(watch.frames)
}

// Taps hands out live samples of the rows going through a running
// pipeline's nodes.
//
// A pipeline with no watcher pays one atomic load per epoch. Give a tap set
// to an engine with WithTaps, and to a server with its own option; the
// engine never imports the server, so the server subscribes through this
// type.
type Taps struct {
	// watching counts the pipelines that have at least one watcher, so
	// that the common case (none) is one load.
	watching atomic.Int64
	// Remember is how many epochs each watched pipeline keeps, for a panel
	// opened mid-run. 0 means DefaultTapHistory.
	Remember int

	mutex    sync.Mutex
	watchers map[string][]*Watch
	past     map[string][]Tap
}

// NewTaps returns an empty tap set.
func NewTaps() *Taps {
	return &Taps{watchers: map[string][]*Watch{}, past: map[string][]Tap{}}
}

// Watch subscribes to a pipeline's taps. The first watcher of a pipeline
// turns its taps on; closing the last one turns them off again.
func (taps *Taps) Watch(opts WatchOptions) *Watch {
	frames := make(chan Tap, 8)
	watch := &Watch{Frames: frames, opts: opts, taps: taps, frames: frames}
	taps.mutex.Lock()
	defer taps.mutex.Unlock()
	if len(taps.watchers[opts.Pipeline]) == 0 {
		taps.watching.Add(1)
	}
	taps.watchers[opts.Pipeline] = append(taps.watchers[opts.Pipeline], watch)
	return watch
}

// History returns the epochs a watched pipeline remembers, oldest first, at
// most limit of them (0: all it has). A pipeline nobody is watching
// remembers nothing.
func (taps *Taps) History(pipeline string, limit int) []Tap {
	if taps == nil {
		return nil
	}
	taps.mutex.Lock()
	defer taps.mutex.Unlock()
	past := taps.past[pipeline]
	if limit > 0 && len(past) > limit {
		past = past[len(past)-limit:]
	}
	return append([]Tap(nil), past...)
}

// Watching reports whether anyone is watching a pipeline. A runner asks
// once per epoch.
func (taps *Taps) Watching(pipeline string) bool {
	if taps == nil || taps.watching.Load() == 0 {
		return false
	}
	taps.mutex.Lock()
	defer taps.mutex.Unlock()
	return len(taps.watchers[pipeline]) > 0
}

func (taps *Taps) remove(watch *Watch) {
	taps.mutex.Lock()
	defer taps.mutex.Unlock()
	list := taps.watchers[watch.opts.Pipeline]
	for index, other := range list {
		if other == watch {
			list = append(list[:index], list[index+1:]...)
			break
		}
	}
	if len(list) == 0 {
		delete(taps.watchers, watch.opts.Pipeline)
		delete(taps.past, watch.opts.Pipeline)
		taps.watching.Add(-1)
		return
	}
	taps.watchers[watch.opts.Pipeline] = list
}

// publish samples the epoch for every watcher of the pipeline and remembers
// it. It runs after the epoch has committed, so a slow watcher can never
// hold a write back, and it only reads batches, which are never changed
// once made.
func (taps *Taps) publish(pipeline string, epoch uint64, graph *dataflow.Graph, result *dataflow.Result) {
	taps.mutex.Lock()
	watchers := append([]*Watch(nil), taps.watchers[pipeline]...)
	keep := taps.Remember
	taps.mutex.Unlock()
	if len(watchers) == 0 {
		return
	}
	if keep <= 0 {
		keep = DefaultTapHistory
	}
	now := time.Now().UTC()
	var remembered *Tap
	for _, watch := range watchers {
		frame := Tap{Pipeline: pipeline, Epoch: epoch, Time: now,
			Nodes: sampleNodes(graph, result, watch.opts), Missed: watch.missed.Swap(0)}
		if remembered == nil {
			remembered = &frame
		}
		select {
		case watch.frames <- frame:
		default:
			watch.missed.Add(1 + frame.Missed)
		}
	}
	taps.mutex.Lock()
	past := append(taps.past[pipeline], *remembered)
	if len(past) > keep {
		past = past[len(past)-keep:]
	}
	taps.past[pipeline] = past
	taps.mutex.Unlock()
}

// sampleNodes builds one epoch's taps for one watcher.
func sampleNodes(graph *dataflow.Graph, result *dataflow.Result, opts WatchOptions) []NodeTap {
	limit := opts.rows()
	nodes := make([]NodeTap, 0, graph.Len())
	for _, node := range graph.Nodes() {
		stats := result.Stats(node.ID())
		boxed := result.Output(node.ID())
		schema, rows := inspect.RowsOf(boxed)
		tap := NodeTap{Node: int(node.ID()), Label: node.Label(), Kind: node.Kind().String(),
			RowsIn: stats.RowsIn, RowsOut: len(rows), DurationUS: stats.Duration.Microseconds()}
		if given, wasGiven := result.Given(node.ID()); wasGiven {
			tap.Origin = NodeSkipped
			if given != nil {
				tap.Origin = NodeStoredRows
			}
		}
		for _, change := range rows {
			if change.Weight > 0 {
				tap.Added += change.Weight
			} else {
				tap.Removed -= change.Weight
			}
		}
		if table, ok := node.(dataflow.Table); ok {
			tap.Dropped = table.DroppedRows()
			for _, expectation := range table.Expectations() {
				tap.Expectations = append(tap.Expectations, ExpectationTap{Name: expectation.Name,
					Policy: expectation.Policy.String(), Passed: expectation.Passed, Failed: expectation.Failed})
			}
		}
		if opts.wants(int(node.ID())) && schema != nil {
			sample := inspect.SampleRows(schema, rows, limit, nil)
			tap.Columns, tap.Sample = sample.Columns, &sample
			if opts.Profiles {
				tap.Profiles = inspect.Profiles(schema, sampled(rows, limit), 0)
				tap.ProfileRows = sample.Shown
			}
		}
		nodes = append(nodes, tap)
	}
	return nodes
}

// sampled returns the changes a sample of limit rows covers, so that a
// profile sees exactly the rows the panel shows.
func sampled(rows zsetRows, limit int) zsetRows {
	picked := inspect.Pick(len(rows), limit)
	if len(picked) == len(rows) {
		return rows
	}
	out := make(zsetRows, len(picked))
	for index, position := range picked {
		out[index] = rows[position]
	}
	return out
}
