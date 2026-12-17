package dataflow

import (
	"errors"
	"fmt"
	"path/filepath"

	"github.com/uhstray-io/stream/internal/spine"
)

// A graph whose operators keep their keyed state in a spine holds that
// state on local disk instead of in Go maps, so that the state may be
// larger than the memory the process may use. It is opt-in: the engine
// turns it on for a pipeline that was given a memory budget, and every
// pipeline without one keeps the maps it has always used.
//
// The budget is the pipeline's. It is divided between the spines the
// graph's operators ask for, so that the figure a user sets is the figure
// the whole pipeline's operator state holds, not the figure each operator
// holds.

// ErrNoSpineCodec is returned (wrapped) for an operator whose key or row
// type has no byte codec. The spine stores keys and rows as bytes, so a
// typed pipeline over a type it cannot encode stays on the map backend.
var ErrNoSpineCodec = errors.New("dataflow: the state of this operator cannot be kept in a spine")

// ErrSpineState is returned (wrapped) when a checkpoint written by a
// spine-backed pipeline is restored into a map-backed one.
var ErrSpineState = errors.New("dataflow: this checkpoint's operator state is spine-backed")

// spineNode is implemented by stateful nodes that can keep their keyed
// state in a spine.
type spineNode interface {
	// spines is how many spines the node wants, one per keyed index.
	spines() int
	// useSpine moves the node's state into spines under dir, each with
	// share bytes of memory. The node's state must be empty: a graph is
	// switched before it is restored, never after.
	useSpine(dir string, share int64) error
	// closeSpine releases the files the node's spines hold open.
	closeSpine() error
	// spineStats is what the node's spines have counted so far.
	spineStats() spine.Stats
}

// UseSpine makes every operator of the graph that can keep its keyed state
// in a spine do so, under dir, within a memory budget for the whole graph.
// Call it on a fresh graph, before any state is restored.
//
// An operator whose key or row type has no byte codec is left on the map
// backend, because its rows cannot be written as bytes. That is not an
// error: it is the typed API's state, which is in memory as it always was.
func (graph *Graph) UseSpine(dir string, budget int64) error {
	wanted := 0
	for _, node := range graph.nodes {
		if backed, ok := innerOf(node).(spineNode); ok {
			wanted += backed.spines()
		}
	}
	if wanted == 0 {
		return nil
	}
	share := budget / int64(wanted)
	options, bags := spineOptionsFor(share)
	floor := options.Fixed() + bags + minSpineBudget
	if share < floor {
		return fmt.Errorf("dataflow: pipeline %q may keep %d bytes of state in memory, which is %d for each of its %d join indexes, and one needs %d: raise the memory limit",
			graph.name, budget, share, wanted, floor)
	}
	for _, node := range graph.nodes {
		backed, ok := innerOf(node).(spineNode)
		if !ok {
			continue
		}
		nodeDir := filepath.Join(dir, fmt.Sprintf("node-%d", int(node.ID())))
		if err := backed.useSpine(nodeDir, share); err != nil && !errors.Is(err, ErrNoSpineCodec) {
			return err
		}
	}
	graph.spined = true
	return nil
}

// minSpineBudget is the least a spine's write buffer and block cache may
// hold together. Below it the write buffer flushes a run every few rows and
// the spine writes far more than it holds.
const minSpineBudget = 1 << 20

// Spined reports whether the graph's operators keep their state in spines.
func (graph *Graph) Spined() bool { return graph.spined }

// Close releases what the graph's operators hold open: the files of their
// spines. A graph that is replaced, by a reset or by a recompute, must be
// closed, or its run files stay open and the directory cannot be cleaned.
// A graph that was never given a spine holds nothing and Close does
// nothing.
// SpineStats adds up what every spine-backed operator of the graph has
// counted. It is what a measurement needs to say why a run took the time
// it did rather than only how long it took: a Z-set point lookup cannot
// stop early, so it reads every run, and lookups against cache misses is
// the figure that shows when the read path and not the write path is the
// limit.
func (graph *Graph) SpineStats() spine.Stats {
	var total spine.Stats
	for _, node := range graph.nodes {
		backed, ok := innerOf(node).(spineNode)
		if !ok {
			continue
		}
		addStats(&total, backed.spineStats())
	}
	return total
}

// addStats adds every counter of one spine's stats into total.
func addStats(total *spine.Stats, one spine.Stats) {
	total.Adds += one.Adds
	total.Flushes += one.Flushes
	total.Compactions += one.Compactions
	total.RunsWritten += one.RunsWritten
	total.EntriesWritten += one.EntriesWritten
	total.BytesWritten += one.BytesWritten
	total.EntriesMerged += one.EntriesMerged
	total.Lookups += one.Lookups
	total.SortNanos += one.SortNanos
	total.FlushNanos += one.FlushNanos
	total.MergeNanos += one.MergeNanos
	total.CacheHits += one.CacheHits
	total.CacheMisses += one.CacheMisses
}

func (graph *Graph) Close() error {
	var first error
	for _, node := range graph.nodes {
		backed, ok := innerOf(node).(spineNode)
		if !ok {
			continue
		}
		if err := backed.closeSpine(); err != nil && first == nil {
			first = err
		}
	}
	return first
}

// spineOptionsFor returns the options of one spine with share bytes of
// memory: what is left after the fixed part of the footprint and the bags
// the index caches, split two to one between the write buffer and the
// block cache. The write buffer gets the larger part because it is what
// decides how much the spine writes: a buffer half the size writes twice
// as many runs and merges them twice as often.
func spineOptionsFor(share int64) (spine.Options, int64) {
	// The buffers that are neither the write buffer nor the block cache
	// scale with the share, so that a small spine does not spend most of
	// its budget on one megabyte of read-ahead and one of write-ahead.
	options := spine.Options{
		Groups:     spine.DefaultGroups,
		BlockSize:  int(clampBytes(share/256, 4<<10, 64<<10)),
		ScanBuffer: int(clampBytes(share/16, 64<<10, 1<<20)),
		WriteAhead: int(clampBytes(share/16, 64<<10, 1<<20)),
	}
	bags := share / 8
	usable := max(share-options.Fixed()-bags, minSpineBudget)
	options.MemBudget = usable * 2 / 3
	options.CacheBudget = usable - options.MemBudget
	return options, bags
}

// clampBytes keeps a size between a floor and a ceiling.
func clampBytes(size, low, high int64) int64 { return min(max(size, low), high) }

// openSpineIndex opens one spine-backed index under dir.
func openSpineIndex[K, T comparable](dir string, share int64) (*spineIndex[K, T], error) {
	keyCodec, keyOK := bytesCodecOf[K]()
	rowCodec, rowOK := bytesCodecOf[T]()
	if !keyOK || !rowOK {
		return nil, fmt.Errorf("%w: key %T, row %T", ErrNoSpineCodec, *new(K), *new(T))
	}
	options, bags := spineOptionsFor(share)
	store, err := spine.OpenAt(dir, options, nil)
	if err != nil {
		return nil, err
	}
	index := newSpineIndex[K, T](store, uint16(options.Groups), keyCodec, rowCodec, bags)
	index.dir, index.options = dir, options
	return index, nil
}

// A join is the first operator phase 0 moves onto the spine, because a
// join index is the state that grows fastest and because the plan's exit
// check is a join whose state is several times its budget.

// spines implements spineNode: a join keeps one index per side.
func (join *JoinNode[L, R, K, O]) spines() int { return 2 }

// useSpine implements spineNode.
func (join *JoinNode[L, R, K, O]) useSpine(dir string, share int64) error {
	left, err := openSpineIndex[K, L](filepath.Join(dir, "left"), share)
	if err != nil {
		return err
	}
	right, err := openSpineIndex[K, R](filepath.Join(dir, "right"), share)
	if err != nil {
		left.close()
		return err
	}
	join.left, join.right = left, right
	join.log = joinLog[K, L, R]{unkept: true}
	// A probe in parts reads the other side's index from several
	// goroutines, and a spine is read by one. The output does not change:
	// the parts' batches are taken in input order either way.
	join.forks = nil
	return nil
}

// closeSpine implements spineNode.
func (join *JoinNode[L, R, K, O]) closeSpine() error {
	leftErr := join.left.close()
	if err := join.right.close(); err != nil {
		return err
	}
	return leftErr
}

// spineStats implements spineNode.
func (join *JoinNode[L, R, K, O]) spineStats() spine.Stats {
	left, right, spined := join.spineIndexes()
	if !spined {
		return spine.Stats{}
	}
	total := left.store.Stats()
	addStats(&total, right.store.Stats())
	return total
}

// checkpointSpine implements checkpointNode.
func (join *JoinNode[L, R, K, O]) checkpointSpine(epoch uint64) error {
	left, right, spined := join.spineIndexes()
	if !spined {
		return nil
	}
	if err := left.checkpoint(epoch); err != nil {
		return err
	}
	return right.checkpoint(epoch)
}

// canDelta implements deltaCapable: a spine-backed join writes no delta.
// Its runs are already the change since the last checkpoint, and its
// snapshot is the manifest that names them, which is small whatever the
// state holds.
func (join *JoinNode[L, R, K, O]) canDelta() bool {
	_, _, spined := join.spineIndexes()
	return !spined
}
