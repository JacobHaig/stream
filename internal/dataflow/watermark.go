package dataflow

import (
	"context"
	"io"
	"math"
	"sync/atomic"

	"github.com/uhstray-io/stream/zset"
)

// Watermarks.
//
// A streaming table may declare a watermark on a time column: the largest
// time it has accepted, less a delay. A row below the watermark is late,
// and the table drops it. So every change that passes the table from then
// on has a time at or above the watermark, and an operator downstream may
// forget the state that only such old rows could have changed: a closed
// group, a join row that nothing can match any more.
//
// The watermark moves only at the end of an epoch. All rows of one epoch
// are judged against the watermark the epoch started with, however the
// epoch is cut into pieces, so a file read in pieces gives the same table
// as the same file read at once (ADR-0025). Downstream nodes read the new
// watermark after their own Step of the epoch that moved it.

// Watermark is the watermark of one table in one graph: a time in
// microseconds since the Unix epoch, below which no change arrives any
// more. The node that keeps it moves it; the nodes downstream read it.
type Watermark struct {
	micros atomic.Int64
	set    atomic.Bool
	// judged and judgedSet are the watermark the rows of the epoch now
	// running are judged against: the one it began with.
	judged    atomic.Int64
	judgedSet atomic.Bool
}

// Late reports whether a row with a time of micros (hasTime false: NULL)
// is late in the epoch now running: below the watermark the epoch began
// with, or without a time. The table that quarantines late rows asks it,
// after the watermark node has passed the rows on (PassLate).
func (mark *Watermark) Late(micros int64, hasTime bool) bool {
	return !hasTime || mark.judgedSet.Load() && micros < mark.judged.Load()
}

// Load returns the watermark, and false while there is none: before the
// table has accepted a row, nothing is late.
func (mark *Watermark) Load() (micros int64, known bool) {
	if !mark.set.Load() {
		return 0, false
	}
	return mark.micros.Load(), true
}

func (mark *Watermark) store(micros int64, set bool) {
	mark.micros.Store(micros)
	mark.set.Store(set)
}

// LateCounter is implemented by the nodes that drop late rows: the rows
// with a positive weight that the last Step dropped.
type LateCounter interface {
	LateRows() int64
}

// StateExpirer is implemented by the nodes whose state a watermark bounds:
// the entries the last Step dropped because the watermark passed them.
// They are not in StateChanges' removed, which counts entries that
// emptied.
type StateExpirer interface {
	StateExpired() int64
}

// WatermarkNode passes on the rows of a streaming table that are not late,
// and moves the table's watermark at the end of each epoch.
type WatermarkNode[T any] struct {
	nodeBase
	mark *Watermark
	// at returns the row's time in microseconds, and false when it has
	// none (NULL): such a row is late, as it can never be bounded.
	timeOf func(T) (int64, bool)
	delay  int64 // microseconds
	// newest is the largest time this epoch has accepted so far; seen says
	// whether there is one.
	newest  int64
	seen    bool
	partial bool
	late    int64
	// passLate passes late rows on, for the table to hold them back in its
	// quarantine table, instead of dropping them.
	passLate bool
}

// NewWatermark returns a watermark node over input that keeps mark. delay
// is in microseconds and is not negative.
func NewWatermark[T any](input NodeID, mark *Watermark, timeOf func(T) (int64, bool), delay int64) *WatermarkNode[T] {
	return &WatermarkNode[T]{nodeBase: newBase("watermark", input), mark: mark, timeOf: timeOf, delay: delay}
}

// PassLate makes the node pass late rows on, still counted as late, instead
// of dropping them: the table holds them back in its quarantine table
// (TableNode.QuarantineLate). It returns the node.
func (node *WatermarkNode[T]) PassLate() *WatermarkNode[T] {
	node.passLate = true
	return node
}

// Stateful implements Node: the state is the watermark.
func (node *WatermarkNode[T]) Stateful() bool { return true }

// LateRows implements LateCounter.
func (node *WatermarkNode[T]) LateRows() int64 { return node.late }

func (node *WatermarkNode[T]) setPartial(partial bool) { node.partial = partial }

// Step implements Node.
func (node *WatermarkNode[T]) Step(_ context.Context, inputs []any) (any, error) {
	batch, err := batchOf[T](inputs[0])
	if err != nil {
		return nil, err
	}
	kept := node.keep(batch)
	var out zset.Batch[T]
	if len(kept) == len(batch) {
		out = batch
	} else {
		out = make(zset.Batch[T], 0, len(kept))
		for _, index := range kept {
			out = append(out, batch[index])
		}
	}
	node.settle()
	return out, nil
}

// keep returns the positions of the changes of batch that are not late,
// and notes the newest time among them.
func (node *WatermarkNode[T]) keep(batch zset.Batch[T]) []int {
	node.late = 0
	limit, bounded := node.mark.Load()
	node.mark.judged.Store(limit)
	node.mark.judgedSet.Store(bounded)
	kept := make([]int, 0, len(batch))
	for index, change := range batch {
		micros, hasTime := node.timeOf(change.Row)
		if !hasTime || (bounded && micros < limit) {
			if change.Weight > 0 {
				node.late += change.Weight
			}
			if node.passLate {
				kept = append(kept, index)
			}
			continue
		}
		kept = append(kept, index)
		if change.Weight > 0 && (!node.seen || micros > node.newest) {
			node.newest, node.seen = micros, true
		}
	}
	return kept
}

// settle moves the watermark when the epoch is over.
func (node *WatermarkNode[T]) settle() {
	if node.partial || !node.seen {
		return
	}
	next := node.newest - node.delay
	if node.newest < math.MinInt64+node.delay {
		next = math.MinInt64
	}
	if current, known := node.mark.Load(); !known || next > current {
		node.mark.store(next, true)
	}
	node.seen = false
}

func (node *WatermarkNode[T]) carry(_ context.Context, inputs []any, origins [][]Origin) (any, []Origin, error) {
	batch, err := batchOf[T](inputs[0])
	if err != nil {
		return nil, nil, err
	}
	kept := node.keep(batch)
	out := make(zset.Batch[T], 0, len(kept))
	var from []Origin
	if origins[0] != nil {
		from = make([]Origin, 0, len(kept))
	}
	for _, index := range kept {
		out = append(out, batch[index])
		if origins[0] != nil {
			from = append(from, origins[0][index])
		}
	}
	node.settle()
	return out, from, nil
}

// A row is late or not on its own, against the watermark the epoch began
// with, so every piece passes on at once.
func (node *WatermarkNode[T]) split(inputs []splitInput) (splitMode, bool) {
	return splitPasses, allAppendOnly(inputs)
}

type watermarkState struct {
	Set    bool
	Micros int64
}

// Snapshot implements Node.
func (node *WatermarkNode[T]) Snapshot(writer io.Writer) error {
	micros, set := node.mark.Load()
	return encodeState(writer, watermarkState{Set: set, Micros: micros})
}

// Restore implements Node.
func (node *WatermarkNode[T]) Restore(reader io.Reader) error {
	var state watermarkState
	if err := decodeState(reader, &state); err != nil {
		return err
	}
	node.mark.store(state.Micros, state.Set)
	node.seen = false
	return nil
}
