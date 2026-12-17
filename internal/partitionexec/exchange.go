package partitionexec

import (
	"cmp"
	"context"
	"slices"
	"strings"
	"sync/atomic"

	"github.com/uhstray-io/stream/internal/dataflow"
	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/zset"
)

// gate opens when a number of slots have passed it. What a slot wrote before
// it passed can be read by everyone who has waited.
type gate struct {
	left atomic.Int32
	open chan struct{}
}

func newGate(slots int) *gate {
	made := &gate{open: make(chan struct{})}
	made.left.Store(int32(slots))
	return made
}

// pass records that so many slots are done.
func (passed *gate) pass(slots int) {
	if slots > 0 && passed.left.Add(int32(-slots)) == 0 {
		close(passed.open)
	}
}

// wait returns when the gate is open, or with an error when the epoch ends
// before that.
func (passed *gate) wait(ctx context.Context) error {
	select {
	case <-passed.open:
		return nil
	case <-ctx.Done():
		return context.Cause(ctx)
	}
}

// parcel is what one slot sends in one exchange: its rows, put together by
// the slot they go to and otherwise in the order they were in.
type parcel struct {
	schema *row.Schema
	rows   zset.Batch[row.Row]
	starts []int // rows[starts[slot]:starts[slot+1]] go to slot; nil means no rows
}

// to returns the rows that go to a slot.
func (sent parcel) to(slot int) zset.Batch[row.Row] {
	if sent.starts == nil {
		return nil
	}
	return sent.rows[sent.starts[slot]:sent.starts[slot+1]]
}

// router splits batches for one partition. It keeps a buffer between them,
// so only one goroutine may use it.
type router struct{ targets []uint16 }

// split puts the rows of a batch together by the slot that owns their key.
func (router *router) split(batch dataflow.RowBatch, slots int, key func(row.Row) row.Row) parcel {
	sent := parcel{schema: batch.Schema}
	if len(batch.Rows) == 0 {
		return sent
	}
	sent.starts = make([]int, slots+1)
	if slots == 1 {
		sent.rows, sent.starts[1] = batch.Rows, len(batch.Rows)
		return sent
	}
	router.targets = slices.Grow(router.targets[:0], len(batch.Rows))[:len(batch.Rows)]
	for place, change := range batch.Rows {
		target := slotOf(groupOf(key(change.Row)), slots)
		router.targets[place] = uint16(target)
		sent.starts[target+1]++
	}
	for slot := range slots {
		sent.starts[slot+1] += sent.starts[slot]
	}
	next := slices.Clone(sent.starts)
	sent.rows = make(zset.Batch[row.Row], len(batch.Rows))
	for place, change := range batch.Rows {
		target := router.targets[place]
		sent.rows[next[target]] = change
		next[target]++
	}
	return sent
}

// collect returns what all slots sent to one slot, in the order of the slots
// that sent it. So if their rows were consecutive pieces of one batch, the
// rows of every key are in the order of that batch.
func collect(parcels []parcel, slot int) dataflow.RowBatch {
	total := 0
	for _, sent := range parcels {
		total += len(sent.to(slot))
	}
	got := dataflow.RowBatch{Schema: parcels[slot].schema}
	if total == 0 {
		return got
	}
	got.Rows = make(zset.Batch[row.Row], 0, total)
	for _, sent := range parcels {
		got.Rows = append(got.Rows, sent.to(slot)...)
	}
	return got
}

// sortRows gives the rows of one slot an order that depends only on what
// they are. Changes of one row stay apart, additions first.
func sortRows(rows zset.Batch[row.Row]) {
	slices.SortFunc(rows, func(one, two zset.Change[row.Row]) int {
		if order := strings.Compare(one.Row.Encoding(), two.Row.Encoding()); order != 0 {
			return order
		}
		return cmp.Compare(two.Weight, one.Weight)
	})
}

// committed is a row in the order in which deltas are committed.
type committed struct {
	change zset.Change[row.Row]
	group  uint16 // the key group of the whole row
}

// commitOrder sorts the rows of one slot by (key group of the row, row) and
// adds equal ones together. A slot owns consecutive key groups, so the
// results of all slots one after another are in that order too, without a
// merge.
func commitOrder(rows zset.Batch[row.Row]) zset.Batch[row.Row] {
	if len(rows) == 0 {
		return nil
	}
	ordered := make([]committed, len(rows))
	for place, change := range rows {
		ordered[place] = committed{change: change, group: groupOf(change.Row)}
	}
	slices.SortFunc(ordered, func(one, two committed) int {
		if order := cmp.Compare(one.group, two.group); order != 0 {
			return order
		}
		return strings.Compare(one.change.Row.Encoding(), two.change.Row.Encoding())
	})
	out := rows[:0]
	for from := 0; from < len(ordered); {
		sum := ordered[from].change
		until := from + 1
		for ; until < len(ordered) && ordered[until].change.Row == sum.Row; until++ {
			sum.Weight += ordered[until].change.Weight
		}
		if sum.Weight != 0 {
			out = append(out, sum)
		}
		from = until
	}
	return out
}

// share returns one slot's part of several inputs read one after another:
// the inputs come in pieces, one for each slot, and the pieces of an input
// in slot order are the input. The parts of all slots, each with its inputs
// one after another, are again the inputs in order.
func share(inputs [][]dataflow.RowBatch, slot, slots int) []dataflow.RowBatch {
	total := 0
	for _, pieces := range inputs {
		for _, piece := range pieces {
			total += len(piece.Rows)
		}
	}
	first, last := slot*total/slots, (slot+1)*total/slots
	parts := make([]dataflow.RowBatch, len(inputs))
	start := 0 // of the piece, in all rows
	for index, pieces := range inputs {
		parts[index].Schema = pieces[slot].Schema
		for _, piece := range pieces {
			from, until := max(first-start, 0), min(last-start, len(piece.Rows))
			switch {
			case from >= until:
			case parts[index].Rows == nil:
				// Capped, so that adding to it copies it: batches do not change.
				parts[index].Rows = piece.Rows[from:until:until]
			default:
				parts[index].Rows = append(parts[index].Rows, piece.Rows[from:until]...)
			}
			start += len(piece.Rows)
		}
	}
	return parts
}
