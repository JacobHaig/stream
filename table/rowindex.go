package table

import (
	"hash/maphash"
	"runtime"
	"sync"
	"sync/atomic"

	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/zset"
)

// rowIndex finds rows in a batch that holds each of them once. It takes at
// most 16 bytes a row. Its layout differs from run to run, and what it finds
// does not.
type rowIndex struct {
	rows  zset.Batch[row.Row]
	slots []int32 // 0 is empty, otherwise 1 + a place in rows
	seed  maphash.Seed
}

// indexPart is the fewest rows worth a goroutine of their own.
const indexPart = 1 << 10

// newRowIndex indexes rows, which must all be different and may not be
// moved while the index is used. Their weights may change.
func newRowIndex(rows zset.Batch[row.Row]) *rowIndex {
	size := 1
	for size < 2*len(rows) {
		size <<= 1
	}
	index := &rowIndex{rows: rows, slots: make([]int32, size), seed: maphash.MakeSeed()}
	inParts(len(rows), func(first, end int) {
		for place := first; place < end; place++ {
			slot := index.slot(rows[place].Row)
			// No row is there twice, so the first free slot is its own.
			for !atomic.CompareAndSwapInt32(&index.slots[slot], 0, int32(place+1)) {
				slot = index.after(slot)
			}
		}
	})
	return index
}

func (index *rowIndex) slot(content row.Row) int {
	return int(maphash.String(index.seed, content.Encoding()) & uint64(len(index.slots)-1))
}

func (index *rowIndex) after(slot int) int { return (slot + 1) & (len(index.slots) - 1) }

// find sets places[i] to where the row of changes[i] is, or to -1.
func (index *rowIndex) find(changes zset.Batch[row.Row], places []int32) {
	inParts(len(changes), func(first, end int) {
		for at := first; at < end; at++ {
			content := changes[at].Row
			slot := index.slot(content)
			for index.slots[slot] != 0 && index.rows[index.slots[slot]-1].Row != content {
				slot = index.after(slot)
			}
			places[at] = index.slots[slot] - 1
		}
	})
}

// inParts calls work for the parts of count things, on up to GOMAXPROCS (at
// most 8) goroutines at once.
func inParts(count int, work func(first, end int)) {
	workers := min(runtime.GOMAXPROCS(0), 8, count/indexPart)
	if workers < 2 {
		work(0, count)
		return
	}
	step := (count + workers - 1) / workers
	var group sync.WaitGroup
	for first := 0; first < count; first += step {
		group.Go(func() { work(first, min(first+step, count)) })
	}
	group.Wait()
}
