package row

import (
	"strings"
	"sync/atomic"
	"unsafe"
)

// Arena builds rows next to each other in blocks of memory that many rows
// share, so that a row costs no allocation of its own. It is for rows that
// live about as long as each other, such as the keys of one batch.
//
// A row from an Arena is like any other row: it never changes, and the
// garbage collector keeps it for as long as it is used. But it keeps its
// whole block with it. Take a Clone of a row that outlives its neighbours,
// or a few bytes may hold on to blockMost.
//
// The zero Arena is ready to use. An Arena may be copied: the copies fill the
// same block until each moves on to one of its own, and no row is built where
// another is. One Arena is not safe for concurrent use, but copies of it are
// safe beside each other, and so are the rows.
type Arena struct {
	block *arenaBlock
}

// arenaBlock is the memory that rows are built in. How much of it is taken
// is counted here and not in the Arena: each copy of an Arena would have a
// count of its own, and would build its rows over those of the others.
type arenaBlock struct {
	bytes []byte
	taken atomic.Int64 // may pass the end, when a row did not fit
}

// The size of a block: the first one is small, so that an Arena that builds
// a few rows stays small, and each one after it is twice as large up to
// blockMost. A row larger than blockRow gets memory of its own, so that the
// end of a block that does not fit it is never a large waste.
const (
	blockLeast = 256
	blockMost  = 16 << 10
	blockRow   = blockMost / 8
)

// take returns size bytes to build one row in.
func (arena *Arena) take(size int) []byte {
	if size > blockRow {
		return make([]byte, size)
	}
	next := blockLeast
	if block := arena.block; block != nil {
		if end := block.taken.Add(int64(size)); end <= int64(len(block.bytes)) {
			return block.bytes[end-int64(size) : end : end]
		}
		next = min(2*len(block.bytes), blockMost)
	}
	block := &arenaBlock{bytes: make([]byte, max(next, size))}
	block.taken.Store(int64(size))
	arena.block = block
	return block.bytes[:size:size]
}

// Key is the function Key, with the result built in the arena. The result
// is source itself in the cases where Key returns the row it is given.
func (arena *Arena) Key(source Row, positions []int) Row { return project(arena, source, positions) }

// Build is builder.Row, with the result built in the arena.
func (arena *Arena) Build(builder *Builder) Row { return builder.build(arena) }

// Copy returns a copy of source built in the arena.
func (arena *Arena) Copy(source Row) Row {
	if source.enc == "" {
		return source
	}
	buf := arena.take(len(source.enc))
	copy(buf, source.enc)
	return Row{enc: unsafe.String(&buf[0], len(buf))}
}

// Clone returns a copy of the row in memory of its own. Use it to keep a
// small row that shares its memory with others: one from an Arena.
func (shared Row) Clone() Row { return Row{enc: strings.Clone(shared.enc)} }
