package dataflow

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"sync"
	"unsafe"

	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/zset"
)

// Binary state format. Operator state over row.Row (the state of every
// dynamic pipeline) is written with a hand-written, length-prefixed
// encoding instead of encoding/gob: a magic byte, a version byte, then the
// node's fields as varints and length-prefixed row encodings. State of
// other types (typed pipelines) is written with encoding/gob as before.
// Restore tells the two apart by the first byte: 0xB1 never starts a gob
// stream (a gob message starts with its length, a byte below 0x80 or a
// byte count of 0xF8 to 0xFF), so snapshots written before keep working.
//
// Versions:
//
//   - 1: the first binary format (joins and distinct).
//   - 2: a join's delta stores the key of each row next to the row, so a
//     restore does not compute the keys again; AUTO CDC state is binary
//     too (it was gob). Everything else is encoded as in version 1, and a
//     reader of version 2 reads version 1.
//   - 3: a DISTINCT group and an AUTO CDC tombstone carry the time a change
//     last touched them, for a time to live (StateTTL); an AUTO CDC delta
//     lists the keys it dropped, and says when it holds the whole state.
//     A reader of version 3 reads versions 1 and 2.
//   - 4: the state of an AUTO CDC table whose merge rules do not depend on
//     the order of the events holds one row per key (cdcFold, ADR-0048),
//     where it held the events of each key. That stage refuses an earlier
//     version; every other stage writes as in version 3 and reads 1 to 3.
//   - 5: the state of an AUTO CDC table with merge rules that keeps events
//     (cdcMerge) holds, per key, the row its events below a watermark fold
//     to, and its delta says when it is whole and lists the keys it took
//     out. That stage refuses an earlier version; the stages that keep one
//     row per key read 4 and 5, and every other stage reads 1 to 5.
//   - 6: the delta of an SCD type 2 table (scd2) says when it is whole and
//     lists the keys a watermark on the sequence took out (ADR-0056). That
//     stage refuses an earlier version; cdcMerge reads 5 and 6, the stages
//     that keep one row per key 4 to 6, and every other stage 1 to 6.
//
// The gob state of the AUTO CDC stages (the tables of a typed pipeline,
// whose rows have no binary codec) has a version of its own, cdcGobVersion
// (see cdc.go). Version 7 of it says whether a watermark on the sequence
// bounded the state (ADR-0061); the layouts before it are refused.
const (
	stateMagic      = 0xB1
	stateVersion    = 6
	minStateVersion = 1
)

// ErrStateFormat is returned (wrapped) by RestoreNode for a state that is
// in a format this build does not read: one a newer build wrote, or one so
// old that its reader is gone. The state is whole, so nothing is wrong with
// the checkpoint. The pipeline needs a full refresh, or the build that
// wrote the state.
var ErrStateFormat = errors.New("operator state in a format this build does not read")

// unknownMark says whether a state that is not in the format its reader
// expects starts with the mark of another format of ours. Every one of them starts with
// a byte that no gob stream starts with (see above), so a mark this build
// does not know, or one this node never had, is told apart from damage.
func unknownMark(first byte) bool { return first >= 0x80 && first < 0xF8 }

// isBinaryState reports whether b was written by a stateWriter.
func isBinaryState(b []byte) bool { return len(b) > 0 && b[0] == stateMagic }

// spineMagic starts the state of a spine-backed node: the run manifest of
// each of its indexes, not the rows. Like stateMagic it never starts a gob
// stream, so a reader tells all three formats apart by the first byte.
const spineMagic = 0xB2

// spineStateVersion is the version of the state a spine-backed node writes.
const spineStateVersion = 1

// isSpineState reports whether b is the state of a spine-backed node.
func isSpineState(b []byte) bool { return len(b) > 0 && b[0] == spineMagic }

// newSpineStateWriter returns a stateWriter whose stream is the state of a
// spine-backed node.
func newSpineStateWriter(dst io.Writer) *stateWriter {
	return &stateWriter{b: append(make([]byte, 0, 1024), spineMagic, spineStateVersion), dst: dst}
}

// newSpineStateReader reads what newSpineStateWriter wrote.
func newSpineStateReader(b []byte) (*stateReader, error) {
	if len(b) < 2 || b[0] != spineMagic {
		return nil, fmt.Errorf("%w: bad spine header", errState)
	}
	if b[1] != spineStateVersion {
		return nil, fmt.Errorf("%w: spine state version %d, want %d", ErrStateFormat, b[1], spineStateVersion)
	}
	return &stateReader{s: unsafe.String(&b[0], len(b)), at: 2, version: b[1]}, nil
}

// stateWriter writes a binary state to an io.Writer in chunks of about
// stateChunk bytes, so a large state is not held in memory a second time
// while it is written. The first write error sticks; close returns it.
type stateWriter struct {
	b   []byte
	dst io.Writer
	err error
}

const stateChunk = 64 << 10

// stateBuffers keeps the chunk buffers of state writers. A running
// pipeline writes the state of its changed nodes after every epoch, and a
// buffer grown to a chunk for each of them would be most of what saving
// costs in allocations. A sync.Pool does not fit: a buffer put back once
// an epoch sits in the private slot of one processor, where the next
// epoch's writers, on other processors, do not find it. At most
// keptStateBuffers are kept, and a buffer that one long string grew far
// past a chunk is dropped instead.
var stateBuffers struct {
	sync.Mutex
	free [][]byte
}

const keptStateBuffers = 16

func newStateWriter(dst io.Writer) *stateWriter {
	stateBuffers.Lock()
	var buffer []byte
	if last := len(stateBuffers.free) - 1; last >= 0 {
		buffer = stateBuffers.free[last]
		stateBuffers.free = stateBuffers.free[:last]
	}
	stateBuffers.Unlock()
	if buffer == nil {
		buffer = make([]byte, 0, stateChunk+stateChunk/4)
	}
	return &stateWriter{b: append(buffer[:0], stateMagic, stateVersion), dst: dst}
}

// spill writes the buffer out once it holds a chunk.
func (w *stateWriter) spill() {
	if len(w.b) >= stateChunk {
		w.write()
	}
}

func (w *stateWriter) write() {
	if w.err == nil && len(w.b) > 0 {
		_, w.err = w.dst.Write(w.b)
	}
	w.b = w.b[:0]
}

func (w *stateWriter) uvarint(x uint64) { w.b = binary.AppendUvarint(w.b, x); w.spill() }
func (w *stateWriter) varint(x int64)   { w.b = binary.AppendVarint(w.b, x); w.spill() }
func (w *stateWriter) count(n int)      { w.uvarint(uint64(n)) }

func (w *stateWriter) str(s string) {
	w.b = binary.AppendUvarint(w.b, uint64(len(s)))
	w.b = append(w.b, s...)
	w.spill()
}

func (w *stateWriter) bool(v bool) {
	if v {
		w.b = append(w.b, 1)
	} else {
		w.b = append(w.b, 0)
	}
	w.spill()
}

// close writes what is still buffered and returns the first write error.
// The writer cannot be used after it.
func (w *stateWriter) close() error {
	w.write()
	if cap(w.b) >= stateChunk && cap(w.b) <= 2*stateChunk {
		stateBuffers.Lock()
		if len(stateBuffers.free) < keptStateBuffers {
			stateBuffers.free = append(stateBuffers.free, w.b[:0])
		}
		stateBuffers.Unlock()
	}
	w.b = nil
	return w.err
}

// errState is the error (wrapped) of a binary state that cannot be read.
var errState = errors.New("dataflow: invalid binary state")

// stateReader reads a binary state. It holds the whole state as one
// string, so the rows it returns share that memory instead of each being
// copied. The first error sticks; reads after it return zero values.
type stateReader struct {
	s       string
	at      int
	version byte
	err     error
}

// newStateReader returns a reader of b, which must not change afterwards:
// the reader, and the rows and keys it returns, share its memory. Bytes
// from readState meet this.
func newStateReader(b []byte) (*stateReader, error) {
	if len(b) < 2 || b[0] != stateMagic {
		if len(b) > 0 && unknownMark(b[0]) && b[0] != stateMagic {
			return nil, fmt.Errorf("%w: it starts with byte %#x", ErrStateFormat, b[0])
		}
		return nil, fmt.Errorf("%w: bad header", errState)
	}
	if b[1] < minStateVersion || b[1] > stateVersion {
		return nil, fmt.Errorf("%w: version %d, want %d to %d", ErrStateFormat, b[1], minStateVersion, stateVersion)
	}
	return &stateReader{s: unsafe.String(&b[0], len(b)), at: 2, version: b[1]}, nil
}

func (r *stateReader) fail(err error) {
	if r.err == nil {
		r.err = err
	}
}

func (r *stateReader) uvarint() uint64 {
	if r.err != nil {
		return 0
	}
	var x uint64
	var shift uint
	for i := 0; ; i++ {
		if r.at >= len(r.s) || i == binary.MaxVarintLen64 {
			r.fail(fmt.Errorf("%w: truncated varint", errState))
			return 0
		}
		c := r.s[r.at]
		r.at++
		if c < 0x80 {
			return x | uint64(c)<<shift
		}
		x |= uint64(c&0x7f) << shift
		shift += 7
	}
}

func (r *stateReader) varint() int64 {
	u := r.uvarint()
	x := int64(u >> 1)
	if u&1 != 0 {
		x = ^x
	}
	return x
}

// count reads a length. Every counted item takes at least one byte, so a
// count larger than what is left is corrupt (and would allocate wildly).
func (r *stateReader) count() int {
	n := r.uvarint()
	if n > uint64(len(r.s)-r.at) {
		r.fail(fmt.Errorf("%w: count %d exceeds the data", errState, n))
		return 0
	}
	return int(n)
}

func (r *stateReader) str() string {
	n := r.count()
	if r.err != nil {
		return ""
	}
	s := r.s[r.at : r.at+n]
	r.at += n
	return s
}

func (r *stateReader) bool() bool {
	if r.err != nil {
		return false
	}
	if r.at >= len(r.s) {
		r.fail(fmt.Errorf("%w: truncated", errState))
		return false
	}
	c := r.s[r.at]
	r.at++
	return c != 0
}

// done checks that the whole state was read.
func (r *stateReader) done() error {
	if r.err == nil && r.at != len(r.s) {
		r.fail(fmt.Errorf("%w: %d bytes left over", errState, len(r.s)-r.at))
	}
	return r.err
}

// codec writes and reads values of one type in the binary state format.
type codec[X any] struct {
	put func(w *stateWriter, x *X)
	get func(r *stateReader) X
}

// codecOf returns the binary codec of X, if it has one: row.Row, string
// and int64. The type is checked once; the casts below are then exact.
func codecOf[X any]() (codec[X], bool) {
	var z X
	switch any(z).(type) {
	case row.Row:
		return codec[X]{
			put: func(w *stateWriter, x *X) { w.str((*row.Row)(unsafe.Pointer(x)).Encoding()) },
			get: func(r *stateReader) X {
				var x X
				s := r.str()
				if r.err != nil {
					return x
				}
				v, err := row.FromEncoding(s)
				if err != nil {
					r.fail(err)
					return x
				}
				*(*row.Row)(unsafe.Pointer(&x)) = v
				return x
			},
		}, true
	case string:
		return codec[X]{
			put: func(w *stateWriter, x *X) { w.str(*(*string)(unsafe.Pointer(x))) },
			get: func(r *stateReader) X {
				var x X
				*(*string)(unsafe.Pointer(&x)) = r.str()
				return x
			},
		}, true
	case int64:
		return codec[X]{
			put: func(w *stateWriter, x *X) { w.varint(*(*int64)(unsafe.Pointer(x))) },
			get: func(r *stateReader) X {
				var x X
				*(*int64)(unsafe.Pointer(&x)) = r.varint()
				return x
			},
		}, true
	}
	return codec[X]{}, false
}

// bytesCodec turns values of one type into bytes and back. It is what a
// store that keeps rows as sorted bytes needs, where codec writes into a
// stream: the spine sorts and compares whole keys and rows, so it needs
// each one on its own.
//
// The encoding is the value's identity: equal values encode equal, and
// different values encode different. It is not required to sort in the
// type's own order, because a spine-backed operator reads a key it names
// and never walks keys in order.
type bytesCodec[X any] struct {
	encode func(X) string
	decode func(string) (X, error)
}

// errDecode is the error (wrapped) of bytes that are not a valid encoding.
var errDecode = errors.New("dataflow: invalid encoded value")

// bytesCodecOf returns the byte codec of X, if it has one: the same three
// types codecOf covers.
func bytesCodecOf[X any]() (bytesCodec[X], bool) {
	var zero X
	switch any(zero).(type) {
	case row.Row:
		return bytesCodec[X]{
			encode: func(value X) string {
				return (*row.Row)(unsafe.Pointer(&value)).Encoding()
			},
			decode: func(encoded string) (X, error) {
				var value X
				parsed, err := row.FromEncoding(encoded)
				if err != nil {
					return value, err
				}
				*(*row.Row)(unsafe.Pointer(&value)) = parsed
				return value, nil
			},
		}, true
	case string:
		return bytesCodec[X]{
			encode: func(value X) string { return *(*string)(unsafe.Pointer(&value)) },
			decode: func(encoded string) (X, error) {
				var value X
				*(*string)(unsafe.Pointer(&value)) = encoded
				return value, nil
			},
		}, true
	case int64:
		return bytesCodec[X]{
			encode: func(value X) string {
				// Big-endian with the sign bit flipped, so that the byte
				// order of the encoding is the numeric order. Fixed width
				// keeps the encoding the value's identity.
				var buf [8]byte
				binary.BigEndian.PutUint64(buf[:], uint64(*(*int64)(unsafe.Pointer(&value)))^(1<<63))
				return string(buf[:])
			},
			decode: func(encoded string) (X, error) {
				var value X
				if len(encoded) != 8 {
					return value, fmt.Errorf("%w: int64 of %d bytes", errDecode, len(encoded))
				}
				*(*int64)(unsafe.Pointer(&value)) = int64(binary.BigEndian.Uint64([]byte(encoded)) ^ (1 << 63))
				return value, nil
			},
		}, true
	}
	return bytesCodec[X]{}, false
}

// putIndex writes an index: its keys, each with its bag in order.
func putIndex[K, T comparable](w *stateWriter, ix index[K, T], kc codec[K], tc codec[T]) {
	w.count(len(ix))
	// One cell for every key: see the comment in scd1's snapshot.
	var key K
	for k, b := range ix {
		key = k
		kc.put(w, &key)
		putChanges(w, b.rows, tc)
	}
}

// slabRows is the number of changes getIndex allocates at a time.
const slabRows = 4096

// getIndex reads an index written by putIndex, keeping each bag's order.
// The rows of a saved bag are distinct, so they are taken as they are,
// without the search that bag.add does. Bags and their rows are carved
// from a few large allocations rather than allocated one by one; a bag
// that grows later moves its rows to a slice of its own, as append does.
func getIndex[K, T comparable](r *stateReader, kc codec[K], tc codec[T]) index[K, T] {
	n := r.count()
	ix := make(index[K, T], n)
	bags := make([]bag[T], n)
	var slab []zset.Change[T]
	for i := range n {
		k := kc.get(r)
		m := r.count()
		if m > len(slab) {
			slab = make([]zset.Change[T], max(m, slabRows))
		}
		rows := slab[0:0:m]
		slab = slab[m:]
		b := &bags[i]
		for range m {
			v := tc.get(r)
			w := r.varint()
			if w == 0 {
				continue
			}
			rows = append(rows, zset.Change[T]{Row: v, Weight: w})
			b.total += w
		}
		if r.err != nil {
			return nil
		}
		if len(rows) > 0 {
			b.rows = rows
			ix[k] = b
		}
	}
	return ix
}

// putChanges writes a list of changes.
func putChanges[T any](w *stateWriter, cs []zset.Change[T], tc codec[T]) {
	w.count(len(cs))
	for i := range cs {
		tc.put(w, &cs[i].Row)
		w.varint(cs[i].Weight)
	}
}

// putBatches writes batches as one list of changes, for getChanges.
func putBatches[T any](w *stateWriter, bs []zset.Batch[T], tc codec[T]) {
	n := 0
	for _, b := range bs {
		n += len(b)
	}
	w.count(n)
	for _, b := range bs {
		for i := range b {
			tc.put(w, &b[i].Row)
			w.varint(b[i].Weight)
		}
	}
}

// putKeyedBatches writes batches as one list of changes, each with its
// key. Keeping keys by batch avoids copying prior epochs on append.
func putKeyedBatches[K, T any](w *stateWriter, bs []zset.Batch[T], keys [][]K, kc codec[K], tc codec[T]) {
	count := 0
	for _, batch := range bs {
		count += len(batch)
	}
	w.count(count)
	for index, batch := range bs {
		for j := range batch {
			kc.put(w, &keys[index][j])
			tc.put(w, &batch[j].Row)
			w.varint(batch[j].Weight)
		}
	}
}

// getChanges reads a list written by putChanges.
func getChanges[T any](r *stateReader, tc codec[T]) []zset.Change[T] {
	n := r.count()
	out := make([]zset.Change[T], 0, n)
	for range n {
		v := tc.get(r)
		out = append(out, zset.Change[T]{Row: v, Weight: r.varint()})
		if r.err != nil {
			return nil
		}
	}
	return out
}

// getKeyedChanges reads a list written by putKeyedBatches.
func getKeyedChanges[K, T any](r *stateReader, kc codec[K], tc codec[T]) ([]K, []zset.Change[T]) {
	n := r.count()
	keys := make([]K, 0, n)
	out := make([]zset.Change[T], 0, n)
	for range n {
		keys = append(keys, kc.get(r))
		v := tc.get(r)
		out = append(out, zset.Change[T]{Row: v, Weight: r.varint()})
		if r.err != nil {
			return nil, nil
		}
	}
	return keys, out
}

// ownedBytes is the reader Graph.RestoreNode gives a node: readState
// returns its bytes without a copy, because nothing changes them later.
type ownedBytes struct {
	b    []byte
	read bool
}

// Read implements io.Reader, for nodes that decode with encoding/gob.
func (o *ownedBytes) Read(p []byte) (int, error) {
	if o.read || len(o.b) == 0 {
		return 0, io.EOF
	}
	n := copy(p, o.b)
	o.b = o.b[n:]
	return n, nil
}

// readState reads all of a node's state. The result never changes
// afterwards, so newStateReader may share its memory: from an ownedBytes
// it is the bytes themselves, from another reader a new slice.
func readState(r io.Reader) ([]byte, error) {
	if o, ok := r.(*ownedBytes); ok && !o.read {
		o.read = true
		return o.b, nil
	}
	b, err := io.ReadAll(r)
	if err != nil {
		return nil, fmt.Errorf("dataflow: read state: %w", err)
	}
	return b, nil
}
