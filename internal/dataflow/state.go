package dataflow

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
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
const (
	stateMagic   = 0xB1
	stateVersion = 1
)

// isBinaryState reports whether b was written by a stateWriter.
func isBinaryState(b []byte) bool { return len(b) > 0 && b[0] == stateMagic }

// stateWriter builds a binary state.
type stateWriter struct{ b []byte }

func newStateWriter() *stateWriter {
	return &stateWriter{b: append(make([]byte, 0, 4096), stateMagic, stateVersion)}
}

func (w *stateWriter) uvarint(x uint64) { w.b = binary.AppendUvarint(w.b, x) }
func (w *stateWriter) varint(x int64)   { w.b = binary.AppendVarint(w.b, x) }
func (w *stateWriter) count(n int)      { w.uvarint(uint64(n)) }

func (w *stateWriter) str(s string) {
	w.uvarint(uint64(len(s)))
	w.b = append(w.b, s...)
}

func (w *stateWriter) bool(v bool) {
	if v {
		w.b = append(w.b, 1)
	} else {
		w.b = append(w.b, 0)
	}
}

func (w *stateWriter) flush(dst io.Writer) error {
	_, err := dst.Write(w.b)
	return err
}

// errState is the error (wrapped) of a binary state that cannot be read.
var errState = errors.New("dataflow: invalid binary state")

// stateReader reads a binary state. It holds the whole state as one
// string, so the rows it returns share that memory instead of each being
// copied. The first error sticks; reads after it return zero values.
type stateReader struct {
	s   string
	at  int
	err error
}

func newStateReader(b []byte) (*stateReader, error) {
	if len(b) < 2 || b[0] != stateMagic {
		return nil, fmt.Errorf("%w: bad header", errState)
	}
	if b[1] != stateVersion {
		return nil, fmt.Errorf("%w: version %d, want %d", errState, b[1], stateVersion)
	}
	return &stateReader{s: string(b), at: 2}, nil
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

// putIndex writes an index: its keys, each with its bag in order.
func putIndex[K, T comparable](w *stateWriter, ix index[K, T], kc codec[K], tc codec[T]) {
	w.count(len(ix))
	for k, b := range ix {
		kc.put(w, &k)
		putChanges(w, b.rows, tc)
	}
}

// getIndex reads an index written by putIndex, keeping each bag's order.
func getIndex[K, T comparable](r *stateReader, kc codec[K], tc codec[T]) index[K, T] {
	n := r.count()
	ix := make(index[K, T], n)
	for range n {
		k := kc.get(r)
		m := r.count()
		b := &bag[T]{}
		for range m {
			v := tc.get(r)
			b.add(v, r.varint())
		}
		if r.err != nil {
			return nil
		}
		if len(b.rows) > 0 {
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

// readState reads all of a node's state.
func readState(r io.Reader) ([]byte, error) {
	b, err := io.ReadAll(r)
	if err != nil {
		return nil, fmt.Errorf("dataflow: read state: %w", err)
	}
	return b, nil
}
