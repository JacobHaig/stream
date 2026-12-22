package row

import "unsafe"

// Builder builds rows. Values may be set in any order, by position; unset
// positions are NULL. A Builder is reusable: Row resets it and keeps its
// buffers, so after warm-up building a row allocates only the row itself.
//
// The zero Builder is ready to use. A Builder is not safe for concurrent use.
type Builder struct {
	slots []slot
	data  []byte // payloads, in the order they were set
	n     int    // positions in use: max set position + 1
}

type slot struct {
	kind       Kind
	start, end uint32 // payload is data[start:end]
}

// Reset clears all values. Buffers are kept.
func (b *Builder) Reset() {
	clear(b.slots[:b.n])
	b.data = b.data[:0]
	b.n = 0
}

// Len returns the number of positions in use: the highest position set so
// far plus one.
func (b *Builder) Len() int { return b.n }

// Kind returns the kind of the value at position i so far (KindNull if
// unset).
func (b *Builder) Kind(i int) Kind {
	if i >= b.n {
		return KindNull
	}
	return b.slots[i].kind
}

func (b *Builder) slot(i int) *slot {
	if i >= b.n {
		if i < 0 {
			panic("row: negative position")
		}
		if i >= len(b.slots) {
			b.slots = append(b.slots, make([]slot, i+1-len(b.slots))...)
			b.slots = b.slots[:cap(b.slots)]
		}
		b.n = i + 1
	}
	return &b.slots[i]
}

func (b *Builder) mark(i int, k Kind, start int) {
	s := b.slot(i)
	s.kind = k
	s.start = uint32(start)
	s.end = uint32(len(b.data))
}

// Set sets position i to v.
func (b *Builder) Set(i int, v Value) {
	switch v.kind {
	case KindNull:
		b.SetNull(i)
	case KindBool:
		b.SetBool(i, v.n != 0)
	case KindInt, KindTimestamp, KindDate:
		start := len(b.data)
		b.data = appendInt(b.data, int64(v.n))
		b.mark(i, v.kind, start)
	case KindFloat:
		b.setFloatBits(i, v.n)
	case KindDecimal:
		start := len(b.data)
		b.data = appendDecimalPayload(b.data, v)
		b.mark(i, v.kind, start)
	default:
		start := len(b.data)
		b.data = append(b.data, v.s...)
		b.mark(i, v.kind, start)
	}
}

// Append sets position Len() to v.
func (b *Builder) Append(v Value) { b.Set(b.n, v) }

// SetNull sets position i to NULL.
func (b *Builder) SetNull(i int) {
	if i < b.n {
		b.slots[i].kind = KindNull
		return
	}
	b.slot(i) // extends Len, so Append keeps counting positions
}

// SetBool sets position i to a Bool.
func (b *Builder) SetBool(i int, x bool) {
	start := len(b.data)
	var c byte
	if x {
		c = 1
	}
	b.data = append(b.data, c)
	b.mark(i, KindBool, start)
}

// SetInt sets position i to an Int.
func (b *Builder) SetInt(i int, x int64) {
	start := len(b.data)
	b.data = appendInt(b.data, x)
	b.mark(i, KindInt, start)
}

// SetFloat sets position i to a Float.
func (b *Builder) SetFloat(i int, f float64) { b.setFloatBits(i, canonicalFloatBits(f)) }

func (b *Builder) setFloatBits(i int, u uint64) {
	start := len(b.data)
	b.data = append(b.data, byte(u), byte(u>>8), byte(u>>16), byte(u>>24),
		byte(u>>32), byte(u>>40), byte(u>>48), byte(u>>56))
	b.mark(i, KindFloat, start)
}

// SetString sets position i to a String.
func (b *Builder) SetString(i int, s string) {
	start := len(b.data)
	b.data = append(b.data, s...)
	b.mark(i, KindString, start)
}

// SetStringBytes sets position i to a String holding a copy of p. Use it to
// avoid converting parser buffers to strings.
func (b *Builder) SetStringBytes(i int, p []byte) {
	start := len(b.data)
	b.data = append(b.data, p...)
	b.mark(i, KindString, start)
}

// SetBytes sets position i to a Bytes value holding a copy of p.
func (b *Builder) SetBytes(i int, p []byte) {
	start := len(b.data)
	b.data = append(b.data, p...)
	b.mark(i, KindBytes, start)
}

// Get returns the value set at position i so far (NULL if unset). String and
// Bytes values are copies.
func (b *Builder) Get(i int) Value {
	if i >= b.n {
		return Value{}
	}
	s := b.slots[i]
	if s.kind == KindNull {
		return Value{}
	}
	v := decodeValue(s.kind, unsafe.String(unsafe.SliceData(b.data[s.start:s.end]), int(s.end-s.start)))
	if v.kind == KindString || v.kind == KindBytes || v.kind == KindDecimal || v.kind.Nested() {
		v.s = string([]byte(v.s))
	}
	return v
}

// Row returns the row built so far and resets the builder. It allocates
// once, for the row.
func (b *Builder) Row() Row { return b.build(nil) }

// build is Row with the result built in arena, unless that is nil.
func (builder *Builder) build(arena *Arena) Row {
	return Row{enc: builder.encode(arena, nil)}
}

func (builder *Builder) encode(arena *Arena, prefix []byte) string {
	n := builder.n
	for n > 0 && builder.slots[n-1].kind == KindNull {
		n--
	}
	if n == 0 {
		builder.Reset()
		return string(prefix)
	}
	plen := 0
	for _, s := range builder.slots[:n] {
		if s.kind != KindNull {
			plen += int(s.end - s.start)
		}
	}
	e := prefixedEncoder(arena, n, plen, prefix)
	for _, s := range builder.slots[:n] {
		if s.kind == KindNull {
			e.put(KindNull, "")
			continue
		}
		p := builder.data[s.start:s.end]
		e.buf[e.tags+e.col] = byte(s.kind)
		copy(e.buf[e.dat+e.pos:], p)
		e.pos += len(p)
		putUint(e.buf[e.offs+e.col*e.w:], e.w, e.pos)
		e.col++
	}
	builder.Reset()
	return unsafe.String(unsafe.SliceData(e.buf), len(e.buf))
}
