package table

import (
	"bufio"
	"bytes"
	"encoding/base64"
	"encoding/json"
	"encoding/json/jsontext"
	"errors"
	"fmt"
	"io"
	"math"
	"strconv"
	"unsafe"

	"github.com/uhstray-io/stream/row"
)

// rowDecoder reads the change lines of one dynamic data file (see
// rowcodec.go) straight into row.Row values. It parses the exact form
// appendRowLine writes without reflection: about one allocation per row (the
// row itself). A line in any other valid JSON form (for example with
// whitespace) falls back to encoding/json, so the decoder accepts every
// well-formed line.
type rowDecoder struct {
	br      *bufio.Reader
	b       row.Builder
	long    []byte // a line longer than the bufio buffer
	scratch []byte // unquoted strings and base64-decoded bytes
	line    int
}

const rowDecoderBuffer = 256 << 10

func newRowDecoder(r io.Reader) *rowDecoder {
	return &rowDecoder{br: bufio.NewReaderSize(r, rowDecoderBuffer)}
}

// next returns the next change. At the end of the file it returns io.EOF.
// Blank lines are skipped.
func (d *rowDecoder) next() (row.Row, int64, error) {
	for {
		p, err := d.readLine()
		if err != nil {
			return row.Row{}, 0, err
		}
		d.line++
		p = bytes.TrimSpace(p)
		if len(p) == 0 {
			continue
		}
		r, w, ok := d.fast(p)
		if !ok {
			if r, w, err = d.slow(p); err != nil {
				return row.Row{}, 0, fmt.Errorf("change %d: %w", d.line, err)
			}
		}
		return r, w, nil
	}
}

// readLine returns the next line without its newline. The slice is valid
// until the next call.
func (d *rowDecoder) readLine() ([]byte, error) {
	p, err := d.br.ReadSlice('\n')
	if err == nil {
		return p[:len(p)-1], nil
	}
	if errors.Is(err, bufio.ErrBufferFull) {
		d.long = append(d.long[:0], p...)
		for errors.Is(err, bufio.ErrBufferFull) {
			p, err = d.br.ReadSlice('\n')
			d.long = append(d.long, p...)
		}
		if err == nil {
			return d.long[:len(d.long)-1], nil
		}
		p = d.long
	}
	if errors.Is(err, io.EOF) && len(p) > 0 {
		return p, nil // last line without a newline
	}
	return nil, err
}

// slow decodes a line with encoding/json.
func (d *rowDecoder) slow(p []byte) (row.Row, int64, error) {
	d.b.Reset()
	var l rowLine
	if err := json.Unmarshal(p, &l); err != nil {
		return row.Row{}, 0, err
	}
	r, err := decodeRow(l.R, &d.b)
	return r, l.W, err
}

// fast parses `{"w":<int>,"r":[<values>]}`. ok is false if p is in any
// other form; the builder is then in an undefined state (slow resets it).
func (d *rowDecoder) fast(p []byte) (r row.Row, w int64, ok bool) {
	p, ok = bytes.CutPrefix(p, []byte(`{"w":`))
	if !ok {
		return
	}
	w, n, ok := parseInt(p)
	if !ok {
		return
	}
	p, ok = bytes.CutPrefix(p[n:], []byte(`,"r":[`))
	if !ok {
		return
	}
	if len(p) > 0 && p[0] == ']' {
		p = p[1:]
	} else {
		for i := 0; ; i++ {
			if p, ok = d.value(p, i); !ok {
				return
			}
			if len(p) == 0 {
				return r, 0, false
			}
			if p[0] == ',' {
				p = p[1:]
				continue
			}
			if p[0] != ']' {
				return r, 0, false
			}
			p = p[1:]
			break
		}
	}
	if len(p) != 1 || p[0] != '}' {
		return r, 0, false
	}
	return d.b.Row(), w, true
}

// value parses one value at the start of p into position i and returns the
// rest of p.
func (d *rowDecoder) value(p []byte, i int) ([]byte, bool) {
	if len(p) == 0 {
		return nil, false
	}
	switch c := p[0]; {
	case c == 'n':
		rest, ok := bytes.CutPrefix(p, []byte("null"))
		return rest, ok // unset positions are NULL
	case c == 't':
		rest, ok := bytes.CutPrefix(p, []byte("true"))
		d.b.SetBool(i, true)
		return rest, ok
	case c == 'f':
		rest, ok := bytes.CutPrefix(p, []byte("false"))
		d.b.SetBool(i, false)
		return rest, ok
	case c == '"':
		s, rest, ok := d.str(p)
		if ok {
			d.b.SetStringBytes(i, s)
		}
		return rest, ok
	case c == '{':
		return d.tagged(p, i)
	case c == '-' || (c >= '0' && c <= '9'):
		n, float := numberLen(p)
		if !float {
			x, m, ok := parseInt(p[:n])
			if !ok || m != n {
				return nil, false
			}
			d.b.SetInt(i, x)
			return p[n:], true
		}
		f, err := strconv.ParseFloat(unsafe.String(&p[0], n), 64)
		if err != nil {
			return nil, false
		}
		d.b.SetFloat(i, f)
		return p[n:], true
	}
	return nil, false
}

// str parses a JSON string at the start of p. The result is valid until the
// next call.
func (d *rowDecoder) str(p []byte) (s, rest []byte, ok bool) {
	escaped := false
	for j := 1; j < len(p); j++ {
		switch p[j] {
		case '\\':
			escaped = true
			j++
		case '"':
			if !escaped {
				return p[1:j], p[j+1:], true
			}
			out, err := jsontext.AppendUnquote(d.scratch[:0], p[:j+1])
			if err != nil {
				return nil, nil, false
			}
			d.scratch = out
			return out, p[j+1:], true
		}
	}
	return nil, nil, false
}

// tagged parses {"f":"..."}, {"s":"..."}, {"b":"..."}, {"t":N} or {"d":N}.
func (d *rowDecoder) tagged(p []byte, i int) ([]byte, bool) {
	if len(p) < 6 || p[1] != '"' || p[3] != '"' || p[4] != ':' {
		return nil, false
	}
	tag, p := p[2], p[5:]
	switch tag {
	case 't', 'd':
		x, n, ok := parseInt(p)
		if !ok {
			return nil, false
		}
		if tag == 't' {
			d.b.Set(i, row.TimestampMicros(x))
		} else {
			d.b.Set(i, row.Date(x))
		}
		p = p[n:]
	case 'f', 's', 'b':
		s, rest, ok := d.str(p)
		if !ok {
			return nil, false
		}
		p = rest
		switch tag {
		case 'f':
			switch string(s) {
			case "NaN":
				d.b.SetFloat(i, math.NaN())
			case "Infinity":
				d.b.SetFloat(i, math.Inf(1))
			case "-Infinity":
				d.b.SetFloat(i, math.Inf(-1))
			default:
				return nil, false
			}
		default:
			buf := make([]byte, base64.StdEncoding.DecodedLen(len(s)))
			n, err := base64.StdEncoding.Decode(buf, s)
			if err != nil {
				return nil, false
			}
			if tag == 's' {
				d.b.SetStringBytes(i, buf[:n])
			} else {
				d.b.SetBytes(i, buf[:n])
			}
		}
	default:
		return nil, false
	}
	if len(p) == 0 || p[0] != '}' {
		return nil, false
	}
	return p[1:], true
}

// numberLen returns the length of the JSON number at the start of p and
// whether it has a fraction or an exponent.
func numberLen(p []byte) (n int, float bool) {
	for n < len(p) {
		switch c := p[n]; {
		case c >= '0' && c <= '9', c == '-', c == '+':
		case c == '.', c == 'e', c == 'E':
			float = true
		default:
			return n, float
		}
		n++
	}
	return n, float
}

// parseInt parses a decimal int64 at the start of p and returns it with the
// number of bytes used. ok is false if there is no integer there or it does
// not fit.
func parseInt(p []byte) (x int64, n int, ok bool) {
	neg := len(p) > 0 && p[0] == '-'
	if neg {
		n = 1
	}
	start := n
	var u uint64
	for n < len(p) && p[n] >= '0' && p[n] <= '9' {
		if u > (math.MaxUint64-9)/10 {
			return 0, 0, false
		}
		u = u*10 + uint64(p[n]-'0')
		n++
	}
	if n == start {
		return 0, 0, false
	}
	if neg {
		if u > 1<<63 {
			return 0, 0, false
		}
		return -int64(u), n, true // -(1<<63) wraps to MinInt64, which is correct
	}
	if u > math.MaxInt64 {
		return 0, 0, false
	}
	return int64(u), n, true
}
