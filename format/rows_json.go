package format

import (
	"bufio"
	"bytes"
	"encoding/base64"
	"encoding/json/jsontext"
	"errors"
	"fmt"
	"io"
	"iter"
	"strconv"
	"unsafe"

	"github.com/uhstray-io/stream/row"
)

// JSONRows returns a reader of JSON Lines (one object per line) as rows,
// with the schema inferred from the data and evolved per the options.
//
// Values are parsed straight into a row.Builder; there is no map per row.
// Types are inferred as follows: true/false are Bool; a number is Int if it
// is integral (no fraction or exponent) and fits in int64, and Float
// otherwise; a string is a String; null is NULL; a nested object or array
// is its compact JSON text in a String column. A field seen only as null
// gets a column of kind Null, which widens on the first non-null value.
//
// A value is stored in an existing column when it fits (row.Fits). In
// addition, a JSON string is accepted by a Timestamp or Date column if it
// parses (row.ParseTimestamp, row.ParseDate), and by a Bytes column if it is
// base64. Otherwise the field is new or conflicts, and the schema evolves
// per the evolution mode before the row is built (see row.Schema.Evolve).
// In Rescue mode, unknown and conflicting fields go to _rescued_data as a
// JSON object of their raw values. Duplicate names in an object: the last
// one wins.
//
// Blank lines are skipped. A line that is not exactly one JSON object is an
// error.
func JSONRows(r io.Reader, opts ...RowsOption) *RowReader {
	c := newRowsConfig(opts)
	j := &jsonRows{
		br: bufio.NewReaderSize(r, 64<<10),
		ev: newEvolver(c),
	}
	j.dec = jsontext.NewDecoder(&j.in, jsontext.AllowDuplicateNames(true))
	return &RowReader{next: j.next, ev: j.ev}
}

type jsonRows struct {
	br   *bufio.Reader
	dec  *jsontext.Decoder
	in   bytes.Reader
	line int
	long []byte // a line longer than the bufio buffer
	ev   *evolver
	b    row.Builder

	nameBuf []byte    // unquoted field names
	scratch []byte    // unquoted string values and compacted nested values
	pend    []pending // fields that need the slow path
	arena   []byte    // names and raw values of pending fields
}

type pending struct {
	name, raw [2]int // spans in arena
	kind      row.Kind
}

func (j *jsonRows) readLine() ([]byte, error) {
	line, err := j.br.ReadSlice('\n')
	if !errors.Is(err, bufio.ErrBufferFull) {
		return line, err
	}
	j.long = append(j.long[:0], line...)
	for errors.Is(err, bufio.ErrBufferFull) {
		line, err = j.br.ReadSlice('\n')
		j.long = append(j.long, line...)
	}
	return j.long, err
}

func (j *jsonRows) fail(err error) error {
	return &DecodeError{Format: "jsonl", Line: j.line, Err: err}
}

func (j *jsonRows) next() (row.Row, error) {
	for {
		line, readErr := j.readLine()
		if readErr != nil && !errors.Is(readErr, io.EOF) {
			return row.Row{}, j.fail(readErr)
		}
		if len(line) > 0 {
			j.line++
		}
		if len(bytes.TrimSpace(line)) > 0 {
			rw, err := j.parse(line)
			if err != nil {
				j.b.Reset()
				return row.Row{}, j.fail(err)
			}
			return rw, nil
		}
		if readErr != nil {
			return row.Row{}, io.EOF
		}
	}
}

func (j *jsonRows) parse(line []byte) (row.Row, error) {
	j.in.Reset(line)
	j.dec.Reset(&j.in, jsontext.AllowDuplicateNames(true))
	j.pend = j.pend[:0]
	j.arena = j.arena[:0]
	ev := j.ev
	tok, err := j.dec.ReadToken()
	if err != nil {
		return row.Row{}, err
	}
	if tok.Kind() != '{' {
		return row.Row{}, fmt.Errorf("want a JSON object, got %v", tok.Kind())
	}
	for j.dec.PeekKind() != '}' {
		rawName, err := j.dec.ReadValue()
		if err != nil {
			return row.Row{}, err
		}
		name, err := j.unquoteName(rawName)
		if err != nil {
			return row.Row{}, err
		}
		pos, known := ev.lookup(name)
		raw, err := j.dec.ReadValue()
		if err != nil {
			return row.Row{}, err
		}
		if known {
			switch pos {
			case posIgnore:
				continue
			case posRescue:
				ev.rescue(name, j.compact(raw))
				continue
			}
			ok, err := j.set(pos, raw)
			if err != nil {
				return row.Row{}, err
			}
			if ok {
				continue
			}
			// A conflict that cannot widen needs no evolve in Rescue mode.
			if ev.mode == row.Rescue && !row.CanWiden(ev.schema.Column(pos).Kind, jsonKind(raw)) {
				ev.rescue(name, j.compact(raw))
				continue
			}
		}
		j.addPending(name, raw)
	}
	if _, err := j.dec.ReadToken(); err != nil { // '}'
		return row.Row{}, err
	}
	if _, err := j.dec.ReadToken(); !errors.Is(err, io.EOF) {
		if err == nil {
			err = errors.New("more than one JSON value on the line")
		}
		return row.Row{}, err
	}
	if len(j.pend) > 0 {
		if err := j.slowPath(); err != nil {
			return row.Row{}, err
		}
	}
	ev.flushRescued(&j.b)
	return j.b.Row(), nil
}

// unquoteName returns the text of a raw field name, in a buffer of its own
// that stays valid while the value is read and unquoted.
func (j *jsonRows) unquoteName(raw []byte) ([]byte, error) {
	// Copy even without escapes: raw is only valid until the next read.
	inner := raw[1 : len(raw)-1]
	if bytes.IndexByte(inner, '\\') < 0 {
		j.nameBuf = append(j.nameBuf[:0], inner...)
		return j.nameBuf, nil
	}
	var err error
	j.nameBuf, err = jsontext.AppendUnquote(j.nameBuf[:0], raw)
	return j.nameBuf, err
}

// unquote returns the text of a raw JSON string. The result may alias raw or
// j.scratch, so it is valid only until the next call.
func (j *jsonRows) unquote(raw []byte) ([]byte, error) {
	inner := raw[1 : len(raw)-1]
	if bytes.IndexByte(inner, '\\') < 0 {
		return inner, nil
	}
	var err error
	j.scratch, err = jsontext.AppendUnquote(j.scratch[:0], raw)
	return j.scratch, err
}

// compact returns a nested value without whitespace; other values as is.
func (j *jsonRows) compact(raw []byte) []byte {
	if raw[0] != '{' && raw[0] != '[' {
		return raw
	}
	v := jsontext.Value(append(j.scratch[:0], raw...))
	_ = v.Compact() // raw is valid JSON: the decoder checked it
	j.scratch = v
	return v
}

// jsonKind infers the kind of a raw JSON value.
func jsonKind(raw []byte) row.Kind {
	switch raw[0] {
	case 'n':
		return row.KindNull
	case 't', 'f':
		return row.KindBool
	case '"', '{', '[':
		return row.KindString
	}
	if _, ok := parseIntBytes(raw); ok {
		return row.KindInt
	}
	return row.KindFloat
}

// set stores raw at pos if it fits the column. It returns false if the
// value does not fit (a new kind, or a string that does not parse).
func (j *jsonRows) set(pos int, raw []byte) (bool, error) {
	b := &j.b
	col := j.ev.schema.Column(pos).Kind
	switch raw[0] {
	case 'n':
		b.SetNull(pos)
		return true, nil
	case 't', 'f':
		if col != row.KindBool {
			return false, nil
		}
		b.SetBool(pos, raw[0] == 't')
		return true, nil
	case '{', '[':
		if col != row.KindString {
			return false, nil
		}
		b.SetStringBytes(pos, j.compact(raw))
		return true, nil
	case '"':
		s, err := j.unquote(raw)
		if err != nil {
			return false, err
		}
		switch col {
		case row.KindString:
			b.SetStringBytes(pos, s)
		case row.KindTimestamp:
			v, err := row.ParseTimestamp(unsafe.String(unsafe.SliceData(s), len(s)))
			if err != nil {
				return false, nil
			}
			b.Set(pos, v)
		case row.KindDate:
			v, err := row.ParseDate(unsafe.String(unsafe.SliceData(s), len(s)))
			if err != nil {
				return false, nil
			}
			b.Set(pos, v)
		case row.KindBytes:
			dec, err := base64.StdEncoding.AppendDecode(nil, s)
			if err != nil {
				return false, nil
			}
			b.SetBytes(pos, dec)
		default:
			return false, nil
		}
		return true, nil
	}
	// A number.
	if i, ok := parseIntBytes(raw); ok {
		switch col {
		case row.KindInt:
			b.SetInt(pos, i)
		case row.KindFloat:
			b.SetFloat(pos, float64(i))
		default:
			return false, nil
		}
		return true, nil
	}
	if col != row.KindFloat {
		return false, nil
	}
	f, err := strconv.ParseFloat(unsafe.String(unsafe.SliceData(raw), len(raw)), 64)
	if err != nil && !errors.Is(err, strconv.ErrRange) {
		return false, err
	}
	// On ErrRange, f is ±Inf (1e400) or 0 (1e-400); keep it.
	b.SetFloat(pos, f)
	return true, nil
}

func (j *jsonRows) addPending(name, raw []byte) {
	var p pending
	p.name[0] = len(j.arena)
	j.arena = append(j.arena, name...)
	p.name[1] = len(j.arena)
	p.raw[0] = len(j.arena)
	j.arena = append(j.arena, j.compact(raw)...)
	p.raw[1] = len(j.arena)
	p.kind = jsonKind(raw)
	j.pend = append(j.pend, p)
}

// slowPath evolves the schema for the pending fields, then stores them,
// rescues them or drops them.
func (j *jsonRows) slowPath() error {
	ev := j.ev
	observed := make([]row.Column, 0, len(j.pend))
	seen := make(map[string]int, len(j.pend))
	for _, p := range j.pend {
		name := string(j.arena[p.name[0]:p.name[1]])
		if i, dup := seen[name]; dup {
			observed[i].Kind = p.kind // the last duplicate wins
			continue
		}
		seen[name] = len(observed)
		observed = append(observed, row.Column{Name: name, Kind: p.kind, Nullable: true})
	}
	if err := ev.evolve(observed); err != nil {
		return err
	}
	for _, p := range j.pend {
		name := j.arena[p.name[0]:p.name[1]]
		raw := j.arena[p.raw[0]:p.raw[1]]
		pos, ok := ev.lookup(name)
		if !ok {
			pos = ev.unknown(string(name))
		}
		switch pos {
		case posIgnore:
			continue
		case posRescue:
			ev.rescue(name, raw)
			continue
		}
		ok, err := j.set(pos, raw)
		if err != nil {
			return err
		}
		if ok {
			continue
		}
		if ev.mode == row.Rescue {
			ev.rescue(name, raw)
			continue
		}
		col := ev.schema.Column(pos)
		return fmt.Errorf("column %q: %s value %s does not fit %s column: %w",
			col.Name, p.kind, raw, col.Kind, row.ErrTypeConflict)
	}
	return nil
}

// WriteJSONRows writes rows as JSON Lines, one object per row with every
// column of schema in order (NULLs included), using row.Value.AppendJSON.
// It is meant for display and debugging; String values holding nested JSON
// are written as JSON strings. A row with more values than the schema has
// columns is an error.
func WriteJSONRows(w io.Writer, schema *row.Schema, rows iter.Seq[row.Row]) error {
	bw := bufio.NewWriterSize(w, 64<<10)
	names := make([][]byte, schema.Len())
	for i := range names {
		names[i], _ = jsontext.AppendQuote(nil, schema.Column(i).Name)
	}
	var buf []byte
	n := 0
	for r := range rows {
		n++
		if r.Len() > schema.Len() {
			return fmt.Errorf("jsonl: row %d has %d values, schema has %d columns", n, r.Len(), schema.Len())
		}
		buf = append(buf[:0], '{')
		for i, name := range names {
			if i > 0 {
				buf = append(buf, ',')
			}
			buf = append(buf, name...)
			buf = append(buf, ':')
			buf = r.Get(i).AppendJSON(buf)
		}
		buf = append(buf, '}', '\n')
		if _, err := bw.Write(buf); err != nil {
			return fmt.Errorf("jsonl: %w", err)
		}
	}
	if err := bw.Flush(); err != nil {
		return fmt.Errorf("jsonl: %w", err)
	}
	return nil
}
