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
// Small rows share storage in a row.Arena. Use Row.Clone when retaining a
// single row much longer than its neighbours.
//
// Blank lines are skipped. A line that is not exactly one JSON object is an
// error.
func JSONRows(r io.Reader, opts ...RowsOption) *RowReader {
	c := newRowsConfig(opts)
	reader := &jsonRows{
		br: bufio.NewReaderSize(r, 64<<10),
		ev: newEvolver(c),
	}
	reader.dec = jsontext.NewDecoder(&reader.in, jsontext.AllowDuplicateNames(true))
	return &RowReader{next: reader.next, ev: reader.ev}
}

type jsonRows struct {
	br   *bufio.Reader
	dec  *jsontext.Decoder
	in   bytes.Reader
	line int
	long []byte // a line longer than the bufio buffer
	ev   *evolver
	b    row.Builder
	rows row.Arena

	nameBuf []byte    // unquoted field names
	scratch []byte    // unquoted string values and compacted nested values
	pend    []pending // fields that need the slow path
	arena   []byte    // names and raw values of pending fields

	// The position each field of the last line resolved to, in the order
	// the fields came, with their quoted names back to back in seenNames. JSON
	// Lines repeat the same fields in the same order line after line, so
	// the field at a position is almost always the one that was there
	// last time, and comparing the name's bytes is cheaper than hashing
	// them and probing the evolver's map. Over a file of ten-field rows
	// those lookups were a quarter of the decoding time.
	//
	// A remembered position stays right for the same reason the map's
	// does: a schema only gains columns at the end, so a column that has
	// a position keeps it. A name the schema does not know yet is not
	// remembered, so it goes on reaching the map until the schema has it.
	// The names are spans of one buffer, so a line whose fields come in
	// another order rewrites them without allocating.
	seen      []seenField
	seenNames []byte
}

// seenField is where one field of the last line went.
type seenField struct {
	from, until int // the field's name, a span of seenNames
	pos         int
}

type pending struct {
	name, raw [2]int // spans in arena
	kind      row.Kind
}

func (reader *jsonRows) readLine() ([]byte, error) {
	line, err := reader.br.ReadSlice('\n')
	if !errors.Is(err, bufio.ErrBufferFull) {
		return line, err
	}
	reader.long = append(reader.long[:0], line...)
	for errors.Is(err, bufio.ErrBufferFull) {
		line, err = reader.br.ReadSlice('\n')
		reader.long = append(reader.long, line...)
	}
	return reader.long, err
}

func (reader *jsonRows) fail(err error) error {
	return &DecodeError{Format: "jsonl", Line: reader.line, Err: err}
}

func (reader *jsonRows) next() (row.Row, error) {
	for {
		line, readErr := reader.readLine()
		if readErr != nil && !errors.Is(readErr, io.EOF) {
			return row.Row{}, reader.fail(readErr)
		}
		if len(line) > 0 {
			reader.line++
		}
		if len(bytes.TrimSpace(line)) > 0 {
			rw, err := reader.parse(line)
			if err != nil {
				reader.b.Reset()
				return row.Row{}, reader.fail(err)
			}
			return rw, nil
		}
		if readErr != nil {
			return row.Row{}, io.EOF
		}
	}
}

func (reader *jsonRows) parse(line []byte) (row.Row, error) {
	if len(reader.seen) != 0 {
		if reader.repeated(line) {
			return reader.rows.Build(&reader.b), nil
		}
		reader.b.Reset()
	}
	reader.in.Reset(line)
	reader.dec.Reset(&reader.in, jsontext.AllowDuplicateNames(true))
	reader.pend = reader.pend[:0]
	reader.arena = reader.arena[:0]
	ev := reader.ev
	tok, err := reader.dec.ReadToken()
	if err != nil {
		return row.Row{}, err
	}
	if tok.Kind() != '{' {
		return row.Row{}, fmt.Errorf("want a JSON object, got %v", tok.Kind())
	}
	field := 0
	for reader.dec.PeekKind() != '}' {
		rawName, err := reader.dec.ReadValue()
		if err != nil {
			return row.Row{}, err
		}
		name, err := reader.unquoteName(rawName)
		if err != nil {
			return row.Row{}, err
		}
		pos, known := reader.lookupField(field, rawName, name)
		field++
		raw, err := reader.dec.ReadValue()
		if err != nil {
			return row.Row{}, err
		}
		if known {
			switch pos {
			case posIgnore:
				continue
			case posRescue:
				ev.rescue(name, reader.compact(raw))
				continue
			}
			ok, err := reader.set(pos, raw)
			if err != nil {
				return row.Row{}, err
			}
			if ok {
				continue
			}
			// A conflict that cannot widen needs no evolve in Rescue mode.
			if ev.mode == row.Rescue && !row.CanWiden(ev.schema.Column(pos).Kind, jsonKind(raw)) {
				ev.rescue(name, reader.compact(raw))
				continue
			}
		}
		reader.addPending(name, raw)
	}
	if _, err := reader.dec.ReadToken(); err != nil { // '}'
		return row.Row{}, err
	}
	if _, err := reader.dec.ReadToken(); !errors.Is(err, io.EOF) {
		if err == nil {
			err = errors.New("more than one JSON value on the line")
		}
		return row.Row{}, err
	}
	if len(reader.pend) > 0 {
		if err := reader.slowPath(); err != nil {
			return row.Row{}, err
		}
	}
	ev.flushRescued(&reader.b)
	return reader.rows.Build(&reader.b), nil
}

// repeated reads compact objects with the same quoted field names as the
// last object. It changes only the builder. On a mismatch, parse starts
// again at byte zero so jsontext still diagnoses every syntax error.
func (reader *jsonRows) repeated(line []byte) bool {
	if len(line) == 0 || line[0] != '{' {
		return false
	}
	line = line[1:]
	for _, field := range reader.seen {
		name := reader.seenNames[field.from:field.until]
		rest, found := bytes.CutPrefix(line, name)
		if field.pos < 0 || !found || len(rest) < 2 || rest[0] != ':' {
			return false
		}
		line = rest[1:]
		size := reader.simpleValue(field.pos, line)
		if size == 0 || size >= len(line) {
			return false
		}
		line = line[size:]
		switch line[0] {
		case '}':
			return len(line) == 1 || len(line) == 2 && line[1] == '\n'
		case ',':
			line = line[1:]
		default:
			return false
		}
	}
	return false
}

// simpleValue stores a common value and returns the bytes consumed.
// Leave escapes, type conversions and schema changes to the full decoder.
func (reader *jsonRows) simpleValue(pos int, text []byte) int {
	kind := reader.ev.schema.Column(pos).Kind
	switch text[0] {
	case '"':
		if kind != row.KindString {
			return 0
		}
		for index := 1; index < len(text); index++ {
			char := text[index]
			if char == '"' {
				reader.b.SetStringBytes(pos, text[1:index])
				return index + 1
			}
			if char < ' ' || char >= 0x80 || char == '\\' {
				return 0
			}
		}
	case 'n':
		if bytes.HasPrefix(text, []byte("null")) {
			reader.b.SetNull(pos)
			return 4
		}
	case '{', '[':
		// Try the first closing delimiter. Only accept a complete,
		// shallow, already compact value. This also keeps the decoder's
		// nesting limit intact when validating outside the parent object.
		end := 1 + bytes.IndexAny(text[1:], "{}[] \t\r\n")
		if kind != row.KindString || (text[end] != '}' && text[end] != ']') {
			return 0
		}
		raw := jsontext.Value(text[:end+1])
		if raw.IsValid(jsontext.AllowDuplicateNames(true)) {
			reader.b.SetStringBytes(pos, raw)
			return len(raw)
		}
	default:
		if kind != row.KindInt || text[0] < '0' || text[0] > '9' {
			return 0
		}
		// At most 18 digits always fit. The caller checks the delimiter,
		// including after a lone zero, so leading zeroes cannot slip by.
		number := int64(text[0] - '0')
		size := 1
		if number != 0 {
			for size < len(text) && size < 18 && text[size]-'0' <= 9 {
				number = number*10 + int64(text[size]-'0')
				size++
			}
		}
		reader.b.SetInt(pos, number)
		return size
	}
	return 0
}

// lookupField resolves the name of the field at position index of a line,
// through what the last line's field at that position resolved to before
// the evolver's map. See the seen field of jsonRows.
func (reader *jsonRows) lookupField(index int, rawName, name []byte) (int, bool) {
	if index < len(reader.seen) {
		if field := reader.seen[index]; bytes.Equal(reader.seenNames[field.from:field.until], rawName) {
			return field.pos, true
		}
		// The fields came in another order: drop this answer and every
		// answer after it, and keep the names of the ones before it.
		reader.seenNames = reader.seenNames[:reader.seen[index].from]
		reader.seen = reader.seen[:index]
	}
	pos, known := reader.ev.lookup(name)
	if known && index == len(reader.seen) {
		from := len(reader.seenNames)
		reader.seenNames = append(reader.seenNames, rawName...)
		reader.seen = append(reader.seen, seenField{from: from, until: len(reader.seenNames), pos: pos})
	}
	return pos, known
}

// unquoteName returns the text of a raw field name, in a buffer of its own
// that stays valid while the value is read and unquoted.
func (reader *jsonRows) unquoteName(raw []byte) ([]byte, error) {
	// Copy even without escapes: raw is only valid until the next read.
	inner := raw[1 : len(raw)-1]
	if bytes.IndexByte(inner, '\\') < 0 {
		reader.nameBuf = append(reader.nameBuf[:0], inner...)
		return reader.nameBuf, nil
	}
	var err error
	reader.nameBuf, err = jsontext.AppendUnquote(reader.nameBuf[:0], raw)
	return reader.nameBuf, err
}

// unquote returns the text of a raw JSON string. The result may alias raw or
// reader.scratch, so it is valid only until the next call.
func (reader *jsonRows) unquote(raw []byte) ([]byte, error) {
	inner := raw[1 : len(raw)-1]
	if bytes.IndexByte(inner, '\\') < 0 {
		return inner, nil
	}
	var err error
	reader.scratch, err = jsontext.AppendUnquote(reader.scratch[:0], raw)
	return reader.scratch, err
}

// compact returns a nested value without whitespace; other values as is.
func (reader *jsonRows) compact(raw []byte) []byte {
	if raw[0] != '{' && raw[0] != '[' {
		return raw
	}
	v := jsontext.Value(append(reader.scratch[:0], raw...))
	_ = v.Compact() // raw is valid JSON: the decoder checked it
	reader.scratch = v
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
func (reader *jsonRows) set(pos int, raw []byte) (bool, error) {
	b := &reader.b
	column := reader.ev.schema.Column(pos)
	col := column.Kind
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
		b.SetStringBytes(pos, reader.compact(raw))
		return true, nil
	case '"':
		s, err := reader.unquote(raw)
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
		case row.KindDecimal:
			// stream's own JSON writes a decimal as a string of its digits.
			return setDecimal(b, pos, column, unsafe.String(unsafe.SliceData(s), len(s))), nil
		default:
			return false, nil
		}
		return true, nil
	}
	// A number.
	if col == row.KindDecimal {
		// Its digits as written, never through a float64.
		return setDecimal(b, pos, column, unsafe.String(unsafe.SliceData(raw), len(raw))), nil
	}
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

func (reader *jsonRows) addPending(name, raw []byte) {
	var p pending
	p.name[0] = len(reader.arena)
	reader.arena = append(reader.arena, name...)
	p.name[1] = len(reader.arena)
	p.raw[0] = len(reader.arena)
	reader.arena = append(reader.arena, reader.compact(raw)...)
	p.raw[1] = len(reader.arena)
	p.kind = jsonKind(raw)
	reader.pend = append(reader.pend, p)
}

// slowPath evolves the schema for the pending fields, then stores them,
// rescues them or drops them.
func (reader *jsonRows) slowPath() error {
	ev := reader.ev
	observed := make([]row.Column, 0, len(reader.pend))
	seen := make(map[string]int, len(reader.pend))
	for _, p := range reader.pend {
		name := string(reader.arena[p.name[0]:p.name[1]])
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
	for _, p := range reader.pend {
		name := reader.arena[p.name[0]:p.name[1]]
		raw := reader.arena[p.raw[0]:p.raw[1]]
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
		ok, err := reader.set(pos, raw)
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
			col.Name, p.kind, raw, col.TypeName(), row.ErrTypeConflict)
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
