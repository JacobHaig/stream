package format

import (
	"encoding/csv"
	"encoding/json/jsontext"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"unsafe"

	"github.com/uhstray-io/stream/row"
)

// CSVRows returns a reader of CSV (RFC 4180) as rows. The first record is the
// header and gives the column names; a leading UTF-8 byte order mark is
// ignored, and duplicate names are an error. Every record must have as many
// fields as the header.
//
// Column types are inferred from the first CSVSampleRows records (default
// 1000): a column whose non-empty cells all parse as integers is Int, as
// numbers is Float, as true/false (any case) is Bool; anything else is
// String. CSVAllStrings reads every column as String. An empty cell is NULL
// in both cases (encoding/csv cannot tell "" from an empty field).
//
// After the sample, a cell that does not fit its column (such as 1.5 in an
// Int column, or text in a Float column) evolves the schema per the
// evolution mode, as JSONRows does: Int widens to Float, and other
// conflicts are errors, or go to _rescued_data in Rescue mode. A String
// column accepts any cell. Header columns that the schema does not take
// (NoEvolution or Rescue mode) are dropped or rescued on every row.
func CSVRows(r io.Reader, opts ...RowsOption) *RowReader {
	c := newRowsConfig(opts)
	cr := csv.NewReader(r)
	cr.Comma = c.comma
	x := &csvRows{cr: cr, cfg: c, ev: newEvolver(c)}
	return &RowReader{next: x.next, ev: x.ev}
}

type csvRows struct {
	cr      *csv.Reader
	cfg     rowsConfig
	ev      *evolver
	b       row.Builder
	started bool
	header  []string
	pos     []int // header index -> schema position, posIgnore or posRescue
	sample  [][]string
	lines   []int // line of each sample record
	line    int
	pend    []int // header indexes of cells that need the slow path
}

func (x *csvRows) fail(line int, err error) error {
	return &DecodeError{Format: "csv", Line: line, Err: err}
}

func (x *csvRows) read() ([]string, error) {
	rec, err := x.cr.Read()
	if err != nil {
		if errors.Is(err, io.EOF) {
			return nil, io.EOF
		}
		return nil, x.fail(parseLine(err, x.line+1), parseCause(err))
	}
	x.line, _ = x.cr.FieldPos(0)
	return rec, nil
}

func (x *csvRows) start() error {
	x.started = true
	hdr, err := x.read()
	if err != nil {
		return err
	}
	x.header = append([]string(nil), hdr...)
	if len(x.header) > 0 {
		x.header[0] = strings.TrimPrefix(x.header[0], "\uFEFF")
	}
	seen := make(map[string]bool, len(x.header))
	for _, h := range x.header {
		if seen[h] {
			return x.fail(1, fmt.Errorf("duplicate header column %q", h))
		}
		seen[h] = true
	}
	kinds := make([]row.Kind, len(x.header))
	for len(x.sample) < x.cfg.sample {
		rec, err := x.read()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return err
		}
		x.sample = append(x.sample, rec)
		x.lines = append(x.lines, x.line)
		for i, cell := range rec {
			kinds[i] = mergeKinds(kinds[i], cellKind(cell))
		}
	}
	x.cr.ReuseRecord = true
	observed := make([]row.Column, len(x.header))
	var scratch row.Builder
	// conflictLine is the first sampled record holding a cell its column
	// cannot take. The schema is settled from the whole sample at once, so
	// a conflict surfaces here rather than at the record that caused it;
	// without this the error would be reported at line 1, the header,
	// where no bad-record policy can act on it.
	conflictLine := 0
	for i, h := range x.header {
		k := kinds[i]
		if x.cfg.allStrings {
			k = row.KindString
		}
		// An existing column that takes every sampled cell (a String column
		// takes any text) is observed as its own kind.
		if p, ok := x.ev.lookup([]byte(h)); ok {
			col := x.ev.schema.Column(p)
			fits := true
			for sampled, rec := range x.sample {
				if rec[i] != "" && !setCell(&scratch, 0, col, rec[i]) {
					fits = false
					if line := x.lines[sampled]; conflictLine == 0 || line < conflictLine {
						conflictLine = line
					}
					break
				}
			}
			if fits {
				k = col.Kind
			}
			scratch.Reset()
		}
		observed[i] = row.Column{Name: h, Kind: k, Nullable: true}
	}
	if err := x.ev.evolve(observed); err != nil {
		if conflictLine > 0 && errors.Is(err, row.ErrTypeConflict) {
			// A cell that does not fit its column is one bad record, and
			// the record is the one the reader names, so that skipping it
			// (files.SkipRecord) drops that record and nothing else.
			return x.fail(conflictLine, err)
		}
		return x.fail(1, err)
	}
	x.pos = make([]int, len(x.header))
	for i, h := range x.header {
		p, ok := x.ev.lookup([]byte(h))
		if !ok {
			p = x.ev.unknown(h)
		}
		x.pos[i] = p
	}
	return nil
}

func (x *csvRows) next() (row.Row, error) {
	if !x.started {
		if err := x.start(); err != nil {
			return row.Row{}, err
		}
	}
	var rec []string
	line := 0
	if len(x.sample) > 0 {
		rec, line = x.sample[0], x.lines[0]
		x.sample[0] = nil
		x.sample, x.lines = x.sample[1:], x.lines[1:]
	} else {
		var err error
		if rec, err = x.read(); err != nil {
			return row.Row{}, err
		}
		line = x.line
	}
	rw, err := x.build(rec)
	if err != nil {
		x.b.Reset()
		x.ev.rescued = x.ev.rescued[:0]
		return row.Row{}, x.fail(line, err)
	}
	return rw, nil
}

func (x *csvRows) build(rec []string) (row.Row, error) {
	ev := x.ev
	x.pend = x.pend[:0]
	for i, cell := range rec {
		p := x.pos[i]
		switch {
		case p == posIgnore:
			continue
		case p == posRescue:
			if cell != "" {
				x.rescue(i, cell)
			}
			continue
		case cell == "":
			continue
		}
		col := ev.schema.Column(p)
		if setCell(&x.b, p, col, cell) {
			continue
		}
		if ev.mode == row.Rescue && !row.CanWiden(col.Kind, cellKind(cell)) {
			x.rescue(i, cell)
			continue
		}
		x.pend = append(x.pend, i)
	}
	if len(x.pend) > 0 {
		observed := make([]row.Column, len(x.pend))
		for j, i := range x.pend {
			observed[j] = row.Column{Name: x.header[i], Kind: cellKind(rec[i]), Nullable: true}
		}
		if err := ev.evolve(observed); err != nil {
			return row.Row{}, err
		}
		for _, i := range x.pend {
			p := x.pos[i]
			col := ev.schema.Column(p)
			if setCell(&x.b, p, col, rec[i]) {
				continue
			}
			if ev.mode == row.Rescue {
				x.rescue(i, rec[i])
				continue
			}
			return row.Row{}, fmt.Errorf("column %q: %q does not fit %s column: %w", col.Name, rec[i], col.TypeName(), row.ErrTypeConflict)
		}
	}
	ev.flushRescued(&x.b)
	return x.b.Row(), nil
}

func (x *csvRows) rescue(i int, cell string) {
	raw, _ := jsontext.AppendQuote(nil, cell)
	x.ev.rescue([]byte(x.header[i]), raw)
}

// setCell stores a non-empty cell at pos if it parses as the column's type.
func setCell(b *row.Builder, pos int, column row.Column, cell string) bool {
	switch column.Kind {
	case row.KindDecimal:
		return setDecimal(b, pos, column, cell)
	case row.KindString:
		b.SetString(pos, cell)
	case row.KindInt:
		i, ok := parseIntBytes(unsafe.Slice(unsafe.StringData(cell), len(cell)))
		if !ok {
			return false
		}
		b.SetInt(pos, i)
	case row.KindFloat:
		f, ok := parseNumber(cell)
		if !ok {
			return false
		}
		b.SetFloat(pos, f)
	case row.KindBool:
		switch {
		case strings.EqualFold(cell, "true"):
			b.SetBool(pos, true)
		case strings.EqualFold(cell, "false"):
			b.SetBool(pos, false)
		default:
			return false
		}
	case row.KindTimestamp:
		v, err := row.ParseTimestamp(cell)
		if err != nil {
			return false
		}
		b.Set(pos, v)
	case row.KindDate:
		v, err := row.ParseDate(cell)
		if err != nil {
			return false
		}
		b.Set(pos, v)
	case row.KindBytes:
		b.Set(pos, row.BytesString(cell))
	default:
		return false
	}
	return true
}

// parseNumber parses a decimal number. Unlike strconv.ParseFloat alone, it
// rejects "inf", "nan" and hex floats, which are text in CSV.
//
// The syntax is checked before strconv.ParseFloat is called, because
// ParseFloat reports a syntax error by allocating a *strconv.NumError with
// a copy of the text in it: two objects for every cell that merely looks
// like a number. Type inference reads a sample of up to CSVSampleRows
// records of every file, and text that starts with a digit and is not a
// number is ordinary (a date, a version, an identifier), so those two
// objects a cell would be a fixed cost of opening a file. After this check
// ParseFloat can only fail out of range, which the caller keeps.
func parseNumber(s string) (float64, bool) {
	if !isDecimalFloat(s) {
		return 0, false
	}
	f, err := strconv.ParseFloat(s, 64)
	if err != nil && !errors.Is(err, strconv.ErrRange) {
		return 0, false
	}
	return f, true
}

// isDecimalFloat reports whether text is a decimal floating-point literal:
// an optional sign, digits with an optional point, and an optional decimal
// exponent, with at least one digit in the mantissa. That is the grammar
// strconv.ParseFloat accepts, less the forms a CSV cell must not take:
// "inf", "nan", a hexadecimal float, and digits split by underscores.
func isDecimalFloat(text string) bool {
	at := 0
	if at < len(text) && (text[at] == '+' || text[at] == '-') {
		at++
	}
	mantissaDigits := 0
	for at < len(text) && text[at] >= '0' && text[at] <= '9' {
		at++
		mantissaDigits++
	}
	if at < len(text) && text[at] == '.' {
		at++
		for at < len(text) && text[at] >= '0' && text[at] <= '9' {
			at++
			mantissaDigits++
		}
	}
	if mantissaDigits == 0 {
		return false
	}
	if at < len(text) && (text[at] == 'e' || text[at] == 'E') {
		at++
		if at < len(text) && (text[at] == '+' || text[at] == '-') {
			at++
		}
		exponentDigits := 0
		for at < len(text) && text[at] >= '0' && text[at] <= '9' {
			at++
			exponentDigits++
		}
		if exponentDigits == 0 {
			return false
		}
	}
	return at == len(text)
}

// cellKind infers the kind of one CSV cell.
func cellKind(s string) row.Kind {
	switch {
	case s == "":
		return row.KindNull
	case strings.EqualFold(s, "true") || strings.EqualFold(s, "false"):
		return row.KindBool
	}
	if _, ok := parseIntBytes(unsafe.Slice(unsafe.StringData(s), len(s))); ok {
		return row.KindInt
	}
	if _, ok := parseNumber(s); ok {
		return row.KindFloat
	}
	return row.KindString
}

// mergeKinds combines the kinds of two cells of one column.
func mergeKinds(a, b row.Kind) row.Kind {
	switch {
	case a == b || b == row.KindNull:
		return a
	case a == row.KindNull:
		return b
	case (a == row.KindInt && b == row.KindFloat) || (a == row.KindFloat && b == row.KindInt):
		return row.KindFloat
	}
	return row.KindString
}
