package format

import (
	"bufio"
	"encoding/csv"
	"errors"
	"fmt"
	"io"
	"iter"
	"reflect"
	"strings"
)

// CSVOption configures the CSV codec.
type CSVOption interface{ setCSV(*csvConfig) }

type csvOptionFunc func(*csvConfig)

func (set csvOptionFunc) setCSV(config *csvConfig) { set(config) }

// CSVReadOption configures both ways to read CSV: the CSV codec, which
// decodes into structs, and CSVRows, which reads dynamic rows.
type CSVReadOption interface {
	CSVOption
	RowsOption
}

type csvDelimiter rune

func (delimiter csvDelimiter) setCSV(config *csvConfig)   { config.comma = rune(delimiter) }
func (delimiter csvDelimiter) setRows(config *rowsConfig) { config.comma = rune(delimiter) }

// UnknownColumnPolicy says what decoding does with a header column that
// matches no field of the row type.
type UnknownColumnPolicy int

const (
	// RejectUnknownColumns makes an unknown column a decode error. It is the
	// default, so that a typo in a tag or a schema change is noticed.
	RejectUnknownColumns UnknownColumnPolicy = iota
	// IgnoreUnknownColumns skips unknown columns.
	IgnoreUnknownColumns
)

type csvConfig struct {
	comma   rune
	header  bool
	unknown UnknownColumnPolicy
	crlf    bool
}

// CSVDelimiter sets the field delimiter (default ',') of the CSV codec or
// of CSVRows. It may not be '"', '\r', '\n' or the Unicode replacement
// character.
func CSVDelimiter(delimiter rune) CSVReadOption { return csvDelimiter(delimiter) }

// CSVNoHeader declares that the data has no header row. Columns then map to
// the row type's fields in declaration order, every record must have one
// column per field, and Encode writes no header.
func CSVNoHeader() CSVOption {
	return csvOptionFunc(func(config *csvConfig) { config.header = false })
}

// CSVUnknownColumns sets the policy for header columns that match no field.
func CSVUnknownColumns(p UnknownColumnPolicy) CSVOption {
	return csvOptionFunc(func(config *csvConfig) { config.unknown = p })
}

// CSVCRLF makes Encode end lines with "\r\n" instead of "\n".
func CSVCRLF() CSVOption {
	return csvOptionFunc(func(config *csvConfig) { config.crlf = true })
}

// CSV returns a codec for comma-separated values (RFC 4180, as implemented
// by encoding/csv). T must be a struct type.
//
// # Column mapping
//
// Each exported field is one column, named by its `csv:"name"` tag, or by
// the field name if it has no tag. The tag `csv:"-"` skips a field. Fields of
// embedded structs without a tag are flattened into the parent. Two fields
// with the same column name are an error.
//
// By default the first record is a header, matched to fields by exact
// name; columns may come in any order. Fields with no column keep their zero
// value; unknown columns follow the CSVUnknownColumns policy. A leading UTF-8
// byte order mark is ignored. Empty input decodes to no rows.
//
// # Field types
//
//   - string, bool (strconv.ParseBool), all int and uint widths, float32 and
//     float64, and named types with those kinds;
//   - types implementing encoding.TextMarshaler and encoding.TextUnmarshaler,
//     which includes time.Time (RFC 3339);
//   - pointers to any of these: an empty cell decodes to nil, and nil
//     encodes to an empty cell. Use pointers for nullable columns: an empty
//     cell for a non-pointer number or bool is an error.
//
// Other field types make Decode and Encode fail with an error.
//
// Like encoding/csv, decoding turns "\r\n" inside a quoted field into "\n",
// so a value containing "\r\n" does not survive a round trip unchanged.
func CSV[T any](opts ...CSVOption) Codec[T] {
	cfg := csvConfig{comma: ',', header: true, unknown: RejectUnknownColumns}
	for _, option := range opts {
		option.setCSV(&cfg)
	}
	return csvCodec[T]{cfg: cfg}
}

type csvCodec[T any] struct {
	cfg csvConfig
}

func (csvCodec[T]) Name() string { return "csv" }

func (c csvCodec[T]) Decode(r io.Reader) iter.Seq2[T, error] {
	return func(yield func(T, error) bool) {
		var zero T
		fail := func(line int, column string, err error) {
			yield(zero, &DecodeError{Format: "csv", Line: line, Column: column, Err: err})
		}
		plan, err := planFor(reflect.TypeFor[T]())
		if err != nil {
			fail(0, "", err)
			return
		}
		cr := csv.NewReader(r)
		cr.Comma = c.cfg.comma
		cr.ReuseRecord = true

		var cols []int // record index → plan field index, or -1 to skip
		if c.cfg.header {
			rec, err := cr.Read()
			if errors.Is(err, io.EOF) {
				return
			}
			if err != nil {
				fail(parseLine(err, 1), "", parseCause(err))
				return
			}
			if cols, err = plan.mapHeader(rec, c.cfg.unknown); err != nil {
				fail(1, "", err)
				return
			}
		} else {
			cr.FieldsPerRecord = len(plan.fields)
			cols = make([]int, len(plan.fields))
			for i := range cols {
				cols[i] = i
			}
		}

		for {
			rec, err := cr.Read()
			if errors.Is(err, io.EOF) {
				return
			}
			if err != nil {
				fail(parseLine(err, 0), "", parseCause(err))
				return
			}
			line, _ := cr.FieldPos(0)
			var row T
			rv := reflect.ValueOf(&row).Elem()
			for i, s := range rec {
				if cols[i] < 0 {
					continue
				}
				f := &plan.fields[cols[i]]
				if err := f.decode(rv.FieldByIndex(f.index), s); err != nil {
					fail(line, f.name, err)
					return
				}
			}
			if !yield(row, nil) {
				return
			}
		}
	}
}

// parseLine extracts the starting line of a *csv.ParseError.
func parseLine(err error, fallback int) int {
	var pe *csv.ParseError
	if errors.As(err, &pe) {
		return pe.StartLine
	}
	return fallback
}

// parseCause unwraps a *csv.ParseError, whose line DecodeError reports.
func parseCause(err error) error {
	var pe *csv.ParseError
	if errors.As(err, &pe) {
		if pe.Column > 0 {
			return fmt.Errorf("column %d: %w", pe.Column, pe.Err)
		}
		return pe.Err
	}
	return err
}

func (c csvCodec[T]) Encode(w io.Writer, rows iter.Seq[T]) error {
	plan, err := planFor(reflect.TypeFor[T]())
	if err != nil {
		return fmt.Errorf("csv: %w", err)
	}
	bw := bufio.NewWriterSize(w, 64<<10)
	cw := csv.NewWriter(bw)
	cw.Comma = c.cfg.comma
	cw.UseCRLF = c.cfg.crlf
	newline := "\n"
	if c.cfg.crlf {
		newline = "\r\n"
	}

	rec := make([]string, len(plan.fields))
	write := func() error {
		// A record of one empty field would be written as an empty line,
		// which readers skip; quote it so the row survives.
		if len(rec) == 1 && rec[0] == "" {
			cw.Flush()
			if err := cw.Error(); err != nil {
				return err
			}
			_, err := bw.WriteString(`""` + newline)
			return err
		}
		return cw.Write(rec)
	}

	if c.cfg.header {
		for i, f := range plan.fields {
			rec[i] = f.name
		}
		if err := write(); err != nil {
			return fmt.Errorf("csv: write header: %w", err)
		}
	}
	n := 0
	for row := range rows {
		n++
		rv := reflect.ValueOf(&row).Elem()
		for i := range plan.fields {
			f := &plan.fields[i]
			s, err := f.encode(rv.FieldByIndex(f.index))
			if err != nil {
				return fmt.Errorf("csv: row %d: column %q: %w", n, f.name, err)
			}
			rec[i] = s
		}
		if err := write(); err != nil {
			return fmt.Errorf("csv: row %d: %w", n, err)
		}
	}
	cw.Flush()
	if err := cw.Error(); err != nil {
		return fmt.Errorf("csv: %w", err)
	}
	if err := bw.Flush(); err != nil {
		return fmt.Errorf("csv: %w", err)
	}
	return nil
}

// mapHeader maps header columns to field indexes.
func (p *csvPlan) mapHeader(header []string, unknown UnknownColumnPolicy) ([]int, error) {
	cols := make([]int, len(header))
	seen := make(map[string]bool, len(header))
	for i, name := range header {
		if i == 0 {
			name = strings.TrimPrefix(name, "\uFEFF")
		}
		if seen[name] {
			return nil, fmt.Errorf("duplicate header column %q", name)
		}
		seen[name] = true
		fi, ok := p.byName[name]
		if !ok {
			if unknown == RejectUnknownColumns {
				return nil, fmt.Errorf("unknown column %q (known: %s); use CSVUnknownColumns(IgnoreUnknownColumns) to skip it",
					name, strings.Join(p.names(), ", "))
			}
			fi = -1
		}
		cols[i] = fi
	}
	return cols, nil
}
