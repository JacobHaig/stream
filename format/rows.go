package format

import (
	"encoding/json/jsontext"
	"errors"
	"io"
	"iter"
	"strings"

	"github.com/uhstray-io/stream/row"
)

// RowsOption configures the dynamic row readers JSONRows and CSVRows.
type RowsOption interface{ setRows(*rowsConfig) }

type rowsOptionFunc func(*rowsConfig)

func (set rowsOptionFunc) setRows(config *rowsConfig) { set(config) }

type rowsConfig struct {
	schema     *row.Schema
	mode       row.Evolution
	fold       bool
	allStrings bool
	sample     int
	comma      rune
	hints      []row.Column
}

// WithSchema sets the schema the reader starts from, such as the schema of
// the previous file of a source. The default is an empty schema: everything
// is inferred.
func WithSchema(s *row.Schema) RowsOption {
	return rowsOptionFunc(func(config *rowsConfig) { config.schema = s })
}

// WithHints gives the type of some columns, as Spark's schemaHints do: a
// field of one of these names gets this type, whatever type its values
// would infer, both in the first schema and when the field first appears
// later. A DECIMAL hint makes the reader take the number from its text
// exactly, never through a float. See ParseHints for the text form.
func WithHints(columns ...row.Column) RowsOption {
	return rowsOptionFunc(func(config *rowsConfig) { config.hints = append(config.hints, columns...) })
}

// WithEvolution sets the schema evolution mode (default row.AddNewColumns).
func WithEvolution(m row.Evolution) RowsOption {
	return rowsOptionFunc(func(config *rowsConfig) { config.mode = m })
}

// WithCaseInsensitiveNames matches field names to columns case-insensitively.
func WithCaseInsensitiveNames() RowsOption {
	return rowsOptionFunc(func(config *rowsConfig) { config.fold = true })
}

// CSVAllStrings makes CSVRows read every column as a String instead of
// inferring types.
func CSVAllStrings() RowsOption {
	return rowsOptionFunc(func(config *rowsConfig) { config.allStrings = true })
}

// CSVSampleRows sets how many records CSVRows reads to infer column types
// (default 1000).
func CSVSampleRows(n int) RowsOption {
	return rowsOptionFunc(func(config *rowsConfig) { config.sample = max(n, 1) })
}

func newRowsConfig(opts []RowsOption) rowsConfig {
	c := rowsConfig{sample: 1000, comma: ','}
	for _, option := range opts {
		option.setRows(&c)
	}
	return c
}

// RowReader reads rows from a stream against a schema that evolves as new
// fields appear. Rows returned earlier stay valid against the later schema,
// because columns are only appended (see row.Row). A widened column (Int to
// Float) may hold Int values in rows returned before the widening; the
// change is reported by Changes with row.ImpactWiden.
//
// A RowReader is not safe for concurrent use.
type RowReader struct {
	next func() (row.Row, error)
	ev   *evolver
	err  error
}

// Next returns the next row. At the end of the input it returns io.EOF.
// Errors are *DecodeError values with the line number; after an error, Next
// keeps returning it.
func (r *RowReader) Next() (row.Row, error) {
	if r.err != nil {
		return row.Row{}, r.err
	}
	rw, err := r.next()
	if err != nil {
		r.err = err
	}
	return rw, err
}

// All returns the remaining rows. On the first error it yields it and stops;
// the end of the input is not an error.
func (r *RowReader) All() iter.Seq2[row.Row, error] {
	return func(yield func(row.Row, error) bool) {
		for {
			rw, err := r.Next()
			if errors.Is(err, io.EOF) {
				return
			}
			if !yield(rw, err) || err != nil {
				return
			}
		}
	}
}

// Schema returns the current schema. Every row returned so far is valid
// against it.
func (r *RowReader) Schema() *row.Schema { return r.ev.schema }

// Changes returns the schema changes made since the previous call to
// Changes, in order.
func (r *RowReader) Changes() []row.Change {
	c := r.ev.changes
	r.ev.changes = nil
	return c
}

// Position markers in the evolver's name cache.
const (
	posIgnore = -1 // NoEvolution: drop the field
	posRescue = -2 // Rescue mode: put the field in _rescued_data
)

// evolver owns the evolving schema of a reader and the name lookup cache.
type evolver struct {
	schema  *row.Schema
	mode    row.Evolution
	fold    bool
	changes []row.Change
	cache   map[string]int        // field name -> position, posIgnore or posRescue
	rescued []byte                // the _rescued_data object being built for this row
	hints   map[string]row.Column // by name, in lower case when fold is set
}

func newEvolver(c rowsConfig) *evolver {
	evolving := &evolver{schema: c.schema, mode: c.mode, fold: c.fold, cache: make(map[string]int)}
	if len(c.hints) > 0 {
		evolving.hints = make(map[string]row.Column, len(c.hints))
		for _, hint := range c.hints {
			evolving.hints[hintKey(c.fold, hint.Name)] = hint
		}
	}
	return evolving
}

// hintKey is the key of a name in the hints: the name, or in lower case
// when names fold.
func hintKey(fold bool, name string) string {
	if fold {
		return strings.ToLower(name)
	}
	return name
}

// lookup returns the position for a field name, or ok=false if the name is
// not (yet) known. It does not allocate for cached names.
func (e *evolver) lookup(name []byte) (int, bool) {
	if p, ok := e.cache[string(name)]; ok {
		return p, true
	}
	var p int
	var ok bool
	if e.fold {
		p, ok = e.schema.IndexFold(string(name))
	} else {
		p, ok = e.schema.Index(string(name))
	}
	if ok {
		e.cache[string(name)] = p
	}
	return p, ok
}

// evolve merges observed into the schema. A hinted column is observed with
// its hinted type.
func (e *evolver) evolve(observed []row.Column) error {
	for index, column := range observed {
		if hint, hinted := e.hints[hintKey(e.fold, column.Name)]; hinted {
			observed[index].Kind, observed[index].Precision, observed[index].Scale = hint.Kind, hint.Precision, hint.Scale
		}
	}
	obs, err := row.NewSchema(observed...)
	if err != nil {
		return err
	}
	var opts []row.EvolveOption
	if e.fold {
		opts = append(opts, row.CaseInsensitive())
	}
	s, changes, err := e.schema.Evolve(obs, e.mode, opts...)
	if err != nil {
		return err
	}
	e.schema = s
	e.changes = append(e.changes, changes...)
	return nil
}

// unknown marks a name the schema still lacks after evolve (NoEvolution or Rescue
// mode) and returns its marker.
func (e *evolver) unknown(name string) int {
	p := posIgnore
	if e.mode == row.Rescue {
		p = posRescue
	}
	e.cache[name] = p
	return p
}

// rescue adds one field to the row's _rescued_data object. raw must be a
// JSON value.
func (e *evolver) rescue(name []byte, raw []byte) {
	if len(e.rescued) == 0 {
		e.rescued = append(e.rescued, '{')
	} else {
		e.rescued = append(e.rescued, ',')
	}
	e.rescued, _ = jsontext.AppendQuote(e.rescued, name)
	e.rescued = append(e.rescued, ':')
	e.rescued = append(e.rescued, raw...)
}

// flushRescued writes the _rescued_data object into b, if there is one.
func (e *evolver) flushRescued(b *row.Builder) {
	if len(e.rescued) == 0 {
		return
	}
	e.rescued = append(e.rescued, '}')
	if p, ok := e.schema.Index(row.RescuedColumn); ok {
		b.SetStringBytes(p, e.rescued)
	}
	e.rescued = e.rescued[:0]
}

// parseIntBytes parses a JSON or CSV integer without allocating. ok is false
// if b is not an integer or does not fit in int64.
func parseIntBytes(b []byte) (int64, bool) {
	neg := false
	i := 0
	if len(b) > 0 && (b[0] == '-' || b[0] == '+') {
		neg = b[0] == '-'
		i = 1
	}
	if i == len(b) {
		return 0, false
	}
	var u uint64
	for ; i < len(b); i++ {
		c := b[i] - '0'
		if c > 9 {
			return 0, false
		}
		if u > (1<<63)/10 {
			return 0, false
		}
		u = u*10 + uint64(c)
		if u > 1<<63 {
			return 0, false
		}
	}
	if neg {
		return -int64(u), true // -(1<<63) wraps to MinInt64, which is correct
	}
	if u > 1<<63-1 {
		return 0, false
	}
	return int64(u), true
}
