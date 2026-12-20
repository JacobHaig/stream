package row

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
)

// Column describes one schema column.
type Column struct {
	// ID is stable for the life of the column and never reused, even after
	// the column is dropped. Rename detection and storage use it.
	ID int `json:"id"`
	// Name is the column name. Matching is case-sensitive unless an option
	// says otherwise.
	Name string `json:"name"`
	// Kind is the column type. A column of KindNull has seen only NULLs.
	Kind Kind `json:"type"`
	// Precision and Scale make a KindDecimal column DECIMAL(Precision,
	// Scale): 1 <= Precision <= MaxDecimalPrecision and 0 <= Scale <=
	// Precision. Every value of the column has this scale. Both are 0 for
	// the other kinds.
	Precision int `json:"precision,omitzero"`
	Scale     int `json:"scale,omitzero"`
	// Nested is the full type of a KindArray, KindStruct or KindMap
	// column, as the canonical text Type.String writes, such as
	// "struct<id:int,tags:array<string>>". It is "" for the other kinds.
	Nested string `json:"nested,omitzero"`
	// Nullable is informational: inferred columns are always nullable, and
	// readers do not enforce it (use an expectation for NOT NULL checks).
	Nullable bool `json:"nullable"`
}

// TypeName returns the column's type as text: the kind name, such as "int",
// "decimal(10,2)" for a decimal, or the nested type, such as
// "array<string>".
func (column Column) TypeName() string {
	if column.Kind.Nested() {
		return column.Nested
	}
	if column.Kind == KindDecimal {
		return fmt.Sprintf("decimal(%d,%d)", column.Precision, column.Scale)
	}
	return column.Kind.String()
}

// SameType reports whether two columns have the same type: the same kind,
// for decimals the same precision and scale, and for nested kinds the same
// nested type.
func (column Column) SameType(other Column) bool {
	return column.Kind == other.Kind && column.Precision == other.Precision && column.Scale == other.Scale && column.Nested == other.Nested
}

// RescuedColumn is the name of the String column that holds, as a JSON
// object, the fields that did not fit the schema in Rescue mode.
const RescuedColumn = "_rescued_data"

// Schema is an ordered, immutable list of columns. Columns are only ever
// appended, so a column's position never changes, and rows encoded against
// an older schema stay valid against a newer one.
//
// A nil *Schema is a valid empty schema for every read method and for
// Evolve. Methods never modify a Schema; Evolve returns a new one.
type Schema struct {
	cols   []Column
	index  map[string]int // exact name -> position
	fold   map[string]int // lower-cased name -> first position
	nextID int
	fp     string
}

// NewSchema returns a schema with the given columns, in order. Columns with
// ID 0 get fresh IDs above every given ID. Names must be non-empty and
// unique; IDs must be unique and not negative.
func NewSchema(cols ...Column) (*Schema, error) {
	next := 1
	for _, c := range cols {
		next = max(next, c.ID+1)
	}
	out := make([]Column, len(cols))
	copy(out, cols)
	for i := range out {
		if out[i].ID == 0 {
			out[i].ID = next
			next++
		}
	}
	return build(out, next)
}

// MustSchema is NewSchema that panics on error, for tests and literals.
func MustSchema(cols ...Column) *Schema {
	s, err := NewSchema(cols...)
	if err != nil {
		panic(err)
	}
	return s
}

// build checks cols and returns the schema. It takes ownership of cols.
func build(cols []Column, nextID int) (*Schema, error) {
	s := &Schema{
		cols:  cols,
		index: make(map[string]int, len(cols)),
		fold:  make(map[string]int, len(cols)),
	}
	ids := make(map[int]bool, len(cols))
	for i, c := range cols {
		switch {
		case c.Name == "":
			return nil, fmt.Errorf("row: schema: column %d has no name", i)
		case c.ID <= 0:
			return nil, fmt.Errorf("row: schema: column %q has invalid ID %d", c.Name, c.ID)
		case !c.Kind.Valid():
			return nil, fmt.Errorf("row: schema: column %q has invalid kind %d", c.Name, c.Kind)
		case c.Kind == KindDecimal && (c.Precision < 1 || c.Precision > MaxDecimalPrecision || c.Scale < 0 || c.Scale > c.Precision):
			return nil, fmt.Errorf("row: schema: column %q is DECIMAL(%d, %d): the precision must be 1 to %d and the scale 0 to the precision", c.Name, c.Precision, c.Scale, MaxDecimalPrecision)
		case c.Kind != KindDecimal && (c.Precision != 0 || c.Scale != 0):
			return nil, fmt.Errorf("row: schema: column %q is %s and has a precision or a scale", c.Name, c.Kind)
		case !c.Kind.Nested() && c.Nested != "":
			return nil, fmt.Errorf("row: schema: column %q is %s and has a nested type", c.Name, c.Kind)
		case c.Kind.Nested() && !canonicalNested(c):
			return nil, fmt.Errorf("row: schema: column %q is %s and its nested type %q is not the canonical text of a %s type", c.Name, c.Kind, c.Nested, c.Kind)
		case ids[c.ID]:
			return nil, fmt.Errorf("row: schema: duplicate column ID %d", c.ID)
		}
		if _, dup := s.index[c.Name]; dup {
			return nil, fmt.Errorf("row: schema: duplicate column name %q", c.Name)
		}
		ids[c.ID] = true
		s.index[c.Name] = i
		if _, ok := s.fold[strings.ToLower(c.Name)]; !ok {
			s.fold[strings.ToLower(c.Name)] = i
		}
		nextID = max(nextID, c.ID+1)
	}
	s.nextID = nextID
	s.fp = fingerprint(cols)
	return s, nil
}

// canonicalNested reports whether a nested column's type text is the
// canonical text of a type of its kind.
func canonicalNested(column Column) bool {
	typ, err := ParseType(column.Nested)
	return err == nil && typ.Kind == column.Kind && typ.String() == column.Nested
}

func fingerprint(cols []Column) string {
	var b []byte
	for _, c := range cols {
		b = strconv.AppendInt(b, int64(c.ID), 10)
		b = append(b, ' ')
		b = strconv.AppendQuote(b, c.Name)
		b = append(b, ' ')
		b = append(b, c.TypeName()...)
		if !c.Nullable {
			b = append(b, " not null"...)
		}
		b = append(b, '\n')
	}
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:16])
}

// Len returns the number of columns.
func (s *Schema) Len() int {
	if s == nil {
		return 0
	}
	return len(s.cols)
}

// Column returns the column at position i.
func (s *Schema) Column(i int) Column { return s.cols[i] }

// Columns returns a copy of the columns, in position order.
func (s *Schema) Columns() []Column {
	if s == nil {
		return nil
	}
	return append([]Column(nil), s.cols...)
}

// Names returns the column names, in position order.
func (s *Schema) Names() []string {
	names := make([]string, s.Len())
	for i := range names {
		names[i] = s.cols[i].Name
	}
	return names
}

// Index returns the position of the column with exactly this name, in O(1).
func (s *Schema) Index(name string) (int, bool) {
	if s == nil {
		return 0, false
	}
	i, ok := s.index[name]
	return i, ok
}

// IndexFold is Index with case-insensitive matching (Unicode lower case). An
// exact match wins; otherwise the first column that matches.
func (s *Schema) IndexFold(name string) (int, bool) {
	if s == nil {
		return 0, false
	}
	if i, ok := s.index[name]; ok {
		return i, true
	}
	i, ok := s.fold[strings.ToLower(name)]
	return i, ok
}

// NextID returns the ID the next appended column will get.
func (s *Schema) NextID() int {
	if s == nil {
		return 1
	}
	return s.nextID
}

// Fingerprint returns a hex digest of the columns' IDs, names, kinds and
// nullability, in order. Equal schemas have equal fingerprints.
func (s *Schema) Fingerprint() string {
	if s == nil {
		return fingerprint(nil)
	}
	return s.fp
}

// Equal reports whether s and o have the same columns.
func (s *Schema) Equal(o *Schema) bool { return s.Fingerprint() == o.Fingerprint() }

// String formats the schema as SQL-like column definitions, such as
// "id int, name string NOT NULL".
func (s *Schema) String() string {
	var b strings.Builder
	for i := range s.Len() {
		c := s.cols[i]
		if i > 0 {
			b.WriteString(", ")
		}
		b.WriteString(c.Name)
		b.WriteByte(' ')
		b.WriteString(c.TypeName())
		if !c.Nullable {
			b.WriteString(" NOT NULL")
		}
	}
	return b.String()
}

type schemaJSON struct {
	Columns []Column `json:"columns"`
	NextID  int      `json:"next_id"`
}

// MarshalJSON encodes the schema as
// {"columns":[{"id":1,"name":"a","type":"int","nullable":true}],"next_id":2}.
func (s *Schema) MarshalJSON() ([]byte, error) {
	cols := s.Columns()
	if cols == nil {
		cols = []Column{}
	}
	return json.Marshal(schemaJSON{Columns: cols, NextID: s.NextID()})
}

// UnmarshalJSON decodes the form written by MarshalJSON and checks it like
// NewSchema, except that every column must have an ID.
func (s *Schema) UnmarshalJSON(b []byte) error {
	var j schemaJSON
	if err := json.Unmarshal(b, &j); err != nil {
		return fmt.Errorf("row: schema: %w", err)
	}
	if j.Columns == nil {
		j.Columns = []Column{}
	}
	t, err := build(j.Columns, max(j.NextID, 1))
	if err != nil {
		return err
	}
	*s = *t
	return nil
}
