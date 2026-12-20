package row

import (
	"errors"
	"fmt"
	"strings"
)

// Evolution is the schema evolution mode: what happens when data has a field
// that the schema does not have, or a value whose type does not fit.
type Evolution uint8

const (
	// AddNewColumns appends new fields as columns and widens types (the
	// default). Type conflicts are errors.
	AddNewColumns Evolution = iota
	// Rescue never adds data columns. New fields and values that conflict
	// with their column's type go to the _rescued_data String column as a
	// JSON object; that column is appended the first time it is needed.
	// Widening still applies.
	Rescue
	// FailOnNewColumns makes a new field an error. Widening still applies;
	// type conflicts are errors.
	FailOnNewColumns
	// NoEvolution keeps the schema fixed: new fields are dropped, and a value that
	// does not fit its column (including one that would need widening) is an
	// error.
	NoEvolution
)

var evolutionNames = [...]string{"addNewColumns", "rescue", "failOnNewColumns", "none"}

// String returns the mode name in the form ParseEvolution accepts.
func (m Evolution) String() string {
	if int(m) < len(evolutionNames) {
		return evolutionNames[m]
	}
	return fmt.Sprintf("Evolution(%d)", m)
}

// ParseEvolution parses a mode name, case-insensitively: addNewColumns,
// rescue, failOnNewColumns or none.
func ParseEvolution(s string) (Evolution, error) {
	for i, n := range evolutionNames {
		if strings.EqualFold(s, n) {
			return Evolution(i), nil
		}
	}
	return 0, fmt.Errorf("row: unknown schema evolution mode %q", s)
}

// Errors returned (wrapped) by Evolve.
var (
	ErrNewColumn    = errors.New("new column")
	ErrTypeConflict = errors.New("type conflict")
)

// ChangeOp says what a Change does to one column.
type ChangeOp uint8

const (
	AddColumn    ChangeOp = iota + 1 // a column is appended
	WidenColumn                      // a column's kind widens (Null -> any, Int -> Float)
	RetypeColumn                     // a column's kind changes in a way that is not widening
	RenameColumn                     // the column at a position has a new name
	DropColumn                       // a column is removed
)

var opNames = [...]string{"", "add column", "widen column", "change column type", "rename column", "drop column"}

func (o ChangeOp) String() string {
	if int(o) < len(opNames) && o > 0 {
		return opNames[o]
	}
	return fmt.Sprintf("ChangeOp(%d)", o)
}

// Impact says what a schema change costs a table that already holds rows
// (plan §3).
type Impact uint8

const (
	// ImpactAppend is safe: stored rows stay valid and nothing is
	// recomputed. Adding a column, and widening a column that has held only
	// NULLs, are appends.
	ImpactAppend Impact = iota + 1
	// ImpactWiden changes how stored values are encoded (Int -> Float). The
	// table must be recomputed by difference.
	ImpactWiden
	// ImpactBreaking (rename, drop, narrowing or other type change) needs a
	// full refresh of the table and everything downstream.
	ImpactBreaking
)

var impactNames = [...]string{"", "append", "widen", "breaking"}

func (i Impact) String() string {
	if int(i) < len(impactNames) && i > 0 {
		return impactNames[i]
	}
	return fmt.Sprintf("Impact(%d)", i)
}

// Change is one schema change.
type Change struct {
	Op       ChangeOp
	Impact   Impact
	Position int    // column position (in the old schema for DropColumn)
	Column   string // column name (the new name for RenameColumn)
	OldName  string // RenameColumn only
	From, To Kind   // WidenColumn and RetypeColumn; To is also set for AddColumn
	// FromType and ToType are the column types as text when a decimal's
	// precision or scale changes, which From and To do not show.
	FromType, ToType string
}

func (c Change) String() string {
	switch c.Op {
	case AddColumn:
		return fmt.Sprintf("%s: add column %q %s at %d", c.Impact, c.Column, c.To, c.Position)
	case WidenColumn, RetypeColumn:
		if c.FromType != "" {
			return fmt.Sprintf("%s: %s %q %s -> %s", c.Impact, c.Op, c.Column, c.FromType, c.ToType)
		}
		return fmt.Sprintf("%s: %s %q %s -> %s", c.Impact, c.Op, c.Column, c.From, c.To)
	case RenameColumn:
		return fmt.Sprintf("%s: rename column %q to %q at %d", c.Impact, c.OldName, c.Column, c.Position)
	default:
		return fmt.Sprintf("%s: %s %q at %d", c.Impact, c.Op, c.Column, c.Position)
	}
}

// MaxImpact returns the largest impact among changes, or 0 if there are none.
func MaxImpact(changes []Change) Impact {
	var m Impact
	for _, c := range changes {
		m = max(m, c.Impact)
	}
	return m
}

// Fits reports whether a value of kind v can be stored in a column of kind
// col without a schema change: same kind, a NULL, or an Int in a Float
// column. (Readers may also convert some strings, such as timestamps; that
// is a per-value decision.)
func Fits(col, v Kind) bool {
	return v == col || v == KindNull || (col == KindFloat && v == KindInt)
}

// widenable reports whether a column of kind col may widen to hold v, and
// the impact of doing so.
func widenable(col, v Kind) (Impact, bool) {
	switch {
	case col == KindNull:
		return ImpactAppend, true // only NULLs are stored: nothing re-encodes
	case col == KindInt && v == KindFloat:
		return ImpactWiden, true
	}
	return 0, false
}

// EvolveOption configures Evolve.
type EvolveOption func(*evolveConfig)

type evolveConfig struct{ fold bool }

// CaseInsensitive makes Evolve match observed names to columns
// case-insensitively, as Spark does. A new column keeps the observed
// spelling.
func CaseInsensitive() EvolveOption { return func(c *evolveConfig) { c.fold = true } }

// Evolve merges the columns observed in data into s and returns the new
// schema and the list of changes. If nothing changes, it returns s itself and
// no changes. Observed columns are matched by name; their IDs and
// nullability are ignored. For each observed column:
//
//   - A new name: AddNewColumns appends it (nullable, with a fresh ID).
//     Rescue appends _rescued_data (once) instead. FailOnNewColumns returns
//     ErrNewColumn. None ignores it.
//   - The value fits (see Fits): no change.
//   - The column widens: a KindNull column takes the observed kind
//     (ImpactAppend), and an Int column becomes Float (ImpactWiden). In
//     None mode this is ErrTypeConflict instead.
//   - Anything else is a type conflict: Rescue appends _rescued_data (once)
//     and keeps the column; other modes return ErrTypeConflict.
//
// The errors are wrapped with the column name.
func (s *Schema) Evolve(observed *Schema, mode Evolution, opts ...EvolveOption) (*Schema, []Change, error) {
	var cfg evolveConfig
	for _, o := range opts {
		o(&cfg)
	}
	var (
		cols    []Column // copy-on-write of s.cols
		changes []Change
		nextID  = s.NextID()
		added   map[string]int // columns added by this call, by name (folded when cfg.fold)
	)
	key := func(name string) string {
		if cfg.fold {
			return strings.ToLower(name)
		}
		return name
	}
	lookup := func(name string) (int, bool) {
		var i int
		var ok bool
		if cfg.fold {
			i, ok = s.IndexFold(name)
		} else {
			i, ok = s.Index(name)
		}
		if !ok && added != nil {
			i, ok = added[key(name)]
		}
		return i, ok
	}
	write := func() []Column {
		if cols == nil {
			cols = append(make([]Column, 0, s.Len()+observed.Len()), s.Columns()...)
		}
		return cols
	}
	appendCol := func(name string, observed Column) {
		c := write()
		pos := len(c)
		cols = append(c, Column{ID: nextID, Name: name, Kind: observed.Kind, Precision: observed.Precision, Scale: observed.Scale, Nested: observed.Nested, Nullable: true})
		nextID++
		if added == nil {
			added = make(map[string]int)
		}
		added[key(name)] = pos
		changes = append(changes, Change{Op: AddColumn, Impact: ImpactAppend, Position: pos, Column: name, To: observed.Kind})
	}
	rescue := func() error {
		if i, ok := lookup(RescuedColumn); ok {
			if k := current(s, cols, i).Kind; k != KindString {
				return fmt.Errorf("row: column %q: is %s, want string: %w", RescuedColumn, k, ErrTypeConflict)
			}
			return nil
		}
		appendCol(RescuedColumn, Column{Kind: KindString})
		return nil
	}

	for i := range observed.Len() {
		oc := observed.cols[i]
		pos, ok := lookup(oc.Name)
		if !ok {
			switch mode {
			case AddNewColumns:
				appendCol(oc.Name, oc)
			case Rescue:
				if err := rescue(); err != nil {
					return nil, nil, err
				}
			case FailOnNewColumns:
				return nil, nil, fmt.Errorf("row: column %q: %w", oc.Name, ErrNewColumn)
			}
			continue
		}
		col := current(s, cols, pos)
		if Fits(col.Kind, oc.Kind) && (col.Kind != oc.Kind || (col.Kind != KindDecimal && !col.Kind.Nested()) || col.SameType(oc)) {
			continue
		}
		if impact, ok := widenable(col.Kind, oc.Kind); ok && mode != NoEvolution {
			c := write()
			c[pos].Kind, c[pos].Precision, c[pos].Scale, c[pos].Nested = oc.Kind, oc.Precision, oc.Scale, oc.Nested
			changes = append(changes, Change{Op: WidenColumn, Impact: impact, Position: pos,
				Column: col.Name, From: col.Kind, To: oc.Kind})
			continue
		}
		if mode == Rescue {
			if err := rescue(); err != nil {
				return nil, nil, err
			}
			continue
		}
		return nil, nil, fmt.Errorf("row: column %q: %s value in %s column: %w", col.Name, oc.TypeName(), col.TypeName(), ErrTypeConflict)
	}
	if cols == nil {
		return s, nil, nil
	}
	ns, err := build(cols, nextID)
	if err != nil {
		return nil, nil, err
	}
	return ns, changes, nil
}

func current(s *Schema, cols []Column, i int) Column {
	if cols != nil {
		return cols[i]
	}
	return s.cols[i]
}

// Diff compares an old schema with a new one, position by position, and
// returns the changes, for example between a table's stored schema and the
// schema its edited query now produces. Position matters because rows are
// positional: a column that moved is a rename at both positions.
//
//   - A column at the same position with another name: RenameColumn, breaking.
//   - Same name, kind changes: Null -> any is an append, Int -> Float a
//     widen, anything else a breaking RetypeColumn.
//   - Old columns past the new length: DropColumn, breaking.
//   - New columns past the old length: AddColumn, append.
//
// Nullability changes are not reported.
func Diff(old, new *Schema) []Change {
	var changes []Change
	for i := range max(old.Len(), new.Len()) {
		switch {
		case i >= new.Len():
			c := old.cols[i]
			changes = append(changes, Change{Op: DropColumn, Impact: ImpactBreaking, Position: i, Column: c.Name, From: c.Kind})
		case i >= old.Len():
			c := new.cols[i]
			changes = append(changes, Change{Op: AddColumn, Impact: ImpactAppend, Position: i, Column: c.Name, To: c.Kind})
		default:
			o, n := old.cols[i], new.cols[i]
			if o.Name != n.Name {
				changes = append(changes, Change{Op: RenameColumn, Impact: ImpactBreaking, Position: i,
					Column: n.Name, OldName: o.Name, From: o.Kind, To: n.Kind})
				continue
			}
			if o.Kind == n.Kind && o.SameType(n) {
				continue
			}
			if o.Kind == n.Kind {
				// A decimal whose precision or scale changed (its values
				// are stored at the old scale), or a nested type that
				// changed.
				changes = append(changes, Change{Op: RetypeColumn, Impact: ImpactBreaking, Position: i, Column: n.Name,
					From: o.Kind, To: n.Kind, FromType: o.TypeName(), ToType: n.TypeName()})
				continue
			}
			if impact, ok := widenable(o.Kind, n.Kind); ok {
				changes = append(changes, Change{Op: WidenColumn, Impact: impact, Position: i, Column: n.Name, From: o.Kind, To: n.Kind})
			} else {
				changes = append(changes, Change{Op: RetypeColumn, Impact: ImpactBreaking, Position: i, Column: n.Name, From: o.Kind, To: n.Kind})
			}
		}
	}
	return changes
}

// CanWiden reports whether a column of kind col can widen to hold a value of
// kind v: a KindNull column takes any kind, and Int widens to Float.
func CanWiden(col, v Kind) bool {
	_, ok := widenable(col, v)
	return ok
}
