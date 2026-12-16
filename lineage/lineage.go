package lineage

import (
	"fmt"
	"strings"
)

// Derivation says how an output column depends on an input column.
//
// The first three are direct: the input value is part of the output value.
// The rest are indirect: the input decided which rows are in the output, or
// how they were grouped, but its value is not in them.
type Derivation uint8

// The derivations.
const (
	Identity    Derivation = iota + 1 // the input value, copied
	Transform                         // computed from the input value
	Aggregation                       // aggregated over many rows
	Filter                            // indirect: it chose which rows are here
	Join                              // indirect: a join key
	GroupBy                           // indirect: a grouping key, or an AUTO CDC key
	Sort                              // indirect: an ordering, such as SEQUENCE BY
	Conditional                       // indirect: an expectation, or a CDC delete rule
)

var derivationNames = [...]string{
	Identity:    "identity",
	Transform:   "transform",
	Aggregation: "aggregation",
	Filter:      "filter",
	Join:        "join",
	GroupBy:     "group_by",
	Sort:        "sort",
	Conditional: "conditional",
}

// String returns the derivation's name, as it is written in JSON.
func (derivation Derivation) String() string {
	if int(derivation) < len(derivationNames) && derivationNames[derivation] != "" {
		return derivationNames[derivation]
	}
	return "unknown"
}

// parseDerivation returns the derivation with the given name.
func parseDerivation(name string) (Derivation, bool) {
	for value, text := range derivationNames {
		if text != "" && text == name {
			return Derivation(value), true
		}
	}
	return 0, false
}

// Direct reports whether the input value is part of the output value.
// An indirect derivation says the input shaped the output without being in
// it.
func (derivation Derivation) Direct() bool {
	switch derivation {
	case Identity, Transform, Aggregation:
		return true
	}
	return false
}

// Combine returns the derivation of a chain: an edge of kind outer over
// one of kind inner.
//
// An indirect kind wins, because a column that only chose which rows are
// here does not become part of a value by passing through another hop. The
// inner one wins first: it says where the column actually entered the
// computation, which is the more useful answer. A column filtered on three
// hops down is a filter edge, not a group-by edge, even if the hop above
// it groups. Among direct kinds the one that says the most wins, so an
// identity over a transform is a transform.
func Combine(outer, inner Derivation) Derivation {
	switch {
	case outer == 0:
		return inner
	case inner == 0:
		return outer
	case !inner.Direct():
		return inner
	case !outer.Direct():
		return outer
	case outer > inner:
		return outer
	}
	return inner
}

// MarshalText writes the derivation's name.
func (derivation Derivation) MarshalText() ([]byte, error) {
	if derivation == 0 {
		return nil, fmt.Errorf("lineage: derivation 0 has no name")
	}
	return []byte(derivation.String()), nil
}

// UnmarshalText reads a derivation written by MarshalText.
func (derivation *Derivation) UnmarshalText(text []byte) error {
	parsed, known := parseDerivation(string(text))
	if !known {
		return fmt.Errorf("lineage: %q is not a derivation", text)
	}
	*derivation = parsed
	return nil
}

// stronger returns the derivation of a column that passes through two
// edges, one above the other: an aggregate of a transform is an aggregate,
// a transform of a copy is a transform, and a copy of a copy is a copy.
// It is only used for direct derivations; indirect edges never compose,
// because an indirect edge is already about the rows, not the values.
func stronger(outer, inner Derivation) Derivation {
	if outer > inner {
		return outer
	}
	return inner
}

// The kinds of thing a table reads.
const (
	KindTable  = "table"
	KindSource = "source"
)

// Ref names a table or a source that a table reads. A table's Schema is
// the pipeline that writes it; a source has none.
type Ref struct {
	Kind   string `json:"kind"`
	Schema string `json:"schema,omitempty"`
	Name   string `json:"name"`
}

// TableRef returns the reference of a table of the named pipeline.
func TableRef(schema, name string) Ref { return Ref{Kind: KindTable, Schema: schema, Name: name} }

// SourceRef returns the reference of a source.
func SourceRef(name string) Ref { return Ref{Kind: KindSource, Name: name} }

// String returns the reference as one word: "table:sales.orders" or
// "source:drops".
func (ref Ref) String() string {
	if ref.Kind == KindSource || ref.Schema == "" {
		return ref.Kind + ":" + ref.Name
	}
	return ref.Kind + ":" + ref.Schema + "." + ref.Name
}

// IsZero reports whether the reference names nothing.
func (ref Ref) IsZero() bool { return ref.Kind == "" && ref.Name == "" }

// compare orders references, so that lineage files are byte-identical
// whatever order the plan was walked in.
func (ref Ref) compare(other Ref) int {
	if order := strings.Compare(ref.Kind, other.Kind); order != 0 {
		return order
	}
	if order := strings.Compare(ref.Schema, other.Schema); order != 0 {
		return order
	}
	return strings.Compare(ref.Name, other.Name)
}

// ColumnRef names one column of one table or source.
type ColumnRef struct {
	Ref
	Column string `json:"column"`
}

// String returns "table:sales.orders.amount".
func (ref ColumnRef) String() string { return ref.Ref.String() + "." + ref.Column }

// Edge is one dependency of an output column on an input column.
type Edge struct {
	// From is the table or source the input column belongs to.
	From Ref `json:"from"`
	// Column is the input column's name. For the columns a live star
	// gains at run time it is LiveColumn.
	Column string `json:"column"`
	// Derivation says how the output column depends on it.
	Derivation Derivation `json:"derivation"`
	// Expression is the text that computed the output column, when the
	// plan had one.
	Expression string `json:"expression,omitempty"`
}

// LiveColumn stands for the columns a live star passes through: the ones
// that are not in the plan because they appear only when data arrives.
const LiveColumn = "*"

// Origin says what fills a column that has no input column of its own.
type Origin string

// The origins. An ordinary column has none: its edges say where it comes
// from.
const (
	// Constant marks a column whose value is written in the definition.
	Constant Origin = "constant"
	// Generated marks a column the engine makes: count(*), and the
	// __START_AT and __END_AT columns of an AUTO CDC history table.
	Generated Origin = "generated"
	// Live marks the stand-in for the columns a live star gains at run
	// time, which the plan cannot name.
	Live Origin = "live"
)

// Column is one output column of a table, and where its values come from.
type Column struct {
	Name string `json:"name"`
	// Type is the column's SQL type at compile time.
	Type string `json:"type,omitempty"`
	// Origin is set for a column that has no input column of its own.
	Origin Origin `json:"origin,omitempty"`
	// Edges are the input columns it depends on, in a fixed order.
	Edges []Edge `json:"edges,omitempty"`
}

// Accounted reports whether the column is explained: it has at least one
// direct edge, or it says why it has none. Issue #4 asks that every output
// column be accounted for.
func (column Column) Accounted() bool {
	if column.Origin != "" {
		return true
	}
	for _, edge := range column.Edges {
		if edge.Derivation.Direct() {
			return true
		}
	}
	return false
}

// Node is one operator of a table's bound plan. Nodes are in the order a
// depth-first walk from the table's root visits them, so node 0 is always
// the root.
type Node struct {
	// Operator is what the node does: scan, filter, project, aggregate,
	// join, union, distinct, narrow or table.
	Operator string `json:"op"`
	// Detail is the operator's expression text, as EXPLAIN shows it.
	Detail string `json:"detail,omitempty"`
	// Inputs are the nodes that feed it, as indexes into Table.Nodes.
	Inputs []int `json:"inputs,omitempty"`
	// Columns are the operator's output columns.
	Columns []string `json:"columns,omitempty"`
	// Reads is what a scan reads; nil for every other operator.
	Reads *Ref `json:"reads,omitempty"`
}

// Table is the static lineage of one table, derived from its bound plan.
type Table struct {
	// Schema is the pipeline that writes the table.
	Schema string `json:"schema"`
	Name   string `json:"name"`
	// Kind is how the table is maintained, as the catalog names it.
	Kind string `json:"kind,omitempty"`
	// Location is where the table is stored.
	Location string `json:"location,omitempty"`
	// DefinitionFingerprint is the table's definition fingerprint. Snapshots are
	// keyed by it, so a definition change writes a new file and leaves the
	// old one readable.
	DefinitionFingerprint string `json:"definition_fingerprint,omitempty"`
	// Inputs are the tables and sources the table reads, sorted.
	Inputs []Ref `json:"inputs,omitempty"`
	// Columns are the table's output columns, in storage order.
	Columns []Column `json:"columns"`
	// Nodes are the operators of the bound plan, with the edges between
	// them.
	Nodes []Node `json:"nodes,omitempty"`
}

// Ref returns the table's own reference.
func (table *Table) Ref() Ref { return TableRef(table.Schema, table.Name) }

// Column returns the named column, or nil.
func (table *Table) Column(name string) *Column {
	for index := range table.Columns {
		if table.Columns[index].Name == name {
			return &table.Columns[index]
		}
	}
	return nil
}
