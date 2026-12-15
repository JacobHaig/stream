package lineage

import (
	"slices"
	"strings"
)

// Graph is the lineage of a set of tables, with the links that join one
// pipeline's sources to another pipeline's tables.
//
// A table's own edges reach one hop: to the tables and sources it reads.
// The graph walks those hops, so Trace follows a column all the way to the
// sources, across pipelines.
type Graph struct {
	// Tables are the tables, sorted by schema and name.
	Tables []Table `json:"tables"`
	// Links map a source's name to the table it really reads, for a source
	// that points at another pipeline's stored table. Without a link such
	// a source is a boundary: lineage stops there.
	Links map[string]Ref `json:"links,omitempty"`
}

// Add puts a table in the graph, replacing one of the same name.
func (graph *Graph) Add(table Table) {
	for index := range graph.Tables {
		if graph.Tables[index].Schema == table.Schema && graph.Tables[index].Name == table.Name {
			graph.Tables[index] = table
			return
		}
	}
	graph.Tables = append(graph.Tables, table)
	graph.sort()
}

// Link records that the named source reads the given table, so that a
// column traced through it reaches that table's own inputs.
func (graph *Graph) Link(sourceName string, reads Ref) {
	if graph.Links == nil {
		graph.Links = map[string]Ref{}
	}
	graph.Links[sourceName] = reads
}

func (graph *Graph) sort() {
	slices.SortFunc(graph.Tables, func(left, right Table) int {
		if order := strings.Compare(left.Schema, right.Schema); order != 0 {
			return order
		}
		return strings.Compare(left.Name, right.Name)
	})
}

// Table returns the named table, or nil.
func (graph *Graph) Table(ref Ref) *Table {
	if ref.Kind == KindSource {
		return nil
	}
	for index := range graph.Tables {
		table := &graph.Tables[index]
		if table.Name != ref.Name {
			continue
		}
		if ref.Schema == "" || table.Schema == ref.Schema {
			return table
		}
	}
	return nil
}

// resolve follows a link from a source to the table it reads. It returns
// the reference unchanged when there is no link.
func (graph *Graph) resolve(ref Ref) Ref {
	if ref.Kind != KindSource {
		return ref
	}
	if reads, linked := graph.Links[ref.Name]; linked {
		return reads
	}
	return ref
}

// Step is one hop of a trace: a column, and how the column it was reached
// from depends on it.
type Step struct {
	ColumnRef
	Derivation Derivation `json:"derivation"`
	// Expression is the text that computed the column below this one,
	// when the plan had one.
	Expression string `json:"expression,omitempty"`
	// Depth is how many tables were walked to get here; 0 is a direct
	// input of the traced column's own table.
	Depth int `json:"depth"`
	// Origin, for a column of a table in the graph, says what fills it
	// when it has no input column of its own.
	Origin Origin `json:"origin,omitempty"`
	// Terminal is set when the walk stops here: a source column, or a
	// column of a table the graph does not hold.
	Terminal bool `json:"terminal,omitempty"`
}

// Trace follows one column back through every table in the graph, to the
// source columns that feed it.
//
// Every step is reported, so a caller can show the whole chain; the steps
// with Terminal set are the source columns. The result is sorted and holds
// each step once, so two runs over the same graph give the same answer.
func (graph *Graph) Trace(ref Ref, column string) []Step {
	var steps []Step
	seen := map[string]bool{}
	var walk func(from Ref, name string, depth int)
	walk = func(from Ref, name string, depth int) {
		table := graph.Table(from)
		if table == nil {
			return
		}
		source := table.Column(name)
		if source == nil {
			return
		}
		for _, edge := range source.Edges {
			next := graph.resolve(edge.From)
			step := Step{ColumnRef: ColumnRef{Ref: next, Column: edge.Column},
				Derivation: edge.Derivation, Expression: edge.Expression, Depth: depth}
			upstream := graph.Table(next)
			if upstream != nil {
				if upstreamColumn := upstream.Column(edge.Column); upstreamColumn != nil {
					step.Origin = upstreamColumn.Origin
				}
			}
			step.Terminal = upstream == nil || upstream.Column(edge.Column) == nil
			key := step.ColumnRef.String() + "|" + step.Derivation.String() + "|" + step.Expression
			if !seen[key] {
				seen[key] = true
				steps = append(steps, step)
			}
			if !step.Terminal {
				walk(next, edge.Column, depth+1)
			}
		}
	}
	walk(graph.resolve(ref), column, 0)
	sortSteps(steps)
	return steps
}

// Sources returns the source columns a column rests on: the end of every
// chain Trace walks, each with the derivation of the whole chain rather
// than of its last hop. A chain with one indirect hop is indirect however
// it continues, because a column that only chose which rows are here does
// not become part of a value further down.
func (graph *Graph) Sources(ref Ref, column string) []Step {
	var out []Step
	seen := map[string]bool{}
	var walk func(from Ref, name string, carried Derivation, depth int)
	walk = func(from Ref, name string, carried Derivation, depth int) {
		table := graph.Table(from)
		if table == nil {
			return
		}
		source := table.Column(name)
		if source == nil {
			return
		}
		for _, edge := range source.Edges {
			next := graph.resolve(edge.From)
			how := Combine(carried, edge.Derivation)
			upstream := graph.Table(next)
			if upstream != nil && upstream.Column(edge.Column) != nil {
				walk(next, edge.Column, how, depth+1)
				continue
			}
			step := Step{ColumnRef: ColumnRef{Ref: next, Column: edge.Column},
				Derivation: how, Expression: edge.Expression, Depth: depth, Terminal: true}
			if upstream != nil {
				if upstreamColumn := upstream.Column(edge.Column); upstreamColumn != nil {
					step.Origin = upstreamColumn.Origin
				}
			}
			key := step.ColumnRef.String() + "|" + how.String()
			if !seen[key] {
				seen[key] = true
				out = append(out, step)
			}
		}
	}
	walk(graph.resolve(ref), column, 0, 0)
	sortSteps(out)
	return out
}

// namesOf returns a table's own reference and every source name that
// stands for it, which is how one table is reached under both.
func (graph *Graph) namesOf(ref Ref) []Ref {
	names := []Ref{ref}
	for sourceName, reads := range graph.Links {
		if reads == ref {
			names = append(names, SourceRef(sourceName))
		}
	}
	return names
}

// Impact returns every column in the graph that depends on the given
// column, directly or through other tables. It is the question to ask
// before changing a column.
func (graph *Graph) Impact(ref Ref, column string) []ColumnRef {
	target := graph.resolve(ref)
	if found := graph.Table(target); found != nil {
		target = found.Ref() // a reference without a schema names one table
	}
	var out []ColumnRef
	seen := map[string]bool{}
	queue := []ColumnRef{{Ref: target, Column: column}}
	for len(queue) > 0 {
		asked := queue[0]
		queue = queue[1:]
		// Another pipeline reads this table under a source name, so the
		// column is reached under both. This is what carries impact
		// across a pipeline boundary.
		from := graph.namesOf(asked.Ref)
		for index := range graph.Tables {
			table := &graph.Tables[index]
			for _, candidate := range table.Columns {
				if !dependsOn(candidate, from, asked.Column) {
					continue
				}
				next := ColumnRef{Ref: table.Ref(), Column: candidate.Name}
				if seen[next.String()] {
					continue
				}
				seen[next.String()] = true
				out = append(out, next)
				queue = append(queue, next)
			}
		}
	}
	slices.SortFunc(out, func(left, right ColumnRef) int { return strings.Compare(left.String(), right.String()) })
	return out
}

// dependsOn reports whether the column has an edge to one of the given
// references and the named column.
func dependsOn(column Column, from []Ref, name string) bool {
	for _, edge := range column.Edges {
		if edge.Column != name {
			continue
		}
		if slices.Contains(from, edge.From) {
			return true
		}
	}
	return false
}

func sortSteps(steps []Step) {
	slices.SortFunc(steps, func(left, right Step) int {
		if left.Depth != right.Depth {
			return left.Depth - right.Depth
		}
		if order := left.Ref.compare(right.Ref); order != 0 {
			return order
		}
		if order := strings.Compare(left.Column, right.Column); order != 0 {
			return order
		}
		if left.Derivation != right.Derivation {
			return int(left.Derivation) - int(right.Derivation)
		}
		return strings.Compare(left.Expression, right.Expression)
	})
}

// SortEdges puts edges in the one order every writer uses, so that the same
// plan always gives the same bytes.
func SortEdges(edges []Edge) []Edge {
	slices.SortFunc(edges, func(left, right Edge) int {
		if order := left.From.compare(right.From); order != 0 {
			return order
		}
		if order := strings.Compare(left.Column, right.Column); order != 0 {
			return order
		}
		if left.Derivation != right.Derivation {
			return int(left.Derivation) - int(right.Derivation)
		}
		return strings.Compare(left.Expression, right.Expression)
	})
	return slices.CompactFunc(edges, func(left, right Edge) bool {
		return left.From == right.From && left.Column == right.Column &&
			left.Derivation == right.Derivation && left.Expression == right.Expression
	})
}

// SortRefs puts references in the one order every writer uses.
func SortRefs(refs []Ref) []Ref {
	slices.SortFunc(refs, func(left, right Ref) int { return left.compare(right) })
	return slices.Compact(refs)
}

// TableEdges returns the table-level lineage of a table: the tables and
// sources any of its columns depends on. It is the projection of the
// column lineage onto tables, which is what the catalog's upstream list
// holds.
func (table *Table) TableEdges() []Ref {
	var refs []Ref
	for _, column := range table.Columns {
		for _, edge := range column.Edges {
			refs = append(refs, edge.From)
		}
	}
	return SortRefs(refs)
}
