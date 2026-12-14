// Package inspect looks at the data a pipeline moves, so that the person
// building it can see what every step does to the rows.
//
// It answers two questions.
//
// Before anything is written, Preview runs a draft pipeline over a bounded
// prefix of its real sources and reports, for every node, the rows that went
// in, the rows that came out, which input row became which output row, the
// rows a filter or an expectation dropped and why, the columns each step
// added or changed, and a profile of every output column. Nothing is
// committed to a table, no checkpoint is written, and the sample is chosen
// by position, so the same input always gives the same report.
//
// While a pipeline runs, the engine's taps (engine.Taps) sample the same
// shapes out of each epoch, and the dashboard streams them.
//
// Sampling is deterministic: Pick chooses the positions, and the positions
// depend only on how many changes a batch holds and how many are wanted. It
// never looks at the clock, a random source or the number of cores, so a
// pipeline that is output-identical across runs is also sample-identical.
package inspect

import (
	"encoding/json"

	"github.com/uhstray-io/stream/internal/dataflow"
	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/zset"
)

// Column is one column of a sampled relation.
type Column struct {
	Name string `json:"name"`
	// Type is the column kind: null, bool, int, float, string, bytes,
	// timestamp or date.
	Type string `json:"type"`
	// Nullable says the column may hold NULL. Inferred columns always may,
	// so it says little on its own; the profile's null count is the honest
	// answer.
	Nullable bool `json:"nullable"`
}

// Columns describes a schema. A nil schema has no columns.
func Columns(schema *row.Schema) []Column {
	if schema == nil {
		return []Column{}
	}
	out := make([]Column, schema.Len())
	for position := range schema.Len() {
		column := schema.Column(position)
		out[position] = Column{Name: column.Name, Type: column.Kind.String(), Nullable: column.Nullable}
	}
	return out
}

// Origin is where a sampled row came from: the source that read it and, when
// the source can say, the file and the line inside it.
type Origin struct {
	Source string `json:"source"`
	File   string `json:"file,omitempty"`
	// Line is the 1-based line of the row in File, 0 when the source
	// cannot say.
	Line int64 `json:"line,omitempty"`
}

// Row is one sampled change: the values of the row, its Z-set weight, and
// its position in the batch it was taken from.
type Row struct {
	// Position is the row's place in the whole batch, so the panel can
	// show "row 1204 of 50000" rather than "row 7 of 10".
	Position int `json:"at"`
	// Weight is the Z-set weight: 1 for an added row, -1 for a retracted
	// one, and larger values for repeated rows.
	Weight int64 `json:"weight"`
	// Values holds one JSON value per column of the sample's schema.
	Values []json.RawMessage `json:"values"`
	// Origin is where the row came from, when it is known.
	Origin *Origin `json:"origin,omitempty"`
}

// Sample is a bounded, deterministic selection of the changes of one batch.
type Sample struct {
	Columns []Column `json:"columns"`
	Rows    []Row    `json:"rows"`
	// Total is how many changes the batch held and Shown how many of them
	// Rows holds. A sample with Shown < Total was spread over the batch by
	// Pick, not cut off at the front.
	Total int `json:"total"`
	Shown int `json:"shown"`
}

// Pick returns the positions of at most limit changes of a batch of total,
// evenly spread and always starting at 0. The result depends only on total
// and limit: no clock, no random source, and no dependence on how many
// goroutines built the batch. So two runs that produce the same batch
// always sample the same rows.
func Pick(total, limit int) []int {
	if total <= 0 || limit <= 0 {
		return nil
	}
	if total <= limit {
		out := make([]int, total)
		for index := range out {
			out[index] = index
		}
		return out
	}
	out := make([]int, limit)
	for index := range out {
		out[index] = index * total / limit
	}
	return out
}

// Values encodes one row against a schema as JSON values, one per column. A
// row that is shorter than the schema (trailing NULLs are not stored) gives
// nulls for the missing columns; a row that is wider than the schema (a live
// star gained a column this epoch) keeps its extra values, so nothing a step
// produced is hidden.
func Values(schema *row.Schema, value row.Row) []json.RawMessage {
	width := value.Len()
	if schema != nil && schema.Len() > width {
		width = schema.Len()
	}
	out := make([]json.RawMessage, width)
	for position := range width {
		out[position] = json.RawMessage(value.Get(position).AppendJSON(nil))
	}
	return out
}

// Locator names where the change at a position of a batch came from. A nil
// Locator, or one that returns nil, leaves a sampled row without an origin.
type Locator func(position int) *Origin

// SampleBatch returns at most limit changes of batch, chosen by Pick. locate
// may be nil.
func SampleBatch(batch dataflow.RowBatch, limit int, locate Locator) Sample {
	return SampleRows(batch.Schema, batch.Rows, limit, locate)
}

// SampleRows is SampleBatch for a batch and its schema given apart.
func SampleRows(schema *row.Schema, rows zset.Batch[row.Row], limit int, locate Locator) Sample {
	picked := Pick(len(rows), limit)
	sample := Sample{Columns: Columns(schema), Rows: make([]Row, 0, len(picked)), Total: len(rows)}
	for _, position := range picked {
		change := rows[position]
		sampled := Row{Position: position, Weight: change.Weight, Values: Values(schema, change.Row)}
		if locate != nil {
			sampled.Origin = locate(position)
		}
		sample.Rows = append(sample.Rows, sampled)
	}
	sample.Shown = len(sample.Rows)
	return sample
}

// RowsOf unwraps the changes of a boxed batch, as the graph passes them
// between nodes. A value that is not a row batch gives no rows.
func RowsOf(boxed any) (*row.Schema, zset.Batch[row.Row]) {
	batch, ok := boxed.(dataflow.RowBatch)
	if !ok {
		return nil, nil
	}
	return batch.Schema, batch.Rows
}
