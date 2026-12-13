package inspect

import (
	"encoding/json"
	"time"

	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/zset"
)

// The one rows response.
//
// A panel shows rows from four places: a preview of a draft, a live tap on a
// running pipeline, a remembered epoch of an earlier run, and the committed
// contents of a table. They are four different mechanisms, and if each had
// its own response the panel would fork into four panels. So they all fill
// the Rows below, and every response says which of the four it is and what
// it cost to get.
//
// Three parts of it are not optional.
//
//   - Weights. A node's output for an epoch is a set of changes, not a
//     snapshot. A row with weight -1 is a row being taken away. A panel that
//     draws changes as plain rows lies the first time something is retracted,
//     so the weight travels beside every row.
//   - WroteAnything. The user is told, on every panel, whether looking cost
//     them anything. Looking never writes today, so it is always false, and
//     it is sent anyway: the day a source of rows does write, the panel
//     already says so.
//   - Truncated with Of. An aggregate over a sample is a sample aggregate.
//     A count from a hundredth of the data, shown without the label, is a
//     lie the product cannot afford, so the sample size and the total always
//     travel together.

// Source says where a rows response came from.
type Source string

// The four sources of rows.
const (
	// FromPreview is a draft run over a bounded prefix of its real sources.
	// Nothing was written.
	FromPreview Source = "preview"
	// FromTap is an epoch of a pipeline that is running now.
	FromTap Source = "tap"
	// FromRecorded is an epoch a watched pipeline remembers.
	FromRecorded Source = "recorded"
	// FromCommitted is the stored contents of a table.
	FromCommitted Source = "committed"
)

// Side says which rows of a node a response holds.
type Side string

// The sides of a node.
const (
	// SideOut is the changes the node wrote, the default.
	SideOut Side = "out"
	// SideIn is the changes the node read, which are the output of its
	// first input.
	SideIn Side = "in"
	// SideDropped is the input changes that did not reach the output.
	SideDropped Side = "dropped"
)

// Provenance is everything the panel's header says, so that the header is
// never inferred from the rows.
type Provenance struct {
	// Run is the update the rows came from and Epoch the epoch inside it,
	// both empty for a preview and for a committed read.
	Run   string `json:"run,omitempty"`
	Epoch uint64 `json:"epoch,omitempty"`
	// Version is the table version a committed read saw.
	Version int64 `json:"version,omitempty"`
	// Sampled is how many changes the response holds and Total how many
	// the node produced. Truncated says Sampled is fewer than Total, so
	// every count below the sample is over a part of the data.
	Sampled   int  `json:"sampled"`
	Total     int  `json:"of"`
	Truncated bool `json:"truncated"`
	// FilesRead and BytesRead are what reading cost, 0 when nothing was
	// read or the source cannot say.
	FilesRead int   `json:"files_read,omitempty"`
	BytesRead int64 `json:"bytes_read,omitempty"`
	// WroteAnything says whether getting these rows wrote to a table, a
	// checkpoint or a sink. Looking never writes, so it is false.
	WroteAnything bool `json:"wrote_anything"`
	// ComputedAt is when the rows were produced, not when they were asked
	// for: a remembered epoch keeps the time it ran.
	ComputedAt time.Time `json:"computed_at"`
	// TookMS is how long producing them took, for a preview.
	TookMS int64 `json:"took_ms,omitempty"`
}

// DroppedRow is one input change that did not reach the output, with the
// reason when the step can give one.
type DroppedRow struct {
	// Row holds the input values, one per column of the response's schema.
	Row []json.RawMessage `json:"row"`
	// Weight is the dropped change's Z-set weight and Position its place
	// in the input batch.
	Weight   int64 `json:"weight"`
	Position int   `json:"at"`
	// Rule names what dropped the row: an expectation's name, or the kind
	// of step when no rule has a name.
	Rule string `json:"by"`
	// Why is the condition the row failed, evaluated against it where the
	// step can say: "amount(-20) > 0 -> false".
	Why    string  `json:"why,omitempty"`
	Origin *Origin `json:"origin,omitempty"`
}

// Rows is the one response shape, filled by all four sources.
type Rows struct {
	// Node names the node these rows belong to. It is the id the caller
	// asked for, so that a caller holding a document id gets its own id
	// back; the inspector does not invent node ids.
	Node string `json:"node,omitempty"`
	// Operator is the plan operator the rows were taken at, absent for a
	// committed table.
	Operator *int `json:"operator,omitempty"`
	// Label and Kind describe the node, for a panel that has only an id.
	Label string `json:"label,omitempty"`
	Kind  string `json:"kind,omitempty"`
	// Table is the committed table, for FromCommitted.
	Table string `json:"table,omitempty"`
	// Side says whether these are the rows going in or coming out.
	Side       Side       `json:"side,omitempty"`
	Source     Source     `json:"source"`
	Provenance Provenance `json:"provenance"`
	// Schema describes the columns the values are read against.
	Schema []Column `json:"schema"`
	// Rows holds the values, one list per change, and Weights the Z-set
	// weight of each: +1 added, -1 removed. The two are the same length.
	Rows    [][]json.RawMessage `json:"rows"`
	Weights []int64             `json:"weights"`
	// Positions holds each change's place in the whole batch, so a panel
	// can say "row 1204 of 50000" rather than "row 7 of 10".
	Positions []int `json:"at,omitempty"`
	// Origins says where each row came from, where the source can say. It
	// is empty, or as long as Rows.
	Origins []*Origin `json:"origins,omitempty"`
	// Dropped holds the input changes this step kept out, bounded.
	Dropped []DroppedRow `json:"dropped,omitempty"`
	// Note is a plain sentence the panel shows above the rows, such as why
	// there are none.
	Note string `json:"note,omitempty"`
}

// RowsFromSample turns a sample into the one response shape. It fills the
// provenance's sample counts from the sample itself, so a truncated sample
// can never be served as a whole batch.
func RowsFromSample(sample Sample, source Source, provenance Provenance) Rows {
	provenance.Sampled, provenance.Total = sample.Shown, sample.Total
	provenance.Truncated = sample.Shown < sample.Total
	out := Rows{Source: source, Provenance: provenance, Schema: sample.Columns,
		Rows: make([][]json.RawMessage, 0, len(sample.Rows)), Weights: make([]int64, 0, len(sample.Rows)),
		Positions: make([]int, 0, len(sample.Rows))}
	if out.Schema == nil {
		out.Schema = []Column{}
	}
	located := false
	for _, sampled := range sample.Rows {
		out.Rows = append(out.Rows, sampled.Values)
		out.Weights = append(out.Weights, sampled.Weight)
		out.Positions = append(out.Positions, sampled.Position)
		out.Origins = append(out.Origins, sampled.Origin)
		located = located || sampled.Origin != nil
	}
	if !located {
		out.Origins = nil
	}
	return out
}

// RowsFromBatch samples a batch and returns the one response shape.
func RowsFromBatch(schema *row.Schema, rows zset.Batch[row.Row], limit int, locate Locator,
	source Source, provenance Provenance) Rows {
	return RowsFromSample(SampleRows(schema, rows, limit, locate), source, provenance)
}

// DroppedRows turns the dropped side of a step into the response's dropped
// rows. Each one names what dropped it and, where the step knows the
// condition, how it read against that row.
func DroppedRows(pairs []PairRow, fallback string) []DroppedRow {
	out := make([]DroppedRow, 0, len(pairs))
	for _, pair := range pairs {
		dropped := DroppedRow{Row: pair.Input, Weight: pair.Weight, Position: pair.Position, Rule: fallback, Origin: pair.Origin}
		if pair.Drop != nil {
			if pair.Drop.Expectation != "" {
				dropped.Rule = pair.Drop.Expectation
			} else if pair.Drop.Reason != "other" {
				dropped.Rule = pair.Drop.Reason
			}
			dropped.Why = pair.Drop.Text
		}
		out = append(out, dropped)
	}
	return out
}

// ProfileSet is what the Profile tab shows: one profile per output column,
// over the rows the response's provenance describes.
type ProfileSet struct {
	Node       string     `json:"node,omitempty"`
	Operator   *int       `json:"operator,omitempty"`
	Label      string     `json:"label,omitempty"`
	Source     Source     `json:"source"`
	Provenance Provenance `json:"provenance"`
	// Profiles describes each column over Provenance.Sampled rows, which is
	// fewer than Provenance.Total when the node produced more than the budget.
	Profiles []Profile `json:"profiles"`
	Note     string    `json:"note,omitempty"`
}

// Comparison is what the Compare tab shows: the rows that went into one node
// beside the rows that came out, with the dropped ones named.
type Comparison struct {
	Node       string     `json:"node,omitempty"`
	Operator   *int       `json:"operator,omitempty"`
	Label      string     `json:"label,omitempty"`
	Kind       string     `json:"kind,omitempty"`
	Source     Source     `json:"source"`
	Provenance Provenance `json:"provenance"`
	// Align says how the two sides line up: row for row, a kept subset, or
	// not at all (a join or an aggregate).
	Align Align `json:"align"`
	// RowsIn and RowsOut are the whole batches' sizes, not the samples'.
	RowsIn  int `json:"rows_in"`
	RowsOut int `json:"rows_out"`
	// Dropped is how many input changes did not reach the output.
	Dropped int `json:"dropped"`
	// Input and Output hold the two samples, in the one response shape.
	Input  Rows `json:"in"`
	Output Rows `json:"out"`
	// Columns compares the output schema with the input schema.
	Columns []ColumnDiff `json:"columns"`
	// Pairs is the side-by-side sample: each input change with the output
	// change it became, filled when the two sides align.
	Pairs []PairRow `json:"pairs,omitempty"`
	Note  string    `json:"note,omitempty"`
}
