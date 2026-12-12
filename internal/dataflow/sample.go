package dataflow

import "context"

// Span says where a run of changes in a sampled batch came from: the changes
// at positions Start (included) to End (excluded) were read from Name.
type Span struct {
	// Name is the file the changes were read from, empty when the source
	// cannot say.
	Name string `json:"name,omitempty"`
	// Start and End are positions in the batch SampleRead returned.
	Start int `json:"from"`
	End   int `json:"to"`
	// FirstLine is the 1-based line of the change at Start inside Name, 0
	// when the source cannot say. The next change is on the next line.
	FirstLine int64 `json:"first_line,omitempty"`
	// LinesExact is false when a record between Start and End was skipped,
	// which makes the later line numbers of this span a lower bound.
	LinesExact bool `json:"lines_exact,omitempty"`
}

// SampleResult is what SampleRead read.
type SampleResult struct {
	// Batch holds the changes and the schema they are read against.
	Batch RowBatch
	// Spans, when the source can say, name where the changes came from.
	// They are in order and cover the batch.
	Spans []Span
	// Files and Bytes are what the read cost.
	Files int
	Bytes int64
	// Truncated says the source had more data than the budget allowed, so
	// the batch is a prefix of what a real epoch would read.
	Truncated bool
}

// SampleSource is an optional interface of a source that can read a small
// prefix of its data without reading all of it, for a data preview. See
// plan.SampleSource, which is this interface under its public name.
type SampleSource interface {
	SampleRead(ctx context.Context, maxRows int, maxBytes int64) (SampleResult, error)
}
