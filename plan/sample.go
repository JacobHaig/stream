package plan

import (
	"context"

	"github.com/uhstray-io/stream/internal/dataflow"
)

// Span says where a run of changes in a sampled batch came from: the changes
// at positions Start (included) to End (excluded) were read from Name.
type Span = dataflow.Span

// SampleResult is what SampleRead read.
type SampleResult = dataflow.SampleResult

// SampleSource is an optional interface of a Source that can read a small
// prefix of its data without reading all of it. A data preview uses it so
// that looking at a draft pipeline costs the preview's budget and no more;
// a Source that does not implement it is read from the beginning in the
// ordinary way and the preview keeps the first rows, which costs a whole
// read.
//
// SampleRead must not disturb a running pipeline: it reads with its own
// state, never through the source's own offsets or caches, and it writes
// nothing. It starts at the beginning of the source every time, so two
// calls over unchanged data return the same rows.
type SampleSource = dataflow.SampleSource

// ReadSample reads a bounded prefix of src: through SampleRead when src
// implements SampleSource, and otherwise with one ordinary read from the
// beginning, kept to maxRows. The ordinary read costs whatever the source's
// own per-epoch limits allow, so give the context a deadline.
func ReadSample(ctx context.Context, src Source, maxRows int, maxBytes int64) (SampleResult, error) {
	if sampler, ok := src.(SampleSource); ok {
		return sampler.SampleRead(ctx, maxRows, maxBytes)
	}
	upto, err := src.Latest(ctx, nil)
	if err != nil {
		return SampleResult{}, err
	}
	batch, err := src.Read(ctx, nil, upto)
	if err != nil {
		return SampleResult{}, err
	}
	result := SampleResult{Batch: batch}
	if len(batch.Rows) > maxRows {
		result.Batch.Rows, result.Truncated = batch.Rows[:maxRows], true
	}
	return result, nil
}
