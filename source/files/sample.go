package files

import (
	"bytes"
	"context"

	"github.com/uhstray-io/stream/internal/dataflow"
	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/zset"
)

// maxSampleFiles is how many files one SampleRead reads at most, whatever
// the row budget allows. Reading file by file is what lets the sample say
// which file a row came from, and a preview that walked a thousand small
// files would stop being a preview.
const maxSampleFiles = 32

// SampleRead implements plan.SampleSource. It reads the first files of the
// source, in key order, until it has maxRows changes, maxBytes of files or
// maxSampleFiles files, whichever comes first.
//
// It reads with a fresh copy of the source, so the offsets, the pinned
// schema and the decode cache of a running pipeline are untouched, and it
// starts from the beginning every time, so the same files always give the
// same rows. It takes one file per step, which costs one extra listing per
// file and in return says which file, and which line in it, each row came
// from.
func (src *RowsSource) SampleRead(ctx context.Context, maxRows int, maxBytes int64) (dataflow.SampleResult, error) {
	var result dataflow.SampleResult
	if maxRows <= 0 {
		return result, nil
	}
	// The preview has its own spans. Its private reads must never emit
	// coordinates to an ingestion sharing the context.
	if captureOrigins(ctx) {
		ctx = context.WithValue(ctx, originsKey{}, nil)
	}
	settings := src.cfg
	settings.maxFiles, settings.maxBytes = 1, 0
	clone := &RowsSource{name: src.name, url: src.url, format: src.format, cfg: settings}
	var rows zset.Batch[row.Row]
	var schema *row.Schema
	var from []byte
	for len(rows) < maxRows && result.Files < maxSampleFiles && (maxBytes <= 0 || result.Bytes < maxBytes) {
		upto, err := clone.Latest(ctx, from)
		if err != nil {
			return result, err
		}
		if len(upto) == 0 || bytes.Equal(upto, from) {
			break
		}
		batch, err := clone.Read(ctx, from, upto)
		if err != nil {
			return result, err
		}
		if batch.Schema != nil {
			schema = batch.Schema
		}
		entry, named := oneFile(from, upto, clone.errorf)
		span := dataflow.Span{Name: entry.Key, Start: len(rows), End: len(rows) + len(batch.Rows),
			FirstLine: clone.firstLine(), LinesExact: clone.skips.stats().Epoch == 0}
		if !named {
			span.Name, span.FirstLine, span.LinesExact = "", 0, false
		}
		result.Spans = append(result.Spans, span)
		result.Bytes += entry.Size
		result.Files++
		// A preview may outlive the file. Never append the unused tail,
		// even temporarily, or the backing slice would still hold it.
		if remaining := maxRows - len(rows); len(batch.Rows) > remaining {
			batch.Rows = batch.Rows[:remaining]
			result.Truncated = true
			result.Spans = clipSpans(result.Spans, maxRows)
		}
		rows = append(rows, batch.Rows...)
		from = upto
	}
	if src.SharesRows() {
		for index := range rows {
			rows[index].Row = rows[index].Row.Clone()
		}
	}
	// One more file waiting means the preview saw a prefix, not everything.
	if !result.Truncated {
		if upto, err := clone.Latest(ctx, from); err == nil && len(upto) > 0 && !bytes.Equal(upto, from) {
			result.Truncated = true
		}
	}
	if schema == nil {
		if initial, err := clone.Schema(ctx); err == nil {
			schema = initial
		}
	}
	result.Batch = dataflow.RowBatch{Schema: schema, Rows: rows}
	return result, nil
}

// firstLine is the line the first row of a file is on: a JSON Lines file
// holds one record per line from line 1, and a CSV file spends line 1 on its
// header. A format this package does not know about gets 0, which means
// "cannot say".
func (src *RowsSource) firstLine() int64 {
	switch src.format.Name {
	case "json":
		return 1
	case "csv":
		return 2
	}
	return 0
}

// oneFile returns the single file an offset step read. named is false when
// the offsets do not name their files (the watermark covers them), in which
// case the sample cannot say where its rows came from.
func oneFile(from, upto []byte, errorf func(string, ...any) error) (entry fileEntry, named bool) {
	start, err := decodeRowsOffset(from)
	if err != nil {
		return entry, false
	}
	end, err := decodeRowsOffset(upto)
	if err != nil {
		return entry, false
	}
	read, known, err := epochFiles(start.readState, end.readState, errorf)
	if err != nil || !known || len(read) != 1 {
		return entry, false
	}
	return read[0], true
}

// clipSpans cuts the spans to the first limit changes.
func clipSpans(spans []dataflow.Span, limit int) []dataflow.Span {
	out := spans[:0]
	for _, span := range spans {
		if span.Start >= limit {
			break
		}
		span.End = min(span.End, limit)
		out = append(out, span)
	}
	return out
}
