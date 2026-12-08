package sqlproject

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/uhstray-io/stream/internal/dataflow"
	"github.com/uhstray-io/stream/storage"
	"github.com/uhstray-io/stream/table"
	"github.com/uhstray-io/stream/zset"
)

// appendOnlyFeed is the change feed of a streaming table of another
// pipeline, read by name. It tells the planner that it is append-only, so
// that a streaming table may read it with STREAM(t). If the upstream table
// retracts rows after all (its definition was edited and it was recomputed
// by difference, or it was rebuilt), Read fails with errRetracted, which
// says what to do. The other methods (schema, location) are the embedded
// table.RowsSource's, so the engine sees a table feed.
type appendOnlyFeed struct {
	*table.RowsSource
	table, pipeline, location string
	reader                    string         // the pipeline that reads it
	opener                    storage.Opener // nil: the context's or the default
}

// AppendOnly implements plan.AppendOnlySource.
func (f *appendOnlyFeed) AppendOnly() bool { return true }

// Read returns the changes in (from, to], or errRetracted if they remove
// rows.
func (f *appendOnlyFeed) Read(ctx context.Context, from, to []byte) (dataflow.RowBatch, error) {
	b, err := f.RowsSource.Read(ctx, from, to)
	if err != nil || !zset.HasRetractions(b.Rows) {
		return b, err
	}
	return dataflow.RowBatch{}, f.retracted(ctx, from, to)
}

// errRetracted is the error of a STREAM() read of a table that retracted
// rows. It matches dataflow.ErrNotAppendOnly, so the engine fails the
// pipeline at once instead of retrying.
type errRetracted struct{ msg string }

func (e *errRetracted) Error() string { return e.msg }
func (e *errRetracted) Unwrap() error { return dataflow.ErrNotAppendOnly }

// retracted builds the error, naming the table versions (and the upstream
// updates that wrote them) that removed rows.
func (f *appendOnlyFeed) retracted(ctx context.Context, from, to []byte) error {
	lo, hi := feedVersion(from), feedVersion(to)
	var updates []string
	if f.opener != nil {
		ctx = storage.WithOpener(ctx, f.opener)
	}
	if commits, err := table.Log(ctx, f.location); err == nil {
		for _, c := range commits {
			if c.Version <= lo || (hi > 0 && c.Version > hi) || !c.DataChange {
				continue
			}
			u := fmt.Sprintf("version %d", c.Version)
			if c.Writer != nil && c.Epoch > 0 {
				u += fmt.Sprintf(" (%s update %d)", c.Writer.Pipeline, c.Epoch)
			}
			updates = append(updates, u)
		}
	}
	where := "a recent update"
	if len(updates) > 0 {
		where = strings.Join(updates, ", ")
	}
	return &errRetracted{msg: fmt.Sprintf(
		"STREAM(%[1]s) cannot read updates or deletes: pipeline %[2]s removed rows from %[1]s in %[3]s, "+
			"most likely a recompute after its definition was edited. Fix: read %[1]s without STREAM, in a "+
			"materialized view, which applies updates and deletes; or give pipeline %[4]s a full refresh "+
			"(the dashboard, POST /api/pipelines/%[4]s/full-refresh, or stream run --full-refresh %[4]s). "+
			"(In Go, ReadTableFeed(%[5]q, %[6]q) reads the change feed with its deletes.)",
		f.table, f.pipeline, where, f.reader, f.Name(), f.location)}
}

// feedVersion returns the table version of a table feed offset (JSON with a
// "version" field), or 0.
func feedVersion(off []byte) int64 {
	var o struct {
		Version int64 `json:"version"`
	}
	if len(off) == 0 || json.Unmarshal(off, &o) != nil {
		return 0
	}
	return o.Version
}
