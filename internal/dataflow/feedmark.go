package dataflow

import (
	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/zset"
)

// Watermarks from another pipeline.
//
// A streaming table that declares a watermark records it in each commit
// (table.Commit.Watermark). A pipeline that reads the table's change feed
// gets the watermark with each batch, and its source node keeps it as the
// watermark of that table in its own graph: the operators downstream drop
// state with it as they do with a watermark of their own pipeline
// (ADR-0041).
//
// The feed carries two sets of watermarks, by column. Judged are those the
// reader had applied when the batch began: every change of the batch
// should be at or above them, as the writing pipeline dropped the rows
// below as late. Next are those that hold once the batch is read. Both
// come from the feed's offsets, so a replay of the same range sees the
// same watermarks, and a restart needs no state of its own.

// FeedWatermarks are the watermarks a change feed gives with one batch, by
// column, in microseconds since the Unix epoch. See RowBatch.Watermarks.
type FeedWatermarks struct {
	Judged map[string]int64
	Next   map[string]int64
}

// DeclaredWatermark names the watermark that a streaming table of another
// pipeline declares: WATERMARK FOR Column on Table, in Pipeline. The
// change feed of such a table says it has one (plan.WatermarkedSource).
type DeclaredWatermark struct {
	Pipeline string
	Table    string
	Column   string
}

// feedMark is the watermark a source node keeps from its batches.
type feedMark struct {
	column   string
	position int // of the column in the source's rows
	mark     *Watermark
}

// WithWatermark makes the source keep mark from the watermarks its batches
// carry for column, whose values are at position in its rows. A change of
// a batch whose column is below the watermark the batch was judged against,
// or NULL, is late: the node drops it and counts it (LateRows), as the
// watermark node of the writing pipeline would have. That happens only
// when the writer stopped keeping the watermark the reader's state was cut
// to, for example after it dropped the declaration. The watermark itself
// moves once the batch is read. It returns the node.
func (source *RowSourceNode) WithWatermark(column string, position int, mark *Watermark) *RowSourceNode {
	source.upstream = &feedMark{column: column, position: position, mark: mark}
	return source
}

// LateRows implements LateCounter: the rows with a positive weight that
// the last Step dropped as late.
func (source *RowSourceNode) LateRows() int64 { return source.late }

// pass returns the changes of batch that are not late, adds the late ones
// with a positive weight to late, and moves the watermark.
func (feed *feedMark) pass(batch RowBatch, late *int64) RowBatch {
	marks := batch.Watermarks
	if marks == nil {
		return batch
	}
	if limit, judged := marks.Judged[feed.column]; judged {
		batch = feed.drop(batch, limit, late)
	}
	if next, known := marks.Next[feed.column]; known {
		if current, set := feed.mark.Load(); !set || next > current {
			feed.mark.store(next, true)
		}
	}
	return batch
}

// drop removes the changes below limit, or with no time.
func (feed *feedMark) drop(batch RowBatch, limit int64, late *int64) RowBatch {
	isLate := func(change zset.Change[row.Row]) bool {
		if feed.position >= change.Row.Len() {
			return true
		}
		value := change.Row.Get(feed.position)
		switch value.Kind() {
		case row.KindTimestamp:
			return value.Micros() < limit
		case row.KindDate:
			return value.Time().UnixMicro() < limit
		}
		return true
	}
	first := -1
	for index, change := range batch.Rows {
		if isLate(change) {
			first = index
			break
		}
	}
	if first < 0 {
		return batch
	}
	kept := RowBatch{Schema: batch.Schema, Rows: make(zset.Batch[row.Row], 0, len(batch.Rows)-1), Watermarks: batch.Watermarks}
	if batch.Origins != nil {
		kept.Origins = make([]Origin, 0, len(batch.Origins)-1)
	}
	for index, change := range batch.Rows {
		if index >= first && isLate(change) {
			if change.Weight > 0 {
				*late += change.Weight
			}
			continue
		}
		kept.Rows = append(kept.Rows, change)
		if batch.Origins != nil {
			kept.Origins = append(kept.Origins, batch.Origins[index])
		}
	}
	return kept
}
