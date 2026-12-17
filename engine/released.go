package engine

import (
	"context"
	"fmt"

	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/zset"
)

// Rows that a table is told to take out and does not hold.
//
// This is about a quarantine table first. The same can happen to a table that
// holds rows of an earlier definition (see olderrows.go).
//
// A view takes a row back when its group changes. If a rule had held the row
// back, it goes out of the quarantine table. But the row may never have gone
// in: a rule that came with refresh_policy = new_data_only leaves the rows
// the table held then where they are. Taking such a row out of the quarantine
// table would leave fewer than none of it there, and the table could not be
// read any more.
//
// So an epoch takes back only what is there. What it may leave out is at
// most what it took back itself. A weight that is below zero for any other
// reason stays, for the table to report.

// released is how many copies of each row an epoch takes out of a table, as
// its query or its rules say.
type released map[row.Row]int64

func (rows released) add(changes zset.Batch[row.Row]) {
	for _, change := range changes {
		if change.Weight < 0 {
			rows[change.Row] -= change.Weight
		}
	}
}

// priorRows is implemented by table writers that can read what their table
// held before an epoch (see table.Writer.EachBefore).
type priorRows interface {
	EachBefore(ctx context.Context, epoch uint64, schema *row.Schema, visit func(changes zset.Batch[row.Row]) error) error
}

// neverHeld returns how many of the released copies of each row were not in
// the table. each visits the whole change of the epoch, with every
// row in one place. The table is read only if the change takes out more of a
// released row than it adds.
func (rows released) neverHeld(ctx context.Context, name string, writer tableWriter, epoch uint64, schema *row.Schema,
	each func(visit func(zset.Batch[row.Row])) error) (map[row.Row]int64, error) {
	if len(rows) == 0 {
		return nil, nil
	}
	left := map[row.Row]int64{} // what the table holds of each row after the epoch
	if err := each(func(changes zset.Batch[row.Row]) {
		for _, change := range changes {
			if change.Weight < 0 && rows[change.Row] > 0 {
				left[change.Row] = change.Weight
			}
		}
	}); err != nil || len(left) == 0 {
		return nil, err
	}
	reader, ok := writer.(priorRows)
	if !ok {
		return nil, permanent(fmt.Errorf("table %s: its storage cannot read what it held before an epoch, which taking a row back needs", name))
	}
	if err := reader.EachBefore(ctx, epoch, schema, func(changes zset.Batch[row.Row]) error {
		for _, change := range changes {
			if _, wanted := left[change.Row]; wanted {
				left[change.Row] += change.Weight
			}
		}
		return nil
	}); err != nil {
		return nil, fmt.Errorf("read table %s before epoch %d: %w", name, epoch, err)
	}
	absent := map[row.Row]int64{}
	for content, weight := range left {
		if weight < 0 {
			absent[content] = min(-weight, rows[content])
		}
	}
	return absent, nil
}

// without returns changes with absent copies of each row not taken out. It
// returns changes itself if there are none.
func without(changes zset.Batch[row.Row], absent map[row.Row]int64) zset.Batch[row.Row] {
	if len(absent) == 0 {
		return changes
	}
	touched := false
	kept := make(zset.Batch[row.Row], 0, len(changes))
	for _, change := range changes {
		if copies := absent[change.Row]; copies > 0 {
			touched = true
			if change.Weight += copies; change.Weight == 0 {
				continue
			}
		}
		kept = append(kept, change)
	}
	if !touched {
		return changes
	}
	return kept
}
