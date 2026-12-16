package table

import (
	"slices"

	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/zset"
)

// widenInts returns changes with the Ints in schema's Float columns turned
// into Floats, and how many rows that changed.
//
// A column that widened from Int to Float leaves files behind that hold
// Ints. Their rows have to read, merge and cancel as the Floats they now
// are: 5 and 5.0 are one row of the table. So every row is brought to the
// table's schema on its way in and on its way out.
//
// The caller's batch is never written to: the first row that changes makes
// a copy.
func widenInts(schema *row.Schema, changes zset.Batch[row.Row]) (zset.Batch[row.Row], int) {
	floats := schema.FloatColumns()
	if len(floats) == 0 {
		return changes, 0
	}
	var builder row.Builder
	widened := 0
	for index := range changes {
		fixed, changed := row.WidenInts(&builder, changes[index].Row, floats)
		if !changed {
			continue
		}
		if widened == 0 {
			changes = slices.Clone(changes)
		}
		changes[index].Row = fixed
		widened++
	}
	return changes, widened
}
