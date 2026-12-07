// Package tables has small helpers that the examples share: reading a stored
// table, printing its rows as text, and finding which rows changed.
//
// Rows have no Go type here. A row is printed with the names from the
// table's schema, for example "user_id=1 page=/home day=2026-12-01".
package tables

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/uhstray-io/stream"
	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/table"
	"github.com/uhstray-io/stream/zset"
)

// Snapshot is the contents of one table at one moment: its schema and its
// rows, each with the number of copies (its weight).
type Snapshot struct {
	Schema *row.Schema
	Rows   map[row.Row]int64
}

// Read returns the current contents of the table at location. A table that
// does not exist yet is empty.
func Read(ctx context.Context, location string) (Snapshot, error) {
	schema, batch, err := table.RowSnapshot(ctx, location)
	if err != nil {
		return Snapshot{}, err
	}
	return Snapshot{Schema: schema, Rows: zset.ToMap(batch)}, nil
}

// Lines returns the rows as sorted text, one line per copy of a row.
func (s Snapshot) Lines() []string {
	var lines []string
	for r, copies := range s.Rows {
		for range copies {
			lines = append(lines, Format(s.Schema, r))
		}
	}
	slices.Sort(lines)
	return lines
}

// Changes returns the rows that were added and removed between before and
// after, as sorted text. Rows are printed with the schema of after, so a
// column that was added in between shows as NULL in old rows.
func Changes(before, after Snapshot) (added, removed []string) {
	for _, c := range zset.Diff(before.Rows, after.Rows) {
		line := Format(after.Schema, c.Row)
		for range abs(c.Weight) {
			if c.Weight > 0 {
				added = append(added, line)
			} else {
				removed = append(removed, line)
			}
		}
	}
	slices.Sort(added)
	slices.Sort(removed)
	return added, removed
}

// Format prints one row as "name=value" pairs, in the schema's column order.
// A row written before a column was added has NULL in that column.
func Format(schema *row.Schema, r row.Row) string {
	parts := make([]string, schema.Len())
	for i := range schema.Len() {
		parts[i] = fmt.Sprintf("%s=%s", schema.Column(i).Name, r.Get(i))
	}
	return strings.Join(parts, " ")
}

// Under returns the folder name inside the folder or URL parent. It uses
// the same rule as table locations (stream.TableLocation), so a query
// ("?region=...") stays at the end and it works for s3:// URLs too:
//
//	Under("s3://b/demo?region=eu-west-1", "lake") == "s3://b/demo/lake?region=eu-west-1"
func Under(parent, name string) string { return stream.TableLocation(parent, name) }

func abs(n int64) int64 { return max(n, -n) }
