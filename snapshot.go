package stream

import (
	"context"
	"slices"
	"strings"

	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/table"
	"github.com/uhstray-io/stream/zset"
)

// Snapshot is the contents of a stored table at one moment: its schema, and
// each row with its number of copies. Read one with ReadSnapshot, print it
// with Lines, and compare two with Changes.
type Snapshot struct {
	Schema *row.Schema
	Rows   map[row.Row]int64
}

// ReadSnapshot reads the current contents of the table stored at location
// (a path or a URL, such as Pipeline.TableLocation returns). A table that
// does not exist yet is empty.
func ReadSnapshot(ctx context.Context, location string) (Snapshot, error) {
	snapshot, err := table.Read(ctx, location)
	if err != nil {
		return Snapshot{}, err
	}
	return Snapshot{Schema: snapshot.Schema, Rows: zset.ToMap(snapshot.Rows)}, nil
}

// Lines returns the rows as sorted text, one line per copy of a row, such
// as "user_id=1 page=/home" (see Record.String).
func (s Snapshot) Lines() []string {
	var lines []string
	for r, copies := range s.Rows {
		line := Record{Row: r, Schema: s.Schema}.String()
		for range copies {
			lines = append(lines, line)
		}
	}
	slices.Sort(lines)
	return lines
}

// Changes returns the rows that were added and removed since before, as
// sorted text. An updated row is one of each. Rows are printed with the
// schema of s, so a column added in between reads NULL in old rows.
func (s Snapshot) Changes(before Snapshot) (added, removed []string) {
	for _, c := range zset.Diff(before.Rows, s.Rows) {
		line := Record{Row: c.Row, Schema: s.Schema}.String()
		for range max(c.Weight, -c.Weight) {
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

// String returns the row as "name=value" pairs in the schema's column order,
// such as "user_id=1 page=/home". A row written before a column was added
// reads NULL in that column.
func (r Record) String() string {
	var b strings.Builder
	for i := range r.Schema.Len() {
		if i > 0 {
			b.WriteByte(' ')
		}
		b.WriteString(r.Schema.Column(i).Name)
		b.WriteByte('=')
		b.WriteString(r.Row.Get(i).String())
	}
	return b.String()
}
