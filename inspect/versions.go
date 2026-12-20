package inspect

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"slices"
	"strings"

	"github.com/uhstray-io/stream/plan"
	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/table"
	"github.com/uhstray-io/stream/zset"
)

// A keyed diff of two versions of a table.
//
// The rows of each version are matched by a key: the keys of the table's
// contract, the keys of its AUTO CDC flow, or columns the caller names
// (see TableKey). Every key
// falls in exactly one group:
//
//   - match: in both versions, with the same row;
//   - changed: in both versions, with another value in some column;
//   - missing: in the older version only (the row went away);
//   - extra: in the newer version only (the row is new);
//   - duplicate: more than one row has the key in either version, so the
//     rows cannot be paired; such a key is in no other group.
//
// With no key the whole row is the key: a row is a match or is missing or
// extra, never changed, and a row that is there twice is a duplicate.

// The key sources a VersionDiff reports.
const (
	KeyGiven      = "given"         // the caller named the columns
	KeyContract   = "contract keys" // KEYS (...) of the table's contract
	KeyAutoCDC    = "auto cdc keys" // KEYS (...) of the table's AUTO CDC flow
	KeyWholeRow   = "whole row"     // no key is known: every column
	defaultSample = 10
	maxSample     = 100
)

// TableKey returns the key a diff of a table uses when the caller names
// none, and where it comes from: the keys of the table's contract, else
// the keys of its AUTO CDC flow (with the start column for a type 2
// table, which keeps one row per key and start), else no key.
func TableKey(definition *plan.Table) ([]string, string) {
	switch {
	case definition == nil:
	case definition.Contract != nil && len(definition.Contract.Keys) > 0:
		return slices.Clone(definition.Contract.Keys), KeyContract
	case definition.CDC != nil && len(definition.CDC.Keys) > 0:
		keys := slices.Clone(definition.CDC.Keys)
		if definition.Kind == plan.AutoCDCHistory {
			keys = append(keys, plan.StartAtColumn)
		}
		return keys, KeyAutoCDC
	}
	return nil, ""
}

// DiffCounts counts the keys of each group of a keyed diff.
type DiffCounts struct {
	Match   int64 `json:"match"`
	Changed int64 `json:"changed"`
	Missing int64 `json:"missing"`
	Extra   int64 `json:"extra"`
	// Duplicate counts the keys that more than one row has, in either
	// version; DuplicateFrom and DuplicateTo count them per version.
	Duplicate     int64 `json:"duplicate"`
	DuplicateFrom int64 `json:"duplicate_from"`
	DuplicateTo   int64 `json:"duplicate_to"`
}

// DiffRow is one row of a diff sample: its key, and its values in the
// order of VersionDiff.Columns.
type DiffRow struct {
	Key    []json.RawMessage `json:"key"`
	Values []json.RawMessage `json:"values"`
}

// DiffChange is one changed key of a diff sample: the row in each version
// and the columns whose values differ.
type DiffChange struct {
	Key     []json.RawMessage `json:"key"`
	Before  []json.RawMessage `json:"before"`
	After   []json.RawMessage `json:"after"`
	Columns []string          `json:"columns"`
}

// DiffDuplicate is one duplicated key of a diff sample, with how many rows
// have it in each version.
type DiffDuplicate struct {
	Key      []json.RawMessage `json:"key"`
	FromRows int64             `json:"from_rows"`
	ToRows   int64             `json:"to_rows"`
}

// DiffSamples are the first rows of each group, in key order, at most
// VersionDiff.SampleLimit of each.
type DiffSamples struct {
	Changed   []DiffChange    `json:"changed"`
	Missing   []DiffRow       `json:"missing"`
	Extra     []DiffRow       `json:"extra"`
	Duplicate []DiffDuplicate `json:"duplicate"`
}

// VersionDiff is a keyed diff of two versions of one table.
type VersionDiff struct {
	FromVersion int64 `json:"from"`
	ToVersion   int64 `json:"to"`
	// Key are the key columns, and KeySource where they come from (see
	// KeyGiven and the others).
	Key       []string `json:"key"`
	KeySource string   `json:"key_source"`
	// Columns are the columns of the newer version, which the sample
	// values follow.
	Columns []string `json:"columns"`
	// FromRows and ToRows count the rows of each version, each copy once.
	FromRows int64       `json:"from_rows"`
	ToRows   int64       `json:"to_rows"`
	Counts   DiffCounts  `json:"counts"`
	Samples  DiffSamples `json:"samples"`
	// SampleLimit is the most rows each sample holds.
	SampleLimit int `json:"sample_limit"`
}

// DiffOptions says how to compare.
type DiffOptions struct {
	// Key are the key columns; empty compares whole rows. KeySource says
	// where they come from, for the report; empty means KeyGiven, or
	// KeyWholeRow with no key.
	Key       []string
	KeySource string
	// Sample is the most rows each sample holds: 0 means 10, and it is
	// capped at 100.
	Sample int
}

// CompareVersions reads versions older and newer of the dynamic table at
// location and compares them by key. Both versions must still be
// readable (see table.AtVersion). It holds both versions in memory.
func CompareVersions(ctx context.Context, location string, older, newer int64, options DiffOptions) (VersionDiff, error) {
	before, err := table.Read(ctx, location, table.AtVersion(older))
	if err != nil {
		return VersionDiff{}, err
	}
	after, err := table.Read(ctx, location, table.AtVersion(newer))
	if err != nil {
		return VersionDiff{}, err
	}
	diff, err := DiffSnapshots(before, after, options)
	if err != nil {
		return VersionDiff{}, fmt.Errorf("table %s: %w", location, err)
	}
	return diff, nil
}

// keyGroup is the rows of one key in one version: the first of them, the
// key itself, and how many rows have the key, each copy once.
type keyGroup struct {
	first row.Row
	key   row.Row
	rows  int64
}

// keyedRows is one version's rows grouped by key.
type keyedRows struct {
	byKey map[string]*keyGroup
	total int64
}

// DiffSnapshots compares two snapshots of one table by key; see
// CompareVersions.
func DiffSnapshots(before, after table.Snapshot, options DiffOptions) (VersionDiff, error) {
	schema := after.Schema
	if schema == nil {
		schema = before.Schema
	}
	diff := VersionDiff{FromVersion: before.Version, ToVersion: after.Version, Key: options.Key, KeySource: options.KeySource,
		Columns: schema.Names(), SampleLimit: options.Sample}
	if diff.Columns == nil {
		diff.Columns = []string{}
	}
	switch {
	case diff.SampleLimit <= 0:
		diff.SampleLimit = defaultSample
	case diff.SampleLimit > maxSample:
		diff.SampleLimit = maxSample
	}
	positions := make([]int, 0, len(options.Key))
	for _, name := range options.Key {
		position, found := schema.Index(name)
		if !found {
			return VersionDiff{}, fmt.Errorf("the key column %s is not a column of the table (%s)", name, strings.Join(diff.Columns, ", "))
		}
		positions = append(positions, position)
	}
	if len(positions) == 0 {
		diff.Key, diff.KeySource = diff.Columns, KeyWholeRow
		for position := range schema.Len() {
			positions = append(positions, position)
		}
	} else if diff.KeySource == "" {
		diff.KeySource = KeyGiven
	}
	width := schema.Len()
	older, newer := groupByKey(before.Rows, positions), groupByKey(after.Rows, positions)
	diff.FromRows, diff.ToRows = older.total, newer.total
	keys := make([]string, 0, len(older.byKey)+len(newer.byKey))
	for key := range older.byKey {
		keys = append(keys, key)
	}
	for key := range newer.byKey {
		if _, seen := older.byKey[key]; !seen {
			keys = append(keys, key)
		}
	}
	slices.SortFunc(keys, func(left, right string) int {
		return compareRows(keyRow(older, newer, left), keyRow(older, newer, right), len(positions))
	})
	limit := diff.SampleLimit
	for _, key := range keys {
		was, now := older.byKey[key], newer.byKey[key]
		keyValues := rowJSON(keyRow(older, newer, key), len(positions))
		switch {
		case was != nil && was.rows > 1 || now != nil && now.rows > 1:
			diff.Counts.Duplicate++
			duplicate := DiffDuplicate{Key: keyValues}
			if was != nil {
				duplicate.FromRows = was.rows
			}
			if now != nil {
				duplicate.ToRows = now.rows
			}
			if duplicate.FromRows > 1 {
				diff.Counts.DuplicateFrom++
			}
			if duplicate.ToRows > 1 {
				diff.Counts.DuplicateTo++
			}
			if len(diff.Samples.Duplicate) < limit {
				diff.Samples.Duplicate = append(diff.Samples.Duplicate, duplicate)
			}
		case was == nil:
			diff.Counts.Extra++
			if len(diff.Samples.Extra) < limit {
				diff.Samples.Extra = append(diff.Samples.Extra, DiffRow{Key: keyValues, Values: rowJSON(now.first, width)})
			}
		case now == nil:
			diff.Counts.Missing++
			if len(diff.Samples.Missing) < limit {
				diff.Samples.Missing = append(diff.Samples.Missing, DiffRow{Key: keyValues, Values: rowJSON(was.first, width)})
			}
		default:
			changed := changedColumns(was.first, now.first, diff.Columns)
			if len(changed) == 0 {
				diff.Counts.Match++
				continue
			}
			diff.Counts.Changed++
			if len(diff.Samples.Changed) < limit {
				diff.Samples.Changed = append(diff.Samples.Changed, DiffChange{Key: keyValues,
					Before: rowJSON(was.first, width), After: rowJSON(now.first, width), Columns: changed})
			}
		}
	}
	diff.Samples.Changed = nonNil(diff.Samples.Changed)
	diff.Samples.Missing = nonNil(diff.Samples.Missing)
	diff.Samples.Extra = nonNil(diff.Samples.Extra)
	diff.Samples.Duplicate = nonNil(diff.Samples.Duplicate)
	return diff, nil
}

// groupByKey groups rows by the values at positions. A row of weight w
// counts as w rows. Values that compare equal (an Int and the Float of the
// same whole number, as after a column widened) give the same key.
func groupByKey(rows zset.Batch[row.Row], positions []int) keyedRows {
	grouped := keyedRows{byKey: map[string]*keyGroup{}}
	for _, change := range rows {
		key := row.Project(change.Row, positions)
		text := keyText(key, len(positions))
		group := grouped.byKey[text]
		if group == nil {
			group = &keyGroup{first: change.Row, key: key}
			grouped.byKey[text] = group
		}
		group.rows += change.Weight
		grouped.total += change.Weight
	}
	return grouped
}

// keyText is a map key for a key row: its values as text, with a Float
// that holds a whole number written as the Int of it, so that an Int and
// an equal Float are one key.
func keyText(key row.Row, width int) string {
	var text []byte
	for position := range width {
		value := key.Get(position)
		if value.Kind() == row.KindFloat {
			if number := value.Float(); number == math.Trunc(number) && math.Abs(number) < 1<<62 {
				value = row.Int(int64(number))
			}
		}
		text = append(text, byte(value.Kind()))
		text = value.AppendJSON(text)
		text = append(text, 0)
	}
	return string(text)
}

// keyRow returns the key row of a key text from either version.
func keyRow(older, newer keyedRows, text string) row.Row {
	if group, found := older.byKey[text]; found {
		return group.key
	}
	return newer.byKey[text].key
}

// compareRows orders two key rows value by value.
func compareRows(left, right row.Row, width int) int {
	for position := range width {
		if order := row.Compare(left.Get(position), right.Get(position)); order != 0 {
			return order
		}
	}
	return 0
}

// changedColumns names the columns whose values differ between two rows.
func changedColumns(before, after row.Row, columns []string) []string {
	var changed []string
	for position, name := range columns {
		if row.Compare(before.Get(position), after.Get(position)) != 0 {
			changed = append(changed, name)
		}
	}
	return changed
}

// rowJSON returns the first width values of a row as JSON.
func rowJSON(values row.Row, width int) []json.RawMessage {
	out := make([]json.RawMessage, width)
	for position := range width {
		out[position] = json.RawMessage(values.Get(position).AppendJSON(nil))
	}
	return out
}

func nonNil[T any](items []T) []T {
	if items == nil {
		return []T{}
	}
	return items
}
