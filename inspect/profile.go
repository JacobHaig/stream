package inspect

import (
	"encoding/json"
	"math"
	"sort"

	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/zset"
)

// MaxDistinct is how many different values a profile counts exactly. Past
// it the profile stops learning new values and says so (Profile.Exact).
const MaxDistinct = 10000

// TopValues is how many of the most common values a profile keeps.
const TopValues = 8

// HistogramBuckets is how many buckets a number or date histogram has.
const HistogramBuckets = 16

// KindCount counts the values of one kind in a column. A column with more
// than one entry holds values of mixed types, which is usually a surprise
// worth seeing.
type KindCount struct {
	Type  string `json:"type"`
	Count int64  `json:"count"`
}

// TopValue is one of the most common values of a column, with how many rows
// held it.
type TopValue struct {
	Value json.RawMessage `json:"value"`
	Count int64           `json:"count"`
}

// Histogram counts the values of a number, date or timestamp column over
// equal buckets between Min and Max.
type Histogram struct {
	// Counts has one entry per bucket, in order.
	Counts []int64 `json:"counts"`
	// Min and Max are the ends of the first and the last bucket, as
	// numbers: the value itself for a number, days since the Unix epoch for
	// a date, and microseconds since it for a timestamp.
	Min float64 `json:"min"`
	Max float64 `json:"max"`
}

// Profile describes one column over the rows a profile was given.
type Profile struct {
	Name string `json:"name"`
	// Type is the column's declared kind. Kinds says what the rows really
	// held, which can differ when a step widened a column.
	Type string `json:"type"`
	// Rows is how many rows the profile saw, Nulls how many held NULL in
	// this column, and NullPct the share as a percentage.
	Rows    int64   `json:"rows"`
	Nulls   int64   `json:"nulls"`
	NullPct float64 `json:"null_pct"`
	// Distinct is how many different values the column held, NULL counted
	// as one. Exact is false when there were more than MaxDistinct of them,
	// which makes Distinct a floor rather than a count.
	Distinct int64 `json:"distinct"`
	Exact    bool  `json:"distinct_exact"`
	// Min and Max are the smallest and the largest non-NULL value, in SQL
	// order. They are absent for a column that held only NULL.
	Min json.RawMessage `json:"min,omitempty"`
	Max json.RawMessage `json:"max,omitempty"`
	// Top holds the most common values, most common first, at most
	// TopValues of them. Ties are broken by value order, so the list is the
	// same on every run.
	Top []TopValue `json:"top,omitempty"`
	// Kinds counts the values by kind, with NULL left out. It has one entry
	// for an ordinary column and more when the column mixes types.
	Kinds []KindCount `json:"kinds,omitempty"`
	// Histogram is set for a column whose non-NULL values are all numbers,
	// all dates or all timestamps, and which held at least two different
	// values.
	Histogram *Histogram `json:"histogram,omitempty"`
}

// columnProfile accumulates one column.
type columnProfile struct {
	rows     int64
	nulls    int64
	counts   map[row.Value]int64
	overflow bool
	kinds    [8]int64
	minValue row.Value
	maxValue row.Value
	seen     bool
}

func (profile *columnProfile) add(value row.Value) {
	profile.rows++
	if value.IsNull() {
		profile.nulls++
	} else {
		profile.kinds[value.Kind()&7]++
		if !profile.seen || row.Compare(value, profile.minValue) < 0 {
			profile.minValue = value
		}
		if !profile.seen || row.Compare(value, profile.maxValue) > 0 {
			profile.maxValue = value
		}
		profile.seen = true
	}
	if _, known := profile.counts[value]; known || len(profile.counts) < MaxDistinct {
		profile.counts[value]++
	} else {
		profile.overflow = true
	}
}

// Profiles describes every column of a batch. It reads the changes with a
// positive weight and counts each one once, whatever its weight: a profile
// answers "what do these rows look like", not "how many records does this
// delta carry". Retracted rows (negative weight) are left out, because a
// retraction says a row is gone, not that it is there.
//
// maxColumns caps how many columns are profiled, so that a very wide step
// cannot make a report unbounded; 0 means every column.
func Profiles(schema *row.Schema, rows zset.Batch[row.Row], maxColumns int) []Profile {
	width := 0
	if schema != nil {
		width = schema.Len()
	}
	for _, change := range rows {
		if change.Row.Len() > width {
			width = change.Row.Len()
		}
	}
	if maxColumns > 0 && width > maxColumns {
		width = maxColumns
	}
	if width == 0 {
		return []Profile{}
	}
	columns := make([]columnProfile, width)
	for index := range columns {
		columns[index].counts = map[row.Value]int64{}
	}
	for _, change := range rows {
		if change.Weight <= 0 {
			continue
		}
		for position := range width {
			columns[position].add(change.Row.Get(position))
		}
	}
	out := make([]Profile, width)
	for position := range width {
		name, kind := "", row.KindNull
		if schema != nil && position < schema.Len() {
			column := schema.Column(position)
			name, kind = column.Name, column.Kind
		} else {
			name = "column " + itoa(position+1)
		}
		out[position] = columns[position].finish(name, kind)
	}
	return out
}

func itoa(number int) string {
	if number == 0 {
		return "0"
	}
	var digits [20]byte
	start := len(digits)
	for number > 0 {
		start--
		digits[start] = byte('0' + number%10)
		number /= 10
	}
	return string(digits[start:])
}

func (profile *columnProfile) finish(name string, kind row.Kind) Profile {
	out := Profile{Name: name, Type: kind.String(), Rows: profile.rows, Nulls: profile.nulls,
		Distinct: int64(len(profile.counts)), Exact: !profile.overflow}
	if profile.rows > 0 {
		out.NullPct = math.Round(float64(profile.nulls)*1e4/float64(profile.rows)) / 100
	}
	if profile.seen {
		out.Min = json.RawMessage(profile.minValue.AppendJSON(nil))
		out.Max = json.RawMessage(profile.maxValue.AppendJSON(nil))
	}
	for index, count := range profile.kinds {
		if count > 0 {
			out.Kinds = append(out.Kinds, KindCount{Type: row.Kind(index).String(), Count: count})
		}
	}
	out.Top = profile.top()
	out.Histogram = profile.histogram()
	return out
}

// top returns the most common values, most common first. A tie is broken by
// SQL value order so that the list never depends on map iteration order.
func (profile *columnProfile) top() []TopValue {
	if len(profile.counts) == 0 {
		return nil
	}
	type entry struct {
		value row.Value
		count int64
	}
	all := make([]entry, 0, len(profile.counts))
	for value, count := range profile.counts {
		all = append(all, entry{value, count})
	}
	sort.Slice(all, func(left, right int) bool {
		if all[left].count != all[right].count {
			return all[left].count > all[right].count
		}
		return row.Compare(all[left].value, all[right].value) < 0
	})
	if len(all) > TopValues {
		all = all[:TopValues]
	}
	out := make([]TopValue, len(all))
	for index, item := range all {
		out[index] = TopValue{Value: json.RawMessage(item.value.AppendJSON(nil)), Count: item.count}
	}
	return out
}

// histNumber returns a value as the number a histogram buckets it by: the
// number itself, days for a date, microseconds for a timestamp.
func histNumber(value row.Value) (float64, bool) {
	switch value.Kind() {
	case row.KindInt, row.KindFloat:
		number := value.Float()
		if math.IsNaN(number) || math.IsInf(number, 0) {
			return 0, false
		}
		return number, true
	case row.KindDate:
		return float64(value.Days()), true
	case row.KindTimestamp:
		return float64(value.Micros()), true
	}
	return 0, false
}

// histogram buckets the column when every non-NULL value is a number, a date
// or a timestamp, and there is more than one of them.
func (profile *columnProfile) histogram() *Histogram {
	if !profile.seen {
		return nil
	}
	low, lowOK := histNumber(profile.minValue)
	high, highOK := histNumber(profile.maxValue)
	if !lowOK || !highOK || low >= high {
		return nil
	}
	counts := make([]int64, HistogramBuckets)
	for value, count := range profile.counts {
		number, isNumber := histNumber(value)
		if !isNumber {
			if !value.IsNull() {
				return nil // a value the buckets cannot hold: no histogram
			}
			continue
		}
		bucket := int((number - low) / (high - low) * HistogramBuckets)
		if bucket >= HistogramBuckets {
			bucket = HistogramBuckets - 1
		}
		if bucket < 0 {
			bucket = 0
		}
		counts[bucket] += count
	}
	return &Histogram{Counts: counts, Min: low, Max: high}
}
