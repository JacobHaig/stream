package dataflow

import (
	"bytes"
	"cmp"
	"encoding/binary"
	"fmt"
	"io"
	"math"
	"slices"
	"strconv"
	"strings"

	"github.com/uhstray-io/stream/zset"
)

// Table-level gates.
//
// An expectation is a rule about one row: it can look at that row and
// nothing else. A gate is a rule about the whole table the epoch leaves
// behind: how many rows it holds, whether a key is unique in it, how many
// of its values are out of range. What a failure means is the gate's
// Grading (see grading.go): the levels it reaches and the action of each.
//
// A gate never rescans the table. Each gate keeps a small running figure
// that the epoch's delta updates: a row count is a sum of weights,
// uniqueness is a count per key, a range is a count of the rows outside
// it, and outliers are a count per distinct value, from which the
// quartiles are worked out once per epoch. The kinds that need the schema
// of the stored rows or another table (GateSchema, GateReconcile) keep no
// figure here; the engine measures them. The figures are part of the table node's
// state, so they are written with the epoch's checkpoint, restored with
// it, and rolled back with it when an epoch fails. A full refresh and a
// recompute by difference start the figures from nothing and feed the
// rebuilt contents through them, so a gate sees the same table the
// storage holds. A table that keeps its stored rows over a new definition
// is the one case where what passed the node is not what is stored: the
// engine then feeds the stored rows through them (RowTable.MeasureStored).

// GateKind is what a gate measures.
type GateKind int

// The gate kinds.
const (
	// GateRowCount measures the table's live row count: the sum of the
	// weights of every delta it has committed.
	GateRowCount GateKind = iota + 1
	// GateUnique measures how many keys the table holds more than once.
	GateUnique
	// GateRange measures how many rows hold a value outside a range.
	GateRange
	// GateOutliers measures how many rows hold a value far outside the
	// middle half of the column's values (Tukey's fences).
	GateOutliers
	// GateSchema compares the table's columns with a declared list. The
	// engine measures it, from the schema of what the epoch stages.
	GateSchema
	// GateReconcile compares a total of the table with a total of another
	// table. The engine measures it, from the stored tables.
	GateReconcile
)

// String returns the kind as its rule is named: "row_count", "unique",
// "range", "outliers_iqr", "schema_matches" or "reconcile".
func (kind GateKind) String() string {
	switch kind {
	case GateRowCount:
		return "row_count"
	case GateUnique:
		return "unique"
	case GateRange:
		return "range"
	case GateOutliers:
		return "outliers_iqr"
	case GateSchema:
		return "schema_matches"
	case GateReconcile:
		return "reconcile"
	}
	return fmt.Sprintf("GateKind(%d)", int(kind))
}

// GateKindOf reads what String wrote, 0 for anything else.
func GateKindOf(text string) GateKind {
	for kind := GateRowCount; kind <= GateReconcile; kind++ {
		if kind.String() == text {
			return kind
		}
	}
	return 0
}

// Measured reports whether this package keeps a running figure of the
// kind. The others are measured by the engine, which knows the schema of
// what is staged and can read other tables.
func (kind GateKind) Measured() bool {
	return kind == GateRowCount || kind == GateUnique || kind == GateRange || kind == GateOutliers
}

// PassFail reports whether the kind is about the table as one unit: it
// passes or fails, and a fraction of it means nothing.
func (kind GateKind) PassFail() bool {
	return kind == GateRowCount || kind == GateSchema || kind == GateReconcile
}

// RowLevel reports whether a failure of the kind can be blamed on single
// rows, so that the rows can be kept out of the table.
func (kind GateKind) RowLevel() bool { return kind == GateRange || kind == GateOutliers }

// Gate is a named rule about the table's resulting contents. Build one
// with RowCountGate or UniqueGate, or set the fields of the kind.
type Gate[T any] struct {
	Name string
	Kind GateKind
	// Grading says what a failure is and what is done about it.
	Grading Grading

	// Min and Max bound a GateRowCount, inclusive. HasMin and HasMax say
	// which of them apply; a gate with neither always passes.
	Min, Max       int64
	HasMin, HasMax bool

	// Key returns the key of a row for a GateUnique, and ok == false when
	// the row has no key (a null key column), which uniqueness ignores as
	// SQL does. Columns names the key columns, for messages.
	Key     func(T) (key string, ok bool)
	Columns []string
	// Text renders a key for a message. It is optional; without it a key
	// is quoted as the opaque string it is.
	Text func(key string) string

	// Breaks reports whether a row is outside a GateRange. A row whose
	// value is null is not.
	Breaks func(T) bool
	// Number returns the value of a GateOutliers' column as a float, and
	// ok == false for a null. Factor is how many interquartile ranges
	// beyond the quartiles a value must be to be an outlier.
	Number func(T) (value float64, ok bool)
	Factor float64

	// Spec describes a gate the engine measures (GateSchema,
	// GateReconcile): what plan compiled for it.
	Spec any

	// Written is the rule as the definition writes it. Rule returns it
	// for the kinds whose text is not built from the fields above.
	Written string
}

// RowCountGate returns a gate on the table's live row count. A bound that
// is not set is unbounded.
func RowCountGate[T any](name string, grading Grading, min, max int64, hasMin, hasMax bool) Gate[T] {
	return Gate[T]{Name: name, Grading: grading, Kind: GateRowCount, Min: min, Max: max, HasMin: hasMin, HasMax: hasMax}
}

// UniqueGate returns a gate that fails while the table holds any key more
// than once. key returns false for a row the gate ignores.
func UniqueGate[T any](name string, grading Grading, columns []string, key func(T) (string, bool), text func(string) string) Gate[T] {
	return Gate[T]{Name: name, Grading: grading, Kind: GateUnique, Key: key, Columns: columns, Text: text}
}

// Rule returns the gate's rule as it reads in a definition, such as
// "row_count() BETWEEN 1 AND 10" or "unique(order_id)".
func (gate Gate[T]) Rule() string {
	switch gate.Kind {
	case GateUnique:
		return "unique(" + strings.Join(gate.Columns, ", ") + ")"
	case GateRowCount:
		switch {
		case gate.HasMin && gate.HasMax:
			return fmt.Sprintf("row_count() BETWEEN %d AND %d", gate.Min, gate.Max)
		case gate.HasMin:
			return fmt.Sprintf("row_count() >= %d", gate.Min)
		case gate.HasMax:
			return fmt.Sprintf("row_count() <= %d", gate.Max)
		}
		return "row_count()"
	}
	if gate.Written != "" {
		return gate.Written
	}
	return gate.Kind.String()
}

// GateResult is what one gate measured over one epoch's resulting table.
type GateResult struct {
	Name string
	Kind GateKind
	// Passed is whether the gate reached no level.
	Passed bool
	// Value is what the gate measured: the table's live rows for
	// GateRowCount, the keys held more than once for GateUnique, the rows
	// that break the rule for GateRange and GateOutliers, and 1 or 0 for a
	// rule that fails or holds as a whole.
	Value int64
	// Failing and Units are what the levels are judged on: how many of
	// the units the rule measured break it. A unit is a row, a key, or
	// the whole table for a rule that passes or fails as one.
	Failing int64
	Units   int64
	// Severity is the highest level reached, and Action the action of
	// that level. Both are zero when Passed.
	Severity Severity
	Action   GateAction
	// Grading is the gate's grading, for the reader of the result.
	Grading Grading
	// Rule is the rule the value was checked against, as Gate.Rule
	// writes it.
	Rule string
	// Detail names an example of what broke the rule, when the epoch's own
	// delta produced one: the key of the first duplicate it created. It is
	// empty when the gate passed, and when the breach is older than this
	// epoch.
	Detail string
	// Error is why the gate could not be measured, such as a table it
	// reads that could not be read. Such a gate is not Passed and reaches
	// no level.
	Error string
}

// Grade fills in Failing, Units, Passed, Severity and Action from the
// gate's grading.
func Grade(result GateResult, grading Grading, failing, units int64) GateResult {
	result.Failing, result.Units, result.Grading = failing, units, grading
	level, reached := grading.Grade(failing, units)
	result.Passed = !reached
	if reached {
		result.Severity, result.Action = level.Severity, level.Action
	}
	return result
}

// GateError is returned by the engine's audit when a gate reached a level
// whose action is to fail the update. The epoch is not committed, so the
// table keeps the version it had.
type GateError struct {
	Table    string
	Gate     string
	Rule     string
	Value    int64
	Severity Severity
	Detail   string
}

// Error implements error.
func (gateError *GateError) Error() string {
	severity := ""
	if gateError.Severity != 0 {
		severity = " at level " + gateError.Severity.String()
	}
	text := fmt.Sprintf("gate %s failed%s: %s, measured %d", gateError.Gate, severity, gateError.Rule, gateError.Value)
	if gateError.Detail != "" {
		text += " (" + gateError.Detail + ")"
	}
	return text
}

// gateState holds the running figures of one table's gates and the result
// of the most recent epoch.
type gateState[T any] struct {
	gates []Gate[T]
	// rows is the table's live row count: the sum of every weight the
	// table has stored.
	rows int64
	// keys[i] counts the rows of each key of gates[i], for a GateUnique,
	// and the rows of each value of its column, for a GateOutliers (the
	// key is the value's float bits, see outlierKey); it is nil for the
	// other kinds. duplicates[i] is how many keys of a GateUnique are held
	// more than once.
	keys       []map[string]int64
	duplicates []int64
	// failing[i] is how many rows break a GateRange.
	failing []int64
	// fences[i] are the low and high fences the last measure of a
	// GateOutliers worked out: a value outside them is an outlier.
	fences [][2]float64
	// moved[i] holds the keys of gates[i] that this epoch moved across
	// one, to name a duplicate it made in a message: true for a key that
	// is held more than once now and was not before the epoch, false for
	// the opposite. A key that moved and came back is not in it. It is nil
	// until there is one.
	moved []map[string]bool
	// results is what measured worked out, nil when apply has run since.
	results []GateResult
	// continues is set while the next apply is of the same epoch as the
	// one before it (see SplitRun).
	continues bool
}

func newGateState[T any](gates []Gate[T]) *gateState[T] {
	if len(gates) == 0 {
		return nil
	}
	state := &gateState[T]{gates: gates, keys: make([]map[string]int64, len(gates)), duplicates: make([]int64, len(gates)),
		failing: make([]int64, len(gates)), fences: make([][2]float64, len(gates)), moved: make([]map[string]bool, len(gates))}
	for i, gate := range gates {
		if gate.Kind == GateUnique || gate.Kind == GateOutliers {
			state.keys[i] = map[string]int64{}
		}
	}
	return state
}

// apply folds the epoch's delta, or a part of it, into the running figures.
func (state *gateState[T]) apply(delta zset.Batch[T]) {
	state.results = []GateResult{}
	if !state.continues {
		clear(state.moved)
	}
	for _, change := range delta {
		state.rows += change.Weight
	}
	for i, gate := range state.gates {
		switch gate.Kind {
		case GateUnique:
			state.applyUnique(i, gate, delta)
		case GateRange:
			for _, change := range delta {
				if gate.Breaks(change.Row) {
					state.failing[i] += change.Weight
				}
			}
		case GateOutliers:
			counts := state.keys[i]
			for _, change := range delta {
				value, ok := gate.Number(change.Row)
				if !ok {
					continue
				}
				key := outlierKey(value)
				if after := counts[key] + change.Weight; after == 0 {
					delete(counts, key)
				} else {
					counts[key] = after
				}
			}
		}
	}
}

// reset forgets every figure, as for a table that holds nothing.
func (state *gateState[T]) reset() { *state = *newGateState(state.gates) }

// measured returns every gate this package measures, checked against the
// table as the last apply left it, and nil before the first.
func (state *gateState[T]) measured() []GateResult {
	if state.results == nil || len(state.results) > 0 {
		return state.results
	}
	for i, gate := range state.gates {
		if !gate.Kind.Measured() {
			continue
		}
		sample := ""
		for key, made := range state.moved[i] {
			if made && (sample == "" || key < sample) {
				sample = key
			}
		}
		state.results = append(state.results, state.measure(i, gate, sample))
	}
	return state.results
}

// applyUnique folds the delta into the key counts of gate i.
func (state *gateState[T]) applyUnique(at int, gate Gate[T], delta zset.Batch[T]) {
	counts := state.keys[at]
	for _, change := range delta {
		key, ok := gate.Key(change.Row)
		if !ok {
			continue
		}
		before := counts[key]
		after := before + change.Weight
		switch {
		case after == 0:
			delete(counts, key)
		default:
			counts[key] = after
		}
		if before <= 1 && after > 1 {
			state.duplicates[at]++
			state.move(at, key, true)
		} else if before > 1 && after <= 1 {
			state.duplicates[at]--
			state.move(at, key, false)
		}
	}
}

// move records that the epoch moved a key across one.
func (state *gateState[T]) move(at int, key string, over bool) {
	if _, back := state.moved[at][key]; back {
		delete(state.moved[at], key) // it is where the epoch found it
		return
	}
	if state.moved[at] == nil {
		state.moved[at] = map[string]bool{}
	}
	state.moved[at][key] = over
}

// measure checks gate i against the figures as they stand.
func (state *gateState[T]) measure(at int, gate Gate[T], sample string) GateResult {
	result := GateResult{Name: gate.Name, Kind: gate.Kind, Rule: gate.Rule()}
	switch gate.Kind {
	case GateRowCount:
		result.Value = state.rows
		failing := int64(0)
		if gate.HasMin && state.rows < gate.Min || gate.HasMax && state.rows > gate.Max {
			failing = 1
		}
		return Grade(result, gate.Grading, failing, 1)
	case GateUnique:
		result.Value = state.duplicates[at]
		result = Grade(result, gate.Grading, result.Value, int64(len(state.keys[at])))
		if result.Value > 0 && sample != "" {
			result.Detail = "first duplicate key " + gate.keyText(sample)
		}
		return result
	case GateRange:
		result.Value = state.failing[at]
		return Grade(result, gate.Grading, result.Value, state.rows)
	case GateOutliers:
		low, high, units := outlierFences(state.keys[at], gate.Factor)
		state.fences[at] = [2]float64{low, high}
		for key, count := range state.keys[at] {
			if value := outlierValue(key); value < low || value > high {
				result.Value += count
			}
		}
		result = Grade(result, gate.Grading, result.Value, units)
		if units > 0 {
			result.Detail = fmt.Sprintf("values outside %s to %s are outliers", strconv.FormatFloat(low, 'g', 6, 64), strconv.FormatFloat(high, 'g', 6, 64))
		}
		return result
	}
	return result
}

// breaks returns the test of a row against gate i as the last measure
// left the figures, for keeping the rows that break it out of the table.
// It is nil for a gate whose failures are not about single rows.
func (state *gateState[T]) breaks(at int) func(T) bool {
	gate := state.gates[at]
	switch gate.Kind {
	case GateRange:
		return gate.Breaks
	case GateOutliers:
		fences := state.fences[at]
		return func(candidate T) bool {
			value, ok := gate.Number(candidate)
			return ok && (value < fences[0] || value > fences[1])
		}
	}
	return nil
}

// outlierKey is the key of a value in the counts of a GateOutliers: its
// float bits, so that two equal values share a key.
func outlierKey(value float64) string {
	if value == 0 {
		value = 0 // -0 and 0 are one value
	}
	var bits [8]byte
	binary.BigEndian.PutUint64(bits[:], math.Float64bits(value))
	return string(bits[:])
}

// outlierValue reads back what outlierKey wrote.
func outlierValue(key string) float64 {
	return math.Float64frombits(binary.BigEndian.Uint64([]byte(key)))
}

// outlierFences works out Tukey's fences over the counted values: the
// first and third quartiles, and factor times their distance below the
// one and above the other. It also returns how many values were counted.
// The quartiles interpolate between the two nearest values, as most
// statistics tools do by default.
func outlierFences(counts map[string]int64, factor float64) (low, high float64, units int64) {
	type counted struct {
		value float64
		count int64
	}
	values := make([]counted, 0, len(counts))
	for key, count := range counts {
		if count > 0 {
			values = append(values, counted{outlierValue(key), count})
			units += count
		}
	}
	if units == 0 {
		return 0, 0, 0
	}
	slices.SortFunc(values, func(left, right counted) int { return cmp.Compare(left.value, right.value) })
	// at returns the value in place index of the sorted values, counting
	// each value as many times as it is held.
	at := func(index int64) float64 {
		for _, one := range values {
			if index < one.count {
				return one.value
			}
			index -= one.count
		}
		return values[len(values)-1].value
	}
	quantile := func(share float64) float64 {
		place := share * float64(units-1)
		below := int64(math.Floor(place))
		lower, upper := at(below), at(below+1)
		if below+1 >= units {
			upper = lower
		}
		return lower + (upper-lower)*(place-float64(below))
	}
	first, third := quantile(0.25), quantile(0.75)
	spread := third - first
	return first - factor*spread, third + factor*spread, units
}

// keyCount is how many keys every unique and outliers gate of the table
// holds.
func (state *gateState[T]) keyCount() int {
	if state == nil {
		return 0
	}
	total := 0
	for _, counts := range state.keys {
		total += len(counts)
	}
	return total
}

// snapshot writes the running figures. Key counts are written in map
// order, as the other map-backed state of this package is. A range gate's
// failing rows follow its (empty) key counts. A table whose state was
// written before range gates existed has none, so the format needs no new
// version: a changed set of gates changes the table's definition, and the
// table is measured again from its rows.
func (state *gateState[T]) snapshot(writer *stateWriter) {
	writer.varint(state.rows)
	writer.count(len(state.gates))
	for i := range state.gates {
		counts := state.keys[i]
		writer.count(len(counts))
		for key, count := range counts {
			writer.str(key)
			writer.varint(count)
		}
		if state.gates[i].Kind == GateRange {
			writer.varint(state.failing[i])
		}
	}
}

// restore reads back what snapshot wrote and counts the duplicates again.
func (state *gateState[T]) restore(reader *stateReader) error {
	state.rows = reader.varint()
	gates := reader.count()
	if gates != len(state.gates) {
		return fmt.Errorf("%w: state has %d gates, the table has %d", errState, gates, len(state.gates))
	}
	for i, gate := range state.gates {
		entries := reader.count()
		counts := map[string]int64{}
		var duplicates int64
		for range entries {
			key := reader.str()
			count := reader.varint()
			if reader.err != nil {
				return reader.err
			}
			counts[key] = count
			if count > 1 {
				duplicates++
			}
		}
		if gate.Kind != GateUnique && gate.Kind != GateOutliers && len(counts) == 0 {
			counts = nil
		}
		state.keys[i] = counts
		if gate.Kind == GateUnique {
			state.duplicates[i] = duplicates
		}
		if gate.Kind == GateRange {
			state.failing[i] = reader.varint()
		}
	}
	return reader.err
}

// keyText renders an encoded key for a message.
func (gate Gate[T]) keyText(key string) string {
	if gate.Text != nil {
		return gate.Text(key)
	}
	return fmt.Sprintf("%q", key)
}

// writeGateState writes the running figures of a table's gates as a
// length-prefixed block, so that the stage's own snapshot can follow it in
// the same stream and a reader knows where each one ends.
func writeGateState[T any](dst io.Writer, state *gateState[T]) error {
	var buffer bytes.Buffer
	writer := newStateWriter(&buffer)
	state.snapshot(writer)
	if err := writer.close(); err != nil {
		return err
	}
	var header [binary.MaxVarintLen64]byte
	size := binary.PutUvarint(header[:], uint64(buffer.Len()))
	if _, err := dst.Write(header[:size]); err != nil {
		return err
	}
	_, err := dst.Write(buffer.Bytes())
	return err
}

// readGateState reads back what writeGateState wrote and leaves src at the
// first byte after it.
func readGateState[T any](src io.Reader, state *gateState[T]) error {
	size, err := binary.ReadUvarint(byteReader{src})
	if err != nil {
		return fmt.Errorf("%w: gate state length: %w", errState, err)
	}
	block := make([]byte, size)
	if _, err := io.ReadFull(src, block); err != nil {
		return fmt.Errorf("%w: gate state: %w", errState, err)
	}
	reader, err := newStateReader(block)
	if err != nil {
		return err
	}
	if err := state.restore(reader); err != nil {
		return err
	}
	return reader.done()
}

// byteReader reads one byte at a time from a plain reader, so that reading
// a varint takes exactly its bytes and no more.
type byteReader struct{ src io.Reader }

func (reader byteReader) ReadByte() (byte, error) {
	var one [1]byte
	if _, err := io.ReadFull(reader.src, one[:]); err != nil {
		return 0, err
	}
	return one[0], nil
}

// GateMeasure measures gates over rows given in any number of parts, for a
// table read from storage rather than run: a check of the stored table
// that recomputes nothing.
type GateMeasure[T any] struct {
	state *gateState[T]
}

// NewGateMeasure returns a measure of gates over a table that holds
// nothing yet.
func NewGateMeasure[T any](gates []Gate[T]) *GateMeasure[T] {
	return &GateMeasure[T]{state: newGateState(gates)}
}

// Add folds a part of the table's rows in.
func (measure *GateMeasure[T]) Add(rows zset.Batch[T]) {
	if measure.state == nil {
		return
	}
	measure.state.apply(rows)
	measure.state.continues = true
}

// Results returns what each gate this package measures found over the
// rows added so far.
func (measure *GateMeasure[T]) Results() []GateResult {
	if measure.state == nil {
		return nil
	}
	if measure.state.results == nil {
		measure.state.apply(nil)
	}
	return measure.state.measured()
}
