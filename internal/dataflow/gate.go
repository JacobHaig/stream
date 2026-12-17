package dataflow

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"io"
	"strings"

	"github.com/uhstray-io/stream/zset"
)

// Table-level gates.
//
// An expectation is a rule about one row: it can look at that row and
// nothing else. A gate is a rule about the whole table the epoch leaves
// behind: how many rows it holds, whether a key is unique in it. One row
// cannot be dropped to satisfy a number about the table, so a gate has
// only two policies, Warn and Fail.
//
// A gate never rescans the table. Each gate keeps a small running figure
// that the epoch's delta updates: a row count is a sum of weights, and
// uniqueness is a count per key. The figures are part of the table node's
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
)

// String returns "row_count" or "unique".
func (kind GateKind) String() string {
	switch kind {
	case GateRowCount:
		return "row_count"
	case GateUnique:
		return "unique"
	}
	return fmt.Sprintf("GateKind(%d)", int(kind))
}

// Gate is a named rule about the table's resulting contents. Build one
// with RowCountGate or UniqueGate.
type Gate[T any] struct {
	Name   string
	Policy Policy // Warn or Fail; the others are meaningless for a number
	Kind   GateKind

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
}

// RowCountGate returns a gate on the table's live row count. A bound that
// is not set is unbounded.
func RowCountGate[T any](name string, policy Policy, min, max int64, hasMin, hasMax bool) Gate[T] {
	return Gate[T]{Name: name, Policy: policy, Kind: GateRowCount, Min: min, Max: max, HasMin: hasMin, HasMax: hasMax}
}

// UniqueGate returns a gate that fails while the table holds any key more
// than once. key returns false for a row the gate ignores.
func UniqueGate[T any](name string, policy Policy, columns []string, key func(T) (string, bool), text func(string) string) Gate[T] {
	return Gate[T]{Name: name, Policy: policy, Kind: GateUnique, Key: key, Columns: columns, Text: text}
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
	return gate.Kind.String()
}

// GateResult is what one gate measured over one epoch's resulting table.
type GateResult struct {
	Name   string
	Policy Policy
	Kind   GateKind
	// Passed is whether the measured value is inside the rule's bounds.
	Passed bool
	// Value is what the gate measured: the table's live rows for
	// GateRowCount, the keys held more than once for GateUnique.
	Value int64
	// Rule is the rule the value was checked against, as Gate.Rule
	// writes it.
	Rule string
	// Detail names an example of what broke the rule, when the epoch's own
	// delta produced one: the key of the first duplicate it created. It is
	// empty when the gate passed, and when the breach is older than this
	// epoch.
	Detail string
}

// GateError is returned by the engine's audit when a gate with the Fail
// policy did not pass. The epoch is not committed, so the table keeps the
// version it had.
type GateError struct {
	Table  string
	Gate   string
	Rule   string
	Value  int64
	Detail string
}

// Error implements error.
func (gateError *GateError) Error() string {
	text := fmt.Sprintf("gate %s failed: %s, measured %d", gateError.Gate, gateError.Rule, gateError.Value)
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
	// keys[i] counts the rows of each key of gates[i], for a GateUnique;
	// it is nil for the other kinds. duplicates[i] is how many of those
	// keys are held more than once.
	keys       []map[string]int64
	duplicates []int64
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
	state := &gateState[T]{gates: gates, keys: make([]map[string]int64, len(gates)), duplicates: make([]int64, len(gates)), moved: make([]map[string]bool, len(gates))}
	for i, gate := range gates {
		if gate.Kind == GateUnique {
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
		if gate.Kind == GateUnique {
			state.applyUnique(i, gate, delta)
		}
	}
}

// reset forgets every figure, as for a table that holds nothing.
func (state *gateState[T]) reset() { *state = *newGateState(state.gates) }

// measured returns every gate checked against the table as the last apply
// left it, and nil before the first.
func (state *gateState[T]) measured() []GateResult {
	if state.results == nil || len(state.results) > 0 {
		return state.results
	}
	for i, gate := range state.gates {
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
	result := GateResult{Name: gate.Name, Policy: gate.Policy, Kind: gate.Kind, Rule: gate.Rule(), Passed: true}
	switch gate.Kind {
	case GateRowCount:
		result.Value = state.rows
		if gate.HasMin && state.rows < gate.Min {
			result.Passed = false
		}
		if gate.HasMax && state.rows > gate.Max {
			result.Passed = false
		}
	case GateUnique:
		result.Value = state.duplicates[at]
		result.Passed = result.Value == 0
		if !result.Passed && sample != "" {
			result.Detail = "first duplicate key " + gate.keyText(sample)
		}
	}
	return result
}

// keyCount is how many keys every unique gate of the table holds.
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
// order, as the other map-backed state of this package is.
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
	}
}

// restore reads back what snapshot wrote and counts the duplicates again.
func (state *gateState[T]) restore(reader *stateReader) error {
	state.rows = reader.varint()
	gates := reader.count()
	if gates != len(state.gates) {
		return fmt.Errorf("%w: state has %d gates, the table has %d", errState, gates, len(state.gates))
	}
	for i := range state.gates {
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
		state.keys[i], state.duplicates[i] = counts, duplicates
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
