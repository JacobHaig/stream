package inspect

import (
	"encoding/json"

	"github.com/uhstray-io/stream/plan"
	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/zset"
)

// Align says how a step's output changes line up with its input changes.
type Align string

// The alignments. Which one holds is worked out from the batches
// themselves, not from the kind of operator, so it is always true of the
// rows the panel shows.
const (
	// AlignRow: one output change per input change, in the same order. A
	// projection aligns this way.
	AlignRow Align = "row"
	// AlignKeep: the output changes are, in order, some of the input
	// changes unchanged. A filter and a table with Drop expectations align
	// this way, and the input changes that are missing are the dropped
	// rows.
	AlignKeep Align = "keep"
	// AlignNone: no row-level correspondence. A join, an aggregate, a
	// distinct and an AUTO CDC table align this way.
	AlignNone Align = "none"
)

// alignRows reports how output lines up with input, and for AlignKeep the
// positions of the input changes that did not reach the output.
//
// The check is exact and costs one pass over the input: AlignRow when the
// batches have the same length and matching weights, AlignKeep when the
// output is the input with changes left out, AlignNone otherwise.
func alignRows(input, output zset.Batch[row.Row]) (Align, []int) {
	if len(input) == len(output) {
		same := true
		for index := range input {
			if input[index].Weight != output[index].Weight {
				same = false
				break
			}
		}
		if same {
			return AlignRow, nil
		}
	}
	if len(output) > len(input) {
		return AlignNone, nil
	}
	var dropped []int
	taken := 0
	for index, change := range input {
		if taken < len(output) && output[taken] == change {
			taken++
			continue
		}
		dropped = append(dropped, index)
	}
	if taken != len(output) {
		return AlignNone, nil
	}
	return AlignKeep, dropped
}

// Drop says why a step kept a row out.
type Drop struct {
	// Reason is "filter" for a WHERE condition, "expectation" for a table
	// rule, and "other" when the step dropped the row without one of those
	// saying so.
	Reason string `json:"reason"`
	// Text is the condition the row failed, as the user wrote it.
	Text string `json:"text,omitempty"`
	// Expectation names the rule, for an expectation.
	Expectation string `json:"expectation,omitempty"`
	// Policy is the expectation's policy: warn, drop or fail.
	Policy string `json:"policy,omitempty"`
}

// Rule is one condition a row must meet to get through a step: a part of a
// WHERE condition, or a table's expectation. It is what the panel tests a
// dropped row against to say why it went.
//
// A rule comes either from the compiled plan, which knows the condition as
// the user wrote it (Rules), or from a running graph, which knows the
// expectation's name and the function but not its text.
type Rule struct {
	// Expectation names the rule, empty for a part of a WHERE condition.
	Expectation string
	// Policy is warn, drop or fail, for an expectation.
	Policy string
	// Text is the condition as the user wrote it, empty when only the
	// running graph knows the rule.
	Text string
	// Holds reports whether a row meets the condition.
	Holds func(row.Row) bool
}

// rulesOf turns the checks of a compiled operator into rules.
func rulesOf(checks []plan.Check) []Rule {
	if len(checks) == 0 {
		return nil
	}
	out := make([]Rule, 0, len(checks))
	for _, check := range checks {
		rule := Rule{Expectation: check.Expectation, Text: check.Text, Holds: check.Holds}
		if check.Expectation != "" {
			rule.Policy = check.Policy.String()
		}
		out = append(out, rule)
	}
	return out
}

// whyDropped returns the first of the rules that the row fails, as a Drop. Rules
// are in the order the user wrote them, so the first failure is the one to
// show. A row that passes every rule gives the "other" reason, which happens
// for an operator that drops rows for a reason no condition describes.
func whyDropped(rules []Rule, value row.Row) *Drop {
	for _, rule := range rules {
		if rule.Holds == nil || rule.Holds(value) {
			continue
		}
		drop := &Drop{Reason: "filter", Text: rule.Text}
		if rule.Expectation != "" {
			drop.Reason, drop.Expectation, drop.Policy = "expectation", rule.Expectation, rule.Policy
		}
		return drop
	}
	return &Drop{Reason: "other"}
}

// ColumnChange is what a step did to one column.
type ColumnChange string

// The column changes.
const (
	ColumnSame    ColumnChange = "same"
	ColumnAdded   ColumnChange = "added"
	ColumnRemoved ColumnChange = "removed"
	ColumnRetyped ColumnChange = "retyped"
)

// ColumnDiff is one column of a step's output schema compared with its
// input schema, by name.
type ColumnDiff struct {
	Name   string       `json:"name"`
	Change ColumnChange `json:"change"`
	// FromType is the input kind and ToType the output kind. A removed
	// column has no ToType, an added one no FromType.
	FromType string `json:"from,omitempty"`
	ToType   string `json:"to,omitempty"`
	// Position is the column's place in the output, -1 for a removed
	// column.
	Position int `json:"at"`
}

// diffSchemas compares an output schema with an input schema by column name:
// the output columns in order, then the input columns the output lost.
func diffSchemas(input, output *row.Schema) []ColumnDiff {
	var diffs []ColumnDiff
	outWidth, inWidth := 0, 0
	if output != nil {
		outWidth = output.Len()
	}
	if input != nil {
		inWidth = input.Len()
	}
	kept := map[string]bool{}
	for position := range outWidth {
		column := output.Column(position)
		diff := ColumnDiff{Name: column.Name, Change: ColumnAdded, ToType: column.Kind.String(), Position: position}
		if input != nil {
			if found, exists := input.Index(column.Name); exists {
				kept[column.Name] = true
				was := input.Column(found).Kind
				diff.FromType, diff.Change = was.String(), ColumnSame
				if was != column.Kind {
					diff.Change = ColumnRetyped
				}
			}
		}
		diffs = append(diffs, diff)
	}
	for position := range inWidth {
		column := input.Column(position)
		if !kept[column.Name] {
			diffs = append(diffs, ColumnDiff{Name: column.Name, Change: ColumnRemoved, FromType: column.Kind.String(), Position: -1})
		}
	}
	if diffs == nil {
		diffs = []ColumnDiff{}
	}
	return diffs
}

// PairRow is one input change beside the output change it became.
type PairRow struct {
	// Position is the input change's place in the input batch, Weight its
	// Z-set weight.
	Position int   `json:"at"`
	Weight   int64 `json:"weight"`
	// Input holds the input values and Out the output values, one per
	// column of the matching schema. Out is absent for a dropped row.
	Input []json.RawMessage `json:"in"`
	Out   []json.RawMessage `json:"out,omitempty"`
	// OutAt is the output change's position, -1 when the step dropped the
	// row.
	OutAt int `json:"out_at"`
	// Changed holds the positions of the output columns whose value is not
	// the value of the input column of the same name. A column the step
	// added counts as changed, so the panel can highlight it.
	Changed []int `json:"changed,omitempty"`
	// Drop says why the step kept the row out, for a dropped row.
	Drop   *Drop   `json:"drop,omitempty"`
	Origin *Origin `json:"origin,omitempty"`
}

// Pairing is the side-by-side view of one step: a bounded sample of its
// input changes, each with the output change it became.
type Pairing struct {
	Align Align `json:"align"`
	// InColumns and OutColumns describe the two schemas the values are
	// read against.
	InColumns  []Column `json:"in_columns"`
	OutColumns []Column `json:"out_columns"`
	// Rows is the sample, Total the changes the input held and Shown how
	// many are in Rows.
	Rows  []PairRow `json:"rows"`
	Total int       `json:"total"`
	Shown int       `json:"shown"`
}

// changedAt returns the positions of the output columns whose value differs
// from the input column of the same name, with an added column counted as
// changed.
func changedAt(inSchema, outSchema *row.Schema, inRow, outRow row.Row) []int {
	if outSchema == nil {
		return nil
	}
	var changed []int
	for position := range outSchema.Len() {
		name := outSchema.Column(position).Name
		from, found := -1, false
		if inSchema != nil {
			from, found = inSchema.Index(name)
		}
		if !found || inRow.Get(from) != outRow.Get(position) {
			changed = append(changed, position)
		}
	}
	return changed
}

// pairOutput maps each input position to its output position for an
// alignment: nil for AlignRow (position i maps to i), and for AlignKeep the
// positions of the input changes that were dropped.
func pairOutput(align Align, inLen int, dropped []int) []int {
	if align == AlignRow {
		return nil
	}
	out := make([]int, inLen)
	isDropped := make([]bool, inLen)
	for _, position := range dropped {
		isDropped[position] = true
	}
	next := 0
	for position := range inLen {
		if isDropped[position] {
			out[position] = -1
			continue
		}
		out[position] = next
		next++
	}
	return out
}

// pairRows builds the side-by-side sample of one step. limit bounds how many
// input changes it shows; rules, when the step has them, explain a dropped
// row; locate, when it is not nil, says where an input change came from.
//
// For AlignNone there is no row-level correspondence, so the result holds
// the input sample with no output beside it; use the step's output sample
// instead.
func pairRows(inSchema, outSchema *row.Schema, input, output zset.Batch[row.Row],
	limit int, rules []Rule, locate Locator) Pairing {
	align, dropped := alignRows(input, output)
	pairing := Pairing{Align: align, InColumns: columnsOf(inSchema), OutColumns: columnsOf(outSchema), Total: len(input)}
	mapping := pairOutput(align, len(input), dropped)
	for _, position := range Pick(len(input), limit) {
		change := input[position]
		pair := PairRow{Position: position, Weight: change.Weight, Input: jsonValues(inSchema, change.Row), OutAt: -1}
		if locate != nil {
			pair.Origin = locate(position)
		}
		switch align {
		case AlignRow:
			pair.OutAt = position
		case AlignKeep:
			pair.OutAt = mapping[position]
		}
		if pair.OutAt >= 0 && pair.OutAt < len(output) {
			outRow := output[pair.OutAt].Row
			pair.Out = jsonValues(outSchema, outRow)
			pair.Changed = changedAt(inSchema, outSchema, change.Row, outRow)
		} else if align == AlignKeep {
			pair.Drop = whyDropped(rules, change.Row)
		}
		pairing.Rows = append(pairing.Rows, pair)
	}
	pairing.Shown = len(pairing.Rows)
	if pairing.Rows == nil {
		pairing.Rows = []PairRow{}
	}
	return pairing
}

// droppedPairs returns a bounded sample of only the input changes a step kept
// out, each with the condition it failed. It is empty unless the step
// aligns as AlignKeep.
func droppedPairs(inSchema *row.Schema, input, output zset.Batch[row.Row], limit int, rules []Rule, locate Locator) []PairRow {
	_, _, rows := DroppedSide(inSchema, input, output, limit, rules, locate)
	return rows
}

// DroppedSide is Dropped with the two numbers the panel's header needs: how
// the sides line up and how many input changes did not reach the output. It
// walks the batches once, so a caller that wants both does not pay twice.
func DroppedSide(inSchema *row.Schema, input, output zset.Batch[row.Row], limit int, rules []Rule,
	locate Locator) (align Align, count int, sample []PairRow) {
	align, dropped := alignRows(input, output)
	if align != AlignKeep || len(dropped) == 0 {
		return align, 0, []PairRow{}
	}
	rows := make([]PairRow, 0, min(limit, len(dropped)))
	for _, index := range Pick(len(dropped), limit) {
		position := dropped[index]
		change := input[position]
		pair := PairRow{Position: position, Weight: change.Weight, Input: jsonValues(inSchema, change.Row),
			OutAt: -1, Drop: whyDropped(rules, change.Row)}
		if locate != nil {
			pair.Origin = locate(position)
		}
		rows = append(rows, pair)
	}
	return align, len(dropped), rows
}
