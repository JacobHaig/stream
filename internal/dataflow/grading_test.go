package dataflow

import (
	"bytes"
	"math"
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/uhstray-io/stream/zset"
)

// TestGradeTakesTheHighestLevel proves the levels: a count or a fraction
// of the units, the highest reached wins, and nothing failing reaches
// nothing.
func TestGradeTakesTheHighestLevel(t *testing.T) {
	grading := Grading{Levels: []Level{
		{Severity: SeverityWarn, Count: 1, Action: ActionLog},
		{Severity: SeverityError, Fraction: 0.1, Action: ActionQuarantine},
		{Severity: SeverityCritical, Count: 50, Action: ActionFailUpdate},
	}}
	for _, testCase := range []struct {
		failing, units int64
		want           Severity
	}{
		{0, 100, 0},
		{1, 100, SeverityWarn},
		{9, 100, SeverityWarn},
		{10, 100, SeverityError},
		{49, 1000, SeverityWarn},
		{50, 1000, SeverityCritical},
		{1, 0, SeverityWarn}, // a fraction of nothing is never reached
	} {
		level, reached := grading.Grade(testCase.failing, testCase.units)
		if reached != (testCase.want != 0) || level.Severity != testCase.want {
			t.Errorf("%d of %d: reached %v at %s, want %s", testCase.failing, testCase.units, reached, level.Severity, testCase.want)
		}
	}
	if text := grading.String(); text != "WARN AT 1 THEN LOG ERROR AT 0.1 THEN QUARANTINE CRITICAL AT 50 THEN FAIL UPDATE" {
		t.Errorf("text %q", text)
	}
	result := Grade(GateResult{Name: "rule"}, grading, 10, 100)
	if result.Passed || result.Severity != SeverityError || result.Action != ActionQuarantine {
		t.Errorf("graded %+v", result)
	}
}

// numberGates are a range gate and an outliers gate over plain integers.
func numberGates() []Gate[int64] {
	return []Gate[int64]{
		{Name: "in_range", Kind: GateRange, Grading: WarnOnly(), Breaks: func(value int64) bool { return value < 0 || value > 50 }},
		{Name: "spikes", Kind: GateOutliers, Grading: WarnOnly(), Factor: 1.5,
			Number: func(value int64) (float64, bool) { return float64(value), true }},
	}
}

// fromScratch measures the two gates over the integrated rows by sorting
// every value, with no running figure.
func fromScratch(held map[int64]int64) (outside, outliers, units int64) {
	var values []float64
	for value, count := range held {
		if value < 0 || value > 50 {
			outside += count
		}
		for range count {
			values = append(values, float64(value))
		}
	}
	if len(values) == 0 {
		return outside, 0, 0
	}
	slices.Sort(values)
	quantile := func(share float64) float64 {
		place := share * float64(len(values)-1)
		below := int(math.Floor(place))
		above := min(below+1, len(values)-1)
		return values[below] + (values[above]-values[below])*(place-float64(below))
	}
	first, third := quantile(0.25), quantile(0.75)
	low, high := first-1.5*(third-first), third+1.5*(third-first)
	for _, value := range values {
		if value < low || value > high {
			outliers++
		}
	}
	return outside, outliers, int64(len(values))
}

// TestNumberGatesMatchAFromScratchCount is the property test of the range
// and outliers figures: random deltas with retractions over several
// epochs, each measured against a count over the integrated table, and
// the figures survive a snapshot and restore.
func TestNumberGatesMatchAFromScratchCount(t *testing.T) {
	random := rand.New(rand.NewPCG(7, 11))
	for trial := range 20 {
		state := newGateState(numberGates())
		held := map[int64]int64{}
		for epoch := range 8 {
			var delta zset.Batch[int64]
			for range random.IntN(30) {
				value := int64(random.IntN(80) - 10)
				if random.IntN(5) == 0 {
					value = int64(random.IntN(2000))
				}
				weight := int64(1)
				if held[value] > 0 && random.IntN(3) == 0 {
					weight = -1
				}
				held[value] += weight
				delta = append(delta, zset.Change[int64]{Row: value, Weight: weight})
			}
			state.apply(delta)
			results := state.measured()
			outside, outliers, units := fromScratch(held)
			if results[0].Failing != outside || results[1].Failing != outliers || results[1].Units != units {
				t.Fatalf("trial %d epoch %d: measured %d outside and %d of %d outliers, want %d, %d of %d",
					trial, epoch, results[0].Failing, results[1].Failing, results[1].Units, outside, outliers, units)
			}
			var saved bytes.Buffer
			if err := writeGateState(&saved, state); err != nil {
				t.Fatal(err)
			}
			restored := newGateState(numberGates())
			if err := readGateState(&saved, restored); err != nil {
				t.Fatal(err)
			}
			restored.apply(nil)
			again := restored.measured()
			if again[0].Failing != outside || again[1].Failing != outliers {
				t.Fatalf("trial %d epoch %d: restored figures measure %d and %d", trial, epoch, again[0].Failing, again[1].Failing)
			}
			state = restored
		}
	}
}

// TestGateStateReadsAnEarlierBlock proves the figures an earlier build
// wrote are read: a gate other than range has no count after its keys.
func TestGateStateReadsAnEarlierBlock(t *testing.T) {
	var block bytes.Buffer
	writer := newStateWriter(&block)
	writer.b[1] = 2
	writer.varint(3) // rows
	writer.count(1)  // gates
	writer.count(0)  // keys of the gate
	if err := writer.close(); err != nil {
		t.Fatal(err)
	}
	reader, err := newStateReader(block.Bytes())
	if err != nil {
		t.Fatal(err)
	}
	state := newGateState([]Gate[int64]{{Name: "rows", Kind: GateRowCount, Grading: WarnOnly(), HasMin: true, Min: 1}})
	if err := state.restore(reader); err != nil {
		t.Fatal(err)
	}
	if err := reader.done(); err != nil {
		t.Fatal(err)
	}
	state.apply(nil)
	if got := state.measured(); got[0].Value != 3 || !got[0].Passed {
		t.Fatalf("measured %+v", got)
	}
}

// TestGateMeasureOverParts proves a measure of a stored table gives the
// same answer however the rows are cut into parts, and leaves out the
// kinds the engine measures.
func TestGateMeasureOverParts(t *testing.T) {
	gates := append(numberGates(), Gate[int64]{Name: "shape", Kind: GateSchema, Grading: WarnOnly()})
	whole := NewGateMeasure(gates)
	whole.Add(zset.Insert[int64](1, 2, 3, 70, 1000))
	parts := NewGateMeasure(gates)
	parts.Add(zset.Insert[int64](1, 2))
	parts.Add(zset.Insert[int64](3, 70, 1000))
	left, right := whole.Results(), parts.Results()
	if len(left) != 2 || left[0].Failing != 2 || left[0].Failing != right[0].Failing || left[1].Failing != right[1].Failing {
		t.Fatalf("whole %+v, in parts %+v", left, right)
	}
	if empty := NewGateMeasure(gates).Results(); len(empty) != 2 || !empty[0].Passed {
		t.Fatalf("an empty table measures %+v", empty)
	}
}
