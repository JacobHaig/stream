package dataflow

import (
	"bytes"
	"cmp"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"

	"github.com/uhstray-io/stream/zset"
)

// amount is a row of the aggregate tests.
type amount struct {
	Group string
	Value float64
}

type groupTotal struct {
	Group string
	Value float64
}

func amountGroup(row amount) string                  { return row.Group }
func amountValue(row amount) float64                 { return row.Value }
func amountInteger(row amount) int64                 { return int64(row.Value) }
func totalOf(group string, total float64) groupTotal { return groupTotal{group, total} }

// sumNodes builds the aggregates that keep an exact sum.
func sumNodes() map[string]Node {
	return map[string]Node{
		"sum of floats": NewGroup(0, amountGroup, SumFloatAgg(amountValue), totalOf),
		"mean":          NewGroup(0, amountGroup, AvgAgg(amountValue), totalOf),
		"sum of integers": NewGroup(0, amountGroup, SumAgg(amountInteger),
			func(group string, total int64) groupTotal { return groupTotal{group, float64(total)} }),
	}
}

// olderSumNodes builds the same aggregates as they were before the sums
// were exact: a rounded or a wrapping total, and no mark on the state.
func olderSumNodes() map[string]Node {
	float := func(result func(float64, int64) (float64, error)) Node {
		return NewGroup(0, amountGroup, Agg[amount, float64, float64]{
			Add:    func(sum float64, row amount, weight int64) float64 { return sum + float64(weight)*row.Value },
			Result: result,
		}, totalOf)
	}
	return map[string]Node{
		"sum of floats": float(func(sum float64, _ int64) (float64, error) { return sum, nil }),
		"mean":          float(func(sum float64, count int64) (float64, error) { return sum / float64(count), nil }),
		"sum of integers": NewGroup(0, amountGroup, Agg[amount, int64, int64]{
			Add:    func(sum int64, row amount, weight int64) int64 { return sum + weight*int64(row.Value) },
			Result: func(sum, _ int64) (int64, error) { return sum, nil },
		}, func(group string, total int64) groupTotal { return groupTotal{group, float64(total)} }),
	}
}

func mustStep(t *testing.T, node Node, changes ...zset.Change[amount]) zset.Batch[groupTotal] {
	t.Helper()
	out, err := node.Step(t.Context(), []any{zset.Batch[amount](changes)})
	if err != nil {
		t.Fatal(err)
	}
	return out.(zset.Batch[groupTotal])
}

// State that older builds wrote holds totals that were already rounded or
// wrapped. It must not load as anything: not as a zero, which gob would make
// of a field it does not find.
func TestOlderSumsAreRefused(t *testing.T) {
	one := zset.Change[amount]{Row: amount{"one", 3}, Weight: 1}
	older := olderSumNodes()
	for name, node := range sumNodes() {
		t.Run(name, func(t *testing.T) {
			writer := older[name]
			mustStep(t, writer, one)
			var full, delta bytes.Buffer
			if err := writer.Snapshot(&full); err != nil {
				t.Fatal(err)
			}
			if err := writer.(deltaNode).snapshotDelta(&delta); err != nil {
				t.Fatal(err)
			}
			if err := node.Restore(&full); !errors.Is(err, ErrStateFormat) {
				t.Errorf("older state gives %v, want ErrStateFormat", err)
			}
			if err := node.(deltaNode).restoreDelta(&delta); !errors.Is(err, ErrStateFormat) {
				t.Errorf("an older delta gives %v, want ErrStateFormat", err)
			}

			// And the other way: an older build refuses the new state.
			mustStep(t, node, one)
			full.Reset()
			if err := node.Snapshot(&full); err != nil {
				t.Fatal(err)
			}
			saved := full.Bytes()
			if err := writer.Restore(bytes.NewReader(saved)); !errors.Is(err, ErrStateFormat) {
				t.Errorf("new state gives an older build %v, want ErrStateFormat", err)
			}
			later := slices.Clone(saved)
			later[1]++
			if err := node.Restore(bytes.NewReader(later)); !errors.Is(err, ErrStateFormat) {
				t.Errorf("state of a later version gives %v, want ErrStateFormat", err)
			}
			if err := node.Restore(bytes.NewReader(saved[:1])); !errors.Is(err, errState) {
				t.Errorf("cut state gives %v, want an error", err)
			}
			if err := node.Restore(bytes.NewReader(saved)); err != nil {
				t.Errorf("its own state: %v", err)
			}
		})
	}
}

// An aggregate that keeps no sum has the state it always had, so a pipeline
// without sums needs no refresh.
func TestOtherAggregatesKeepTheirState(t *testing.T) {
	for name, node := range map[string]Node{
		"count": NewGroup(0, amountGroup, CountAgg[amount](), func(group string, count int64) groupTotal { return groupTotal{group, float64(count)} }),
		"min":   NewGroup(0, amountGroup, MinAgg(amountValue), totalOf),
		"max":   NewGroup(0, amountGroup, MaxAgg(amountValue), totalOf),
	} {
		mustStep(t, node, zset.Change[amount]{Row: amount{"one", 3}, Weight: 1})
		var saved bytes.Buffer
		if err := node.Snapshot(&saved); err != nil {
			t.Fatal(err)
		}
		if unknownMark(saved.Bytes()[0]) {
			t.Errorf("the state of %s starts with the mark %#x", name, saved.Bytes()[0])
		}
	}
}

// The totals of a group are the same bits in whatever order its rows come,
// over however many epochs, with or without restarts in between, with rows
// that come and go again, and when every group has a node of its own, as it
// may when a graph is split over workers.
func TestSumsDependOnlyOnTheRows(t *testing.T) {
	values := []float64{0.1, 0.2, 0.3, 0.7, 1e16, -1e16, 1.25, 1e308, -1e308, 5e-324, 1e-9}
	groups := []string{"one", "two", "three"}
	for seed := range uint64(40) {
		random := rand.New(rand.NewPCG(seed, 3))
		rows := make([]zset.Change[amount], 30)
		for index := range rows {
			rows[index] = zset.Change[amount]{Row: amount{groups[random.IntN(3)], values[random.IntN(len(values))]}, Weight: 1}
		}
		for name, whole := range sumNodes() {
			if name == "sum of integers" {
				continue // 1e308 is no integer
			}
			want := zset.Consolidate(mustStep(t, whole, rows...))

			// Every change gets a place, and a row that goes again does so
			// after it came: no group may have fewer than no rows.
			type placed struct {
				place  float64
				change zset.Change[amount]
			}
			var order []placed
			for _, change := range rows {
				order = append(order, placed{random.Float64(), change})
			}
			for range 20 {
				passing, came := amount{groups[random.IntN(3)], values[random.IntN(len(values))]}, random.Float64()
				order = append(order, placed{came, zset.Change[amount]{Row: passing, Weight: 1}},
					placed{came + (1-came)*random.Float64(), zset.Change[amount]{Row: passing, Weight: -1}})
			}
			slices.SortStableFunc(order, func(left, right placed) int { return cmp.Compare(left.place, right.place) })
			changes := make([]zset.Change[amount], len(order))
			for index := range order {
				changes[index] = order[index].change
			}
			workers := map[string]Node{}
			for _, group := range groups {
				workers[group] = sumNodes()[name]
			}
			var got zset.Batch[groupTotal]
			for len(changes) > 0 {
				size := 1 + random.IntN(len(changes))
				for group, worker := range workers {
					var share []zset.Change[amount]
					for _, change := range changes[:size] {
						if change.Row.Group == group {
							share = append(share, change)
						}
					}
					got = append(got, mustStep(t, worker, share...)...)
					var saved bytes.Buffer
					if err := worker.Snapshot(&saved); err != nil {
						t.Fatal(err)
					}
					workers[group] = sumNodes()[name]
					if err := workers[group].Restore(&saved); err != nil {
						t.Fatal(err)
					}
				}
				changes = changes[size:]
			}
			got = zset.Consolidate(got)
			byGroup := func(left, right zset.Change[groupTotal]) int { return strings.Compare(left.Row.Group, right.Row.Group) }
			slices.SortFunc(got, byGroup)
			slices.SortFunc(want, byGroup)
			if !slices.Equal(got, want) {
				t.Fatalf("seed %d: %s:\n got %v\nwant %v", seed, name, got, want)
			}
		}
	}
}

// integerRow is a row whose sum can leave the range of an int64.
type integerRow struct{ Group, Value int64 }

func integerSums(input NodeID) Node {
	return NewGroup(input, func(row integerRow) int64 { return row.Group }, SumAgg(func(row integerRow) int64 { return row.Value }),
		func(group, total int64) integerRow { return integerRow{group, total} })
}

func TestIntegerSumOverflowNamesTheGroup(t *testing.T) {
	added := func(group, value int64) zset.Change[integerRow] {
		return zset.Change[integerRow]{Row: integerRow{group, value}, Weight: 1}
	}
	node := integerSums(0)
	if _, err := node.Step(t.Context(), []any{zset.Batch[integerRow]{added(7, math.MaxInt64), added(8, 1)}}); err != nil {
		t.Fatal(err)
	}
	_, err := node.Step(t.Context(), []any{zset.Batch[integerRow]{added(8, 1), added(7, 1)}})
	if !errors.Is(err, ErrSumOverflow) {
		t.Fatalf("the sum passed the largest int64 and gave %v", err)
	}
	for _, part := range []string{"group 7", "9223372036854775808"} {
		if !strings.Contains(err.Error(), part) {
			t.Errorf("the error %q does not say %q", err, part)
		}
	}

	// Within one epoch the total may go anywhere, as long as it comes back.
	node = integerSums(0)
	out, err := node.Step(t.Context(), []any{zset.Batch[integerRow]{added(7, math.MaxInt64), added(7, math.MaxInt64), added(7, -math.MaxInt64)}})
	if err != nil {
		t.Fatal(err)
	}
	if want := (zset.Batch[integerRow]{added(7, math.MaxInt64)}); !slices.Equal(out.(zset.Batch[integerRow]), want) {
		t.Errorf("got %v, want %v", out, want)
	}
}

// An epoch read in pieces fails for a sum that is out of range at its end,
// and only then. So whether it fails does not depend on where the pieces
// end.
func TestIntegerSumOverflowInPieces(t *testing.T) {
	const top = math.MaxInt64
	for _, testCase := range []struct {
		name   string
		before []int64 // the epoch before
		pieces [][]integerRow
		want   string // the groups in the end, or the group of the error
	}{
		{"back in the next piece", nil, [][]integerRow{{{1, top}, {1, 5}}, {{1, -5}}}, fmt.Sprint([]integerRow{{1, top}})},
		{"back after two pieces", []int64{top}, [][]integerRow{{{1, 5}}, {{2, 1}}, {{1, -6}}}, fmt.Sprint([]integerRow{{1, top - 1}, {2, 1}})},
		{"back where it was", []int64{top}, [][]integerRow{{{1, 5}}, {{1, -5}}}, fmt.Sprint([]integerRow{{1, top}})},
		{"out in the first piece and not touched again", nil, [][]integerRow{{{1, top}, {1, 5}}, {{2, 1}}}, "group 1"},
		{"out in the last piece", nil, [][]integerRow{{{2, 1}}, {{1, top}, {1, 5}}}, "group 1"},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			graph := NewGraph("pieces", 1)
			source := graph.Add(NewSource[integerRow]("rows", nil, nil))
			table := graph.Add(NewMaterializedView[integerRow](TableConfig{Name: "totals"}, graph.Add(integerSums(source)), nil))
			batch := func(rows []integerRow) zset.Batch[integerRow] {
				var changes zset.Batch[integerRow]
				for _, row := range rows {
					changes = append(changes, zset.Change[integerRow]{Row: row, Weight: 1})
				}
				return changes
			}
			var contents zset.Batch[integerRow]
			keep := func(result *Result) {
				delta, err := batchOf[integerRow](result.Output(table))
				if err != nil {
					t.Fatal(err)
				}
				contents = append(contents, delta...)
			}
			var before []integerRow
			for _, value := range testCase.before {
				before = append(before, integerRow{1, value})
			}
			result, err := graph.Exec(t.Context(), map[NodeID]any{source: batch(before)})
			if err != nil {
				t.Fatal(err)
			}
			keep(result)

			run := graph.StartSplit(map[NodeID]bool{source: true})
			for _, piece := range testCase.pieces {
				if result, err = run.Round(t.Context(), map[NodeID]any{source: batch(piece)}, false); err != nil {
					t.Fatalf("a piece that is not the last gave %v", err)
				}
				keep(result)
			}
			result, err = run.Round(t.Context(), nil, true)
			if strings.HasPrefix(testCase.want, "group") {
				if !errors.Is(err, ErrSumOverflow) || !strings.Contains(err.Error(), testCase.want) {
					t.Fatalf("the epoch gave %v, want an overflow of %s", err, testCase.want)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			keep(result)
			var rows []integerRow
			for _, change := range zset.Consolidate(contents) {
				if change.Weight != 1 {
					t.Errorf("row %v has weight %d", change.Row, change.Weight)
				}
				rows = append(rows, change.Row)
			}
			slices.SortFunc(rows, func(left, right integerRow) int { return int(left.Group - right.Group) })
			if got := fmt.Sprint(rows); got != testCase.want {
				t.Errorf("got %s, want %s", got, testCase.want)
			}

			// A later epoch that is one Step judges its sums again.
			if _, err := graph.Exec(t.Context(), map[NodeID]any{source: batch([]integerRow{{1, top}, {1, top}})}); !errors.Is(err, ErrSumOverflow) {
				t.Errorf("the next epoch gave %v, want an overflow", err)
			}
		})
	}
}
