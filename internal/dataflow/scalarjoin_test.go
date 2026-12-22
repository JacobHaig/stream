package dataflow

import (
	"bytes"
	"slices"
	"testing"

	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/zset"
)

// Count reads separately from applying the incoming delta.
type watchedOuter struct {
	keyIndex[row.Row, row.Row]
	reads int
}

func (outer *watchedOuter) rows(key row.Row) []zset.Change[row.Row] {
	outer.reads++
	return outer.keyIndex.rows(key)
}
func (outer *watchedOuter) total(key row.Row) int64 {
	outer.reads++
	return outer.keyIndex.total(key)
}

func TestScalarProbeAndDelta(t *testing.T) {
	key := func(row.Row) row.Row { return row.Row{} }
	pair := func(left, right row.Row) row.Row { return row.Concat(left, 1, right) }
	build := func() *JoinNode[row.Row, row.Row, row.Row, row.Row] {
		join := NewJoin(LeftJoin, 0, 1, key, key, pair, func(left row.Row) row.Row { return left }, nil)
		join.ScalarRight()
		return join
	}
	join := build()
	outer := &watchedOuter{keyIndex: join.left}
	join.left = outer
	step := func(left, right zset.Batch[row.Row]) zset.Batch[row.Row] {
		out, err := join.Step(t.Context(), []any{left, right})
		if err != nil {
			t.Fatal(err)
		}
		return out.(zset.Batch[row.Row])
	}
	first, second := row.Make(row.Int(1)), row.Make(row.Int(2))
	old, next := row.Make(row.Int(3)), row.Make(row.Int(4))
	step(zset.Batch[row.Row]{{Row: first, Weight: 2}}, zset.Batch[row.Row]{{Row: old, Weight: 1}})
	outer.reads = 0
	step(nil, nil)
	step(zset.Batch[row.Row]{{Row: second, Weight: 1}}, nil)
	if outer.reads != 0 {
		t.Fatalf("unchanged scalar read the outer index %d times", outer.reads)
	}
	var delta bytes.Buffer
	if err := join.snapshotDelta(&delta); err != nil {
		t.Fatal(err)
	}
	join = build()
	if err := join.restoreDelta(&delta); err != nil {
		t.Fatal(err)
	}
	outer = &watchedOuter{keyIndex: join.left}
	join.left = outer
	got := step(nil, zset.Batch[row.Row]{{Row: old, Weight: -1}, {Row: next, Weight: 1}})
	want := zset.Batch[row.Row]{
		{Row: pair(first, old), Weight: -2}, {Row: pair(first, next), Weight: 2},
		{Row: pair(second, old), Weight: -1}, {Row: pair(second, next), Weight: 1},
	}
	if outer.reads != 1 || !slices.Equal(got, want) {
		t.Fatalf("replacement read outer index %d times and produced %v, want one read and %v", outer.reads, got, want)
	}
}

func TestSemiJoinPassIf(t *testing.T) {
	key := func(value int) int { return value % 10 }
	for _, residual := range []bool{false, true} {
		join := NewSemiJoin(false, 0, 1, key, key)
		join.PassIf(func(value int) bool { return value > 10 })
		if residual {
			join.WithMatch(func(left, right int) bool { return left == right })
		}
		step := func(left, right, want zset.Batch[int]) {
			result, err := join.Step(t.Context(), []any{left, right})
			if err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(result.(zset.Batch[int]), want) {
				t.Fatalf("residual %t: got %v, want %v", residual, result, want)
			}
		}
		step(zset.Batch[int]{{Row: 1, Weight: 2}, {Row: 11, Weight: 3}, {Row: 2, Weight: 1}}, zset.Batch[int]{{Row: 1, Weight: 2}}, zset.Batch[int]{{Row: 11, Weight: 3}, {Row: 1, Weight: 2}})
		if join.left.total(1) != 2 {
			t.Fatal("the index retained a row that already passed")
		}
		step(nil, zset.Batch[int]{{Row: 1, Weight: -2}}, zset.Batch[int]{{Row: 1, Weight: -2}})
		step(zset.Batch[int]{{Row: 11, Weight: -3}}, nil, zset.Batch[int]{{Row: 11, Weight: -3}})
	}
}

// The initial bag must have the same order as replay, even after removing
// a row, which moves the last entry into its slot.
func TestScalarInitialBag(t *testing.T) {
	key := func(row.Row) row.Row { return row.Row{} }
	pair := func(left, right row.Row) row.Row { return row.Concat(left, 1, right) }
	build := func() *JoinNode[row.Row, row.Row, row.Row, row.Row] {
		join := NewJoin(LeftJoin, 0, 1, key, key, pair, func(left row.Row) row.Row { return left }, nil)
		join.ScalarRight()
		return join
	}
	live, restored := build(), build()
	rows := make(zset.Batch[row.Row], 2*replayParallel)
	for index := range rows {
		rows[index] = zset.Change[row.Row]{Row: row.Make(row.Int(int64(index % replayParallel))), Weight: 1}
	}
	value := func(number int64, weight int64) zset.Change[row.Row] {
		return zset.Change[row.Row]{Row: row.Make(row.Int(number)), Weight: weight}
	}
	live.stepScalar(rows, zset.Batch[row.Row]{value(3, 1)})
	var delta bytes.Buffer
	if err := live.snapshotDelta(&delta); err != nil {
		t.Fatal(err)
	}
	if err := restored.restoreDelta(&delta); err != nil {
		t.Fatal(err)
	}
	if changed, dropped := live.StateChanges(); changed != 2 || dropped != 0 {
		t.Fatalf("changed %d, dropped %d", changed, dropped)
	}
	replace := func(join *JoinNode[row.Row, row.Row, row.Row, row.Row]) zset.Batch[row.Row] {
		join.stepScalar(zset.Batch[row.Row]{value(12, -2)}, nil)
		return join.stepScalar(nil, zset.Batch[row.Row]{value(3, -1), value(4, 1)})
	}
	got, want := replace(live), replace(restored)
	if len(got) != 2*(replayParallel-1) || !slices.Equal(got, want) {
		t.Fatalf("initial bag and replay differ after deletion: %d changes, want %d", len(got), len(want))
	}
}
