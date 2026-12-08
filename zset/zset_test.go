package zset_test

import (
	"maps"
	"reflect"
	"testing"

	"github.com/uhstray-io/stream/zset"
)

func TestConsolidateKeepsFirstOrderAndDropsZeros(t *testing.T) {
	b := zset.Batch[string]{{Row: "b", Weight: 1}, {Row: "a", Weight: 2}, {Row: "b", Weight: -1}, {Row: "c", Weight: 1}, {Row: "a", Weight: 1}, {Row: "d", Weight: 0}}
	got := zset.Consolidate(b)
	want := zset.Batch[string]{{Row: "a", Weight: 3}, {Row: "c", Weight: 1}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("Consolidate = %v, want %v", got, want)
	}
	if b[0] != (zset.Change[string]{Row: "b", Weight: 1}) {
		t.Fatal("Consolidate modified its input")
	}
}

func TestConsolidateBy(t *testing.T) {
	type row struct{ K, V int }
	b := zset.Batch[row]{{Row: row{1, 10}, Weight: 1}, {Row: row{2, 20}, Weight: 1}, {Row: row{1, 11}, Weight: 1}}
	got := zset.ConsolidateBy(b, func(r row) int { return r.K })
	want := zset.Batch[row]{{Row: row{1, 10}, Weight: 2}, {Row: row{2, 20}, Weight: 1}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("ConsolidateBy = %v, want %v", got, want)
	}
}

func TestIntegrateAndDiff(t *testing.T) {
	m := map[string]int64{}
	zset.Integrate(m, zset.Insert("a", "b", "a"))
	zset.Integrate(m, zset.Delete("b"))
	if want := map[string]int64{"a": 2}; !maps.Equal(m, want) {
		t.Fatalf("Integrate = %v, want %v", m, want)
	}
	to := map[string]int64{"a": 1, "c": 1}
	d := zset.Diff(m, to)
	zset.Integrate(m, d)
	if !maps.Equal(m, to) {
		t.Fatalf("from + Diff(from, to) = %v, want %v", m, to)
	}
}

func TestHelpers(t *testing.T) {
	b := zset.Update("old", "new")
	if !zset.HasRetractions(b) || zset.HasRetractions(zset.Insert("x")) {
		t.Fatal("HasRetractions")
	}
	if got := zset.Add(b, zset.Negate(b)); len(got) != 0 {
		t.Fatalf("b + -b = %v, want empty", got)
	}
	if !zset.Equal(zset.Scale(zset.Insert("x"), 3), zset.Batch[string]{{Row: "x", Weight: 3}}) {
		t.Fatal("Scale")
	}
	if got := zset.Concat(zset.Insert("x"), nil, zset.Insert("y")); got.Len() != 2 {
		t.Fatalf("Concat = %v", got)
	}
	n := 0
	for range zset.Insert(1, 2, 3).Rows() {
		n++
	}
	if n != 3 {
		t.Fatal("Rows")
	}
	if got := zset.FromMap(map[int]int64{1: 2}); !zset.Equal(got, zset.Batch[int]{{Row: 1, Weight: 2}}) {
		t.Fatalf("FromMap = %v", got)
	}
}
