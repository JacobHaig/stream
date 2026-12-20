package dataflow

import (
	"fmt"
	"testing"

	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/zset"
)

// TestGatesFollowTheStoredRows: gates take over the rows a table holds, in
// any number of parts, and follow what it commits from there. A message names
// a key that the epoch duplicated, and not one that was there before.
func TestGatesFollowTheStoredRows(t *testing.T) {
	schema := row.MustSchema(row.Column{Name: "id", Kind: row.KindInt})
	id := func(number int64) row.Row { return row.Make(row.Int(number)) }
	inner := NewMaterializedView[row.Row](TableConfig{Name: "kept"}, 0, nil)
	inner.SetGates([]Gate[row.Row]{
		RowCountGate[row.Row]("rows", WarnOnly(), 0, 0, false, false),
		UniqueGate("one", WarnOnly(), []string{"id"}, func(stored row.Row) (string, bool) { return stored.Encoding(), true },
			func(key string) string { return fmt.Sprint(row.FromEncoding(key)) }),
	})
	kept := NewRowTable(inner, []*row.Schema{schema}, schema, func(in []*row.Schema) *row.Schema { return in[0] }, "")
	check := func(what string, rows, shared int64, detail string) {
		t.Helper()
		got := kept.Gates()
		if len(got) != 2 || got[0].Value != rows || got[1].Value != shared || got[1].Detail != detail {
			t.Fatalf("%s: measured %+v, want %d rows, %d shared keys and %q", what, got, rows, shared, detail)
		}
	}
	step := func(changes zset.Batch[row.Row]) {
		t.Helper()
		if _, err := kept.Step(t.Context(), []any{RowBatch{Schema: schema, Rows: changes}}); err != nil {
			t.Fatal(err)
		}
	}
	if kept.KeepsState() || !kept.Gated() || !kept.Stateful() {
		t.Error("the figures of gates are the only state of this table")
	}
	step(zset.Insert(id(8), id(8), id(9))) // the history, which the table does not hold
	for range 2 {                          // measuring again forgets what was measured
		if err := kept.MeasureStored(func(visit func(zset.Batch[row.Row]) error) error {
			for _, part := range []zset.Batch[row.Row]{zset.Insert(id(1), id(2)), zset.Insert(id(2), id(3))} {
				if err := visit(part); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		check("stored", 4, 1, "")
	}
	step(zset.Concat(zset.Insert(id(3)), zset.Delete(id(7), id(1))))
	check("the epoch", 3, 2, "first duplicate key (3) <nil>")
	kept.LeftOut(zset.Delete(id(7))) // it never held it
	check("what it commits", 4, 2, "first duplicate key (3) <nil>")
	step(zset.Insert(id(7)))
	check("the next epoch", 5, 2, "")
}
