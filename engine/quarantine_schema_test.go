package engine

import (
	"testing"

	"github.com/uhstray-io/stream/row"
)

// TestQuarantineSchemaKeepsDecimals: the quarantine table copies the
// table's columns with their types. A DECIMAL column keeps its precision
// and scale; without them the schema is invalid, and a recompute of a
// table with a DECIMAL column failed when it opened the quarantine.
func TestQuarantineSchemaKeepsDecimals(t *testing.T) {
	stored := row.MustSchema(
		row.Column{Name: "amount", Kind: row.KindDecimal, Precision: 10, Scale: 2, Nullable: true},
		row.Column{Name: "customer", Kind: row.KindString, Nullable: true},
	)
	schema, err := quarantineSchema(stored)
	if err != nil {
		t.Fatal(err)
	}
	index, found := schema.Index("amount")
	if !found {
		t.Fatal("the quarantine schema has no amount column")
	}
	if column := schema.Column(index); column.Kind != row.KindDecimal || column.Precision != 10 || column.Scale != 2 {
		t.Errorf("amount is %+v in the quarantine schema, want DECIMAL(10, 2)", column)
	}
	if !isQuarantineLayout(schema) {
		t.Error("the quarantine schema does not have the quarantine layout")
	}
}
