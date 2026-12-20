package engine

import (
	"testing"

	"github.com/uhstray-io/stream/row"
)

// TestQuarantineSchemaKeepsTypes: the quarantine table copies the table's
// columns with their full types. A DECIMAL column keeps its precision and
// scale and a nested column its type; without them the schema is invalid,
// and a recompute of such a table failed when it opened the quarantine.
func TestQuarantineSchemaKeepsTypes(t *testing.T) {
	stored := row.MustSchema(
		row.Column{Name: "amount", Kind: row.KindDecimal, Precision: 10, Scale: 2, Nullable: true},
		row.Column{Name: "customer", Kind: row.KindString, Nullable: true},
		row.Column{Name: "tags", Kind: row.KindArray, Nested: "array<string>", Nullable: true},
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
	if index, found := schema.Index("tags"); !found || schema.Column(index).Nested != "array<string>" {
		t.Errorf("tags lost its nested type in the quarantine schema")
	}
	if !isQuarantineLayout(schema) {
		t.Error("the quarantine schema does not have the quarantine layout")
	}
}
