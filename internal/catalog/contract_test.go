package catalog_test

import (
	"testing"

	"github.com/uhstray-io/stream/internal/catalog"
	"github.com/uhstray-io/stream/lineage"
	"github.com/uhstray-io/stream/plan"
	"github.com/uhstray-io/stream/row"
)

// promise is a contract on one column, with declared keys when given.
func promise(keys ...string) *plan.Contract {
	return &plan.Contract{Columns: []plan.ContractColumn{{Name: "id", Kind: row.KindInt}}, Keys: keys}
}

// Each table version maps to the newest contract recorded before it, also
// when the contract was withdrawn, declared again, or the table's versions
// started over.
func TestContractInForce(t *testing.T) {
	store := catalog.Open(t.TempDir())
	ref := lineage.TableRef("shop", "orders")
	record := func(contract *plan.Contract, after int64, wantCompatibility string) {
		t.Helper()
		got, wrote, err := store.RecordContract(t.Context(), ref, contract, after)
		if err != nil {
			t.Fatal(err)
		}
		if wrote != (wantCompatibility != "") {
			t.Fatalf("recording after version %d wrote %v: %+v", after, wrote, got)
		}
		if wrote && got.Compatibility != wantCompatibility {
			t.Errorf("recording after version %d is %q, want %q", after, got.Compatibility, wantCompatibility)
		}
	}
	inForce := func(want map[int64]string) {
		t.Helper()
		history, _, err := store.ReadContracts(t.Context(), ref)
		if err != nil {
			t.Fatal(err)
		}
		if history.Table != ref {
			t.Errorf("the history is of %s, want %s", history.Table, ref)
		}
		for version, contract := range want {
			got := ""
			if found, declared := history.InForce(version); declared {
				got = found.Version.String()
			}
			if got != contract {
				t.Errorf("version %d is under contract %q, want %q", version, got, contract)
			}
		}
	}

	record(nil, 3, "") // a table that never declared one leaves no record
	record(promise(), 3, catalog.CompatibilityInitial)
	record(promise(), 5, "") // a restart
	record(promise("id"), 6, catalog.CompatibilityCompatible)
	record(nil, 8, catalog.CompatibilityWithdrawn)
	record(nil, 9, "")
	record(promise("id"), 10, catalog.CompatibilityUnchanged)
	inForce(map[int64]string{3: "", 4: "1.0", 6: "1.0", 7: "1.1", 8: "1.1", 9: "", 10: "", 11: "1.1"})

	// A new declared number is a new version, though it promises the same.
	renumbered := promise("id")
	renumbered.Version = plan.ContractVersion{Major: 4}
	record(renumbered, 12, catalog.CompatibilityUnchanged)
	inForce(map[int64]string{12: "1.1", 13: "4.0"})

	// The table was dropped and starts again at version 1.
	record(renumbered, 0, catalog.CompatibilityUnchanged)
	inForce(map[int64]string{1: "4.0", 7: "4.0"})
}

// A contract history is not a table descriptor: the catalog lists the table
// once. It is keyed by a table's lineage reference, so a source is refused.
func TestContractHistoryIsNotATable(t *testing.T) {
	store := catalog.Open(t.TempDir())
	if _, err := store.WriteEntry(t.Context(), catalog.Entry{Schema: "shop", Name: "orders"}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := store.RecordContract(t.Context(), lineage.TableRef("shop", "orders"), promise(), 0); err != nil {
		t.Fatal(err)
	}
	_, entries, err := store.Read(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 || entries[0].Name != "orders" {
		t.Errorf("the catalog lists %+v, want orders once", entries)
	}
	if _, _, err := store.RecordContract(t.Context(), lineage.SourceRef("orders"), promise(), 0); err == nil {
		t.Error("a source was given a contract history")
	}
}
