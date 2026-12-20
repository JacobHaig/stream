package inspect_test

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/uhstray-io/stream/inspect"
	"github.com/uhstray-io/stream/plan"
	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/table"
	"github.com/uhstray-io/stream/zset"
)

var customerSchema = row.MustSchema(
	row.Column{Name: "id", Kind: row.KindInt, Nullable: true},
	row.Column{Name: "name", Kind: row.KindString, Nullable: true},
	row.Column{Name: "city", Kind: row.KindString, Nullable: true})

func customer(key int64, name, city string) row.Row {
	return row.Make(row.Int(key), row.String(name), row.String(city))
}

// writeCustomers writes 3,000 customers as version 1, and as version 2:
// 100 customers moved city, 50 left, 70 joined, one id is taken twice, and
// the rest are unchanged.
func writeCustomers(t *testing.T, location string) {
	t.Helper()
	writer, err := table.OpenWriter(t.Context(), location, table.WriterID{Pipeline: "crm", Table: "customers"})
	if err != nil {
		t.Fatal(err)
	}
	var first zset.Batch[row.Row]
	for key := range int64(3000) {
		first = append(first, zset.Change[row.Row]{Row: customer(key, fmt.Sprint("name ", key), "Oslo"), Weight: 1})
	}
	if _, _, err := writer.CommitRows(t.Context(), 1, customerSchema, first); err != nil {
		t.Fatal(err)
	}
	var second zset.Batch[row.Row]
	for key := range int64(100) { // moved
		second = append(second,
			zset.Change[row.Row]{Row: customer(key, fmt.Sprint("name ", key), "Oslo"), Weight: -1},
			zset.Change[row.Row]{Row: customer(key, fmt.Sprint("name ", key), "Bergen"), Weight: 1})
	}
	for key := int64(100); key < 150; key++ { // left
		second = append(second, zset.Change[row.Row]{Row: customer(key, fmt.Sprint("name ", key), "Oslo"), Weight: -1})
	}
	for key := int64(3000); key < 3070; key++ { // joined
		second = append(second, zset.Change[row.Row]{Row: customer(key, fmt.Sprint("name ", key), "Tromsø"), Weight: 1})
	}
	// id 2999 is taken by a second customer.
	second = append(second, zset.Change[row.Row]{Row: customer(2999, "someone else", "Oslo"), Weight: 1})
	if _, _, err := writer.CommitRows(t.Context(), 2, customerSchema, second); err != nil {
		t.Fatal(err)
	}
}

func TestCompareVersionsByKey(t *testing.T) {
	location := t.TempDir() + "/customers"
	writeCustomers(t, location)
	diff, err := inspect.CompareVersions(t.Context(), location, 1, 2, inspect.DiffOptions{Key: []string{"id"}, KeySource: inspect.KeyContract, Sample: 5})
	if err != nil {
		t.Fatal(err)
	}
	want := inspect.DiffCounts{Match: 3000 - 100 - 50 - 1, Changed: 100, Missing: 50, Extra: 70, Duplicate: 1, DuplicateTo: 1}
	if diff.Counts != want {
		t.Fatalf("counts = %+v, want %+v", diff.Counts, want)
	}
	if diff.FromRows != 3000 || diff.ToRows != 3000-50+70+1 || diff.KeySource != inspect.KeyContract {
		t.Fatalf("rows %d and %d, key source %q", diff.FromRows, diff.ToRows, diff.KeySource)
	}
	if len(diff.Samples.Changed) != 5 || len(diff.Samples.Missing) != 5 || len(diff.Samples.Extra) != 5 || len(diff.Samples.Duplicate) != 1 {
		t.Fatalf("sample sizes: %d changed, %d missing, %d extra, %d duplicate",
			len(diff.Samples.Changed), len(diff.Samples.Missing), len(diff.Samples.Extra), len(diff.Samples.Duplicate))
	}
	change := diff.Samples.Changed[0]
	if string(change.Key[0]) != "0" || strings.Join(change.Columns, ",") != "city" ||
		string(change.Before[2]) != `"Oslo"` || string(change.After[2]) != `"Bergen"` {
		t.Fatalf("first change = %s", asJSON(t, change))
	}
	if string(diff.Samples.Missing[0].Key[0]) != "100" || string(diff.Samples.Extra[0].Key[0]) != "3000" {
		t.Fatalf("samples are not in key order: %s", asJSON(t, diff.Samples))
	}
	if duplicate := diff.Samples.Duplicate[0]; string(duplicate.Key[0]) != "2999" || duplicate.FromRows != 1 || duplicate.ToRows != 2 {
		t.Fatalf("duplicate = %s", asJSON(t, duplicate))
	}
}

// With no key, whole rows are compared: a changed row is one missing and
// one extra row.
func TestCompareVersionsByWholeRow(t *testing.T) {
	location := t.TempDir() + "/customers"
	writeCustomers(t, location)
	diff, err := inspect.CompareVersions(t.Context(), location, 1, 2, inspect.DiffOptions{})
	if err != nil {
		t.Fatal(err)
	}
	want := inspect.DiffCounts{Match: 3000 - 100 - 50, Missing: 150, Extra: 171}
	if diff.Counts != want || diff.KeySource != inspect.KeyWholeRow || strings.Join(diff.Key, ",") != "id,name,city" {
		t.Fatalf("counts = %+v, key %v from %q", diff.Counts, diff.Key, diff.KeySource)
	}
}

func TestCompareVersionsErrors(t *testing.T) {
	location := t.TempDir() + "/customers"
	writeCustomers(t, location)
	if _, err := inspect.CompareVersions(t.Context(), location, 1, 2, inspect.DiffOptions{Key: []string{"nope"}}); err == nil ||
		!strings.Contains(err.Error(), "nope is not a column") {
		t.Fatalf("unknown key column: %v", err)
	}
	if _, err := inspect.CompareVersions(t.Context(), location, 1, 7, inspect.DiffOptions{}); err == nil ||
		!strings.Contains(err.Error(), "version 7 does not exist") {
		t.Fatalf("missing version: %v", err)
	}
}

func TestTableKey(t *testing.T) {
	contract := &plan.Table{Contract: &plan.Contract{Keys: []string{"id"}}, CDC: &plan.CDC{Keys: []string{"other"}}}
	history := &plan.Table{Kind: plan.AutoCDCHistory, CDC: &plan.CDC{Keys: []string{"id"}}}
	for _, check := range []struct {
		definition *plan.Table
		keys       string
		source     string
	}{
		{contract, "id", inspect.KeyContract},
		{history, "id," + plan.StartAtColumn, inspect.KeyAutoCDC},
		{&plan.Table{}, "", ""},
		{nil, "", ""},
	} {
		keys, source := inspect.TableKey(check.definition)
		if strings.Join(keys, ",") != check.keys || source != check.source {
			t.Errorf("TableKey = %v from %q, want %s from %q", keys, source, check.keys, check.source)
		}
	}
}

func asJSON(t *testing.T, value any) string {
	t.Helper()
	data, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	return string(data)
}
