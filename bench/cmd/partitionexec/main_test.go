package main

import (
	"bytes"
	"strings"
	"testing"
)

// TestVariantsMakeTheSameTables runs every variant once, small, and checks
// what makes a comparison of them mean something.
func TestVariantsMakeTheSameTables(t *testing.T) {
	small := settings{Slots: 8, Fill: 600, Rows: 300, Epochs: 2, Customers: 50, Regions: 7, Hot: 10, Seed: 1}
	var variants []settings
	var measured [][]trial
	for _, variant := range []settings{{Variant: "graph", Partitions: 2}, {Variant: "parts", Partitions: 1},
		{Variant: "parts", Partitions: 2}, {Variant: "parts", Partitions: 2, Store: true}} {
		work := small
		work.Variant, work.Partitions, work.Store = variant.Variant, variant.Partitions, variant.Store
		got, err := measure(t.Context(), work)
		if err != nil {
			t.Fatal(err)
		}
		if got.Wall <= 0 || got.Changes < 3*300 {
			t.Errorf("%+v measured %+v", work, got)
		}
		if variant.Variant == "parts" && (got.Operator <= 0 || got.Sent < 2*2*300 || got.Busiest > got.busy()) {
			t.Errorf("%+v measured %+v", work, got)
		}
		if work.Store != (got.Tables > 0 && got.State > 0) || got.Read+got.Tables+got.State > got.Wall {
			t.Errorf("%+v measured %+v", work, got)
		}
		variants, measured = append(variants, work), append(measured, []trial{got})
		if got.Checksum != measured[0][0].Checksum {
			t.Errorf("%+v made other tables than one graph", work)
		}
	}
	other := small
	other.Variant, other.Partitions, other.Seed = "parts", 1, 2
	if got, err := measure(t.Context(), other); err != nil || got.Checksum == measured[0][0].Checksum {
		t.Errorf("another input has the same checksum: %v", err)
	}
	if ownResident() > 0 {
		other.MaxMemory = 1
		if _, err := measure(t.Context(), other); err == nil {
			t.Error("a trial with more than 1 MiB did not stop")
		}
	}
	var out bytes.Buffer
	report(&out, append([]settings{{Variant: "graph", Partitions: 1, Epochs: 2}}, variants[:3]...), append([][]trial{measured[0]}, measured[:3]...))
	if text := out.String(); !strings.Contains(text, "graph-2") || !strings.Contains(text, "parts-1") || strings.Contains(text, "NaN") || strings.Contains(text, "Inf") {
		t.Errorf("the report is\n%s", text)
	}
}

func TestMiddle(t *testing.T) {
	wall := func(got trial) float64 { return float64(got.Wall) }
	if got := middle([]trial{{Wall: 9}, {Wall: 1}, {Wall: 4}}, wall); got != 4 {
		t.Errorf("the median of three is %v", got)
	}
	if got := middle([]trial{{Wall: 9}, {Wall: 1}, {Wall: 4}, {Wall: 6}}, wall); got != 5 {
		t.Errorf("the median of four is %v", got)
	}
}
