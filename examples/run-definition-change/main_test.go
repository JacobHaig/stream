package main

import (
	"bytes"
	"strings"
	"testing"
)

func TestRun(t *testing.T) {
	var out bytes.Buffer
	if err := run(t.Context(), &out, t.TempDir()); err != nil {
		t.Fatalf("run: %v\n%s", err, out.String())
	}
	_, run2, _ := strings.Cut(out.String(), "== Run 2")
	run2, run3, _ := strings.Cut(run2, "== Run 3")
	for _, want := range []string{
		"big_orders       recompute      definition changed",
		"big_orders_kept  new_data_only  definition changed",
		"big_orders: 2 (recomputed to 1 row; only the difference was written)",
		"  big_orders:\n    - order_id=102 customer_id=2 amount=80\n    - order_id=104 customer_id=3 amount=60\n",
		"  big_orders_kept:\n    (no change)\n",
	} {
		if !strings.Contains(run2, want) {
			t.Errorf("run 2 has no %q:\n%s", want, run2)
		}
	}
	// After the edit, new data uses the new query in both tables.
	want := "  big_orders_kept:\n    + order_id=106 customer_id=3 amount=150\n"
	if !strings.Contains(run3, want) {
		t.Errorf("run 3 has no %q:\n%s", want, run3)
	}
}
