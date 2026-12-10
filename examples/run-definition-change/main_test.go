package main

import (
	"bytes"
	"os"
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

// TestStartRemovesItsFolder checks that a run without -dir leaves nothing
// behind: the temporary folder the example made is gone when it returns.
func TestStartRemovesItsFolder(t *testing.T) {
	tmp := t.TempDir()
	t.Setenv("TMPDIR", tmp) // os.MkdirTemp("", ...) reads these
	t.Setenv("TMP", tmp)
	t.Setenv("TEMP", tmp)
	var out bytes.Buffer
	if code := start(&out, "", false); code != 0 {
		t.Fatalf("exit code %d\n%s", code, out.String())
	}
	entries, err := os.ReadDir(tmp)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) > 0 {
		t.Errorf("%d entry left in the temporary folder: %v", len(entries), entries[0].Name())
	}
}
