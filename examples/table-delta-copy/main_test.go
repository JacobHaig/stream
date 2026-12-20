package main

import (
	"bytes"
	"os"
	"strings"
	"testing"
)

func TestRun(t *testing.T) {
	t.Chdir(t.TempDir()) // run changes the working folder; this restores it
	var out bytes.Buffer
	if err := run(t.Context(), &out, t.TempDir()); err != nil {
		t.Fatalf("run: %v\n%s", err, out.String())
	}
	for _, want := range []string{
		"Day 3:\n  order_events     10 rows, the same in its Delta copy (3 Delta versions)\n",
		"  orders           4 rows, the same in its Delta copy (3 Delta versions)\n",
		"order_id=3 customer=cy status=shipped amount=12345678.95 ",
		"revenue_per_day_delta:\n  ship_on=2026-12-20 revenue=19.99 orders=1\n  ship_on=2026-12-22 revenue=12345775.45 orders=3\n",
		"status_counts_delta:\n  status=placed express=true _weight=2\n",
	} {
		if !strings.Contains(out.String(), want) {
			t.Errorf("output has no %q:\n%s", want, out.String())
		}
	}
	if strings.Contains(out.String(), "order_id=2 ") || strings.Contains(out.String(), "order_id=4 ") {
		t.Errorf("a cancelled order is still in the copy of orders:\n%s", out.String())
	}
}

// TestStartRemovesItsFolder checks that a run without -dir leaves nothing
// behind: the temporary folder the example made is gone when it returns.
func TestStartRemovesItsFolder(t *testing.T) {
	t.Chdir(t.TempDir()) // the example changes the working folder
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
