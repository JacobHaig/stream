package main

import (
	"bytes"
	"os"
	"strings"
	"testing"
)

// TestRun runs the example and checks what it is there to show: the
// budgeted pipeline stops after the epoch that passes its limit, a new
// service finds it still paused, and once it is resumed both pipelines
// hold the same rows.
func TestRun(t *testing.T) {
	var out bytes.Buffer
	if err := run(t.Context(), &out, t.TempDir()); err != nil {
		t.Fatalf("run: %v\n%s", err, out.String())
	}
	got := out.String()
	for _, want := range []string{
		"budgeted  paused",
		"rows_per_epoch 9/2 paused",
		"(held by rows_per_epoch)",
		"it still holds the 6 orders",
		"committed exactly what the plain one did",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("output has no %q:\n%s", want, got)
		}
	}
	// The pipeline with no budget is not measured at all.
	if !strings.Contains(got, "plain     idle     no budget") {
		t.Errorf("the unbudgeted pipeline was measured:\n%s", got)
	}
	// Both tables are the same at the end.
	want := `  budgeted spend_per_customer:
    customer_id=1 spent=150
    customer_id=2 spent=100
    customer_id=3 spent=210
`
	if !strings.Contains(got, want) {
		t.Errorf("output:\n%s\nwant it to contain:\n%s", got, want)
	}
}

// TestStartRemovesItsFolder checks that a run without -dir leaves nothing
// behind.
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
