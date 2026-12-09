package main

import (
	"bytes"
	"strings"
	"testing"
	"time"
)

// TestRun runs the pipeline for a short time and checks that every file
// that arrived while it ran was processed.
func TestRun(t *testing.T) {
	var out bytes.Buffer
	if err := run(t.Context(), &out, t.TempDir(), 1500*time.Millisecond); err != nil {
		t.Fatalf("run: %v\n%s", err, out.String())
	}
	want := `
spend_per_customer:
  customer_id=1 spent=150
  customer_id=2 spent=100
  customer_id=3 spent=150
`
	if !strings.HasSuffix(out.String(), want) {
		t.Errorf("output:\n%s\nwant it to end with:%s", out.String(), want)
	}
	if !strings.Contains(out.String(), "wrote batch-3.jsonl") || !strings.Contains(out.String(), "epoch 1: orders +2 -0") {
		t.Errorf("output has no file or epoch lines:\n%s", out.String())
	}
}
