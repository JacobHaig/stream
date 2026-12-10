package main

import (
	"bytes"
	"os"
	"strings"
	"testing"
	"time"
)

// TestRun runs the pipeline until every file is in (the minute is only a
// limit) and checks that each file was processed.
func TestRun(t *testing.T) {
	var out bytes.Buffer
	if err := run(t.Context(), &out, t.TempDir(), time.Minute); err != nil {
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

// TestStartRemovesItsFolder checks that a run without -dir leaves nothing
// behind: the temporary folder the example made is gone when it returns.
func TestStartRemovesItsFolder(t *testing.T) {
	tmp := t.TempDir()
	t.Setenv("TMPDIR", tmp) // os.MkdirTemp("", ...) reads these
	t.Setenv("TMP", tmp)
	t.Setenv("TEMP", tmp)
	var out bytes.Buffer
	if code := start(&out, "", false, time.Minute); code != 0 {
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
