package main

import (
	"bytes"
	"os"
	"strings"
	"testing"
	"time"
)

// TestRun runs the pipeline until every file is in (the minute is only a
// limit) and checks that every order was processed exactly once, the file
// written in pieces included.
func TestRun(t *testing.T) {
	var out bytes.Buffer
	err := run(t.Context(), &out, t.TempDir(), 30*time.Second, 50*time.Millisecond, 200*time.Millisecond)
	if err != nil {
		t.Fatalf("run: %v\n%s", err, out.String())
	}
	want := `
spend_per_customer:
  customer_id=1 spent=150
  customer_id=2 spent=100
  customer_id=3 spent=210
`
	if !strings.HasSuffix(out.String(), want) {
		t.Errorf("output:\n%s\nwant it to end with:%s", out.String(), want)
	}
	for _, line := range []string{"wrote batch-3.jsonl", "closed batch-slow.jsonl"} {
		if !strings.Contains(out.String(), line) {
			t.Errorf("output has no %q line:\n%s", line, out.String())
		}
	}
	// The file written in pieces must be read whole: both of its orders
	// are in the table.
	for _, line := range []string{"order_id=105", "order_id=106"} {
		if !strings.Contains(out.String(), line) {
			t.Errorf("the file written in pieces lost %s:\n%s", line, out.String())
		}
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
	if code := start(&out, "", false, 30*time.Second, 50*time.Millisecond, 200*time.Millisecond); code != 0 {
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
