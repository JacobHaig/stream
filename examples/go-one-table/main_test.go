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
	want := `
orders:
  order_id=101 customer_id=1 amount=120
  order_id=102 customer_id=2 amount=80
  order_id=103 customer_id=1 amount=30
`
	if !strings.HasSuffix(out.String(), want) {
		t.Errorf("output:\n%s\nwant it to end with:%s", out.String(), want)
	}
}

// TestRunRefusesUsedFolder checks that -dir must be new or empty.
func TestRunRefusesUsedFolder(t *testing.T) {
	dir := t.TempDir()
	if err := run(t.Context(), &bytes.Buffer{}, dir); err != nil {
		t.Fatal(err)
	}
	err := run(t.Context(), &bytes.Buffer{}, dir)
	if err == nil || !strings.Contains(err.Error(), "not empty") {
		t.Fatalf("second run in the same folder: got %v, want a 'not empty' error", err)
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
