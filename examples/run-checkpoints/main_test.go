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
	run1, run2, _ := strings.Cut(out.String(), "== Run 2")
	// Run 1 stopped with epoch 4 planned and not committed.
	for _, want := range []string{
		"Checkpoint: last committed epoch 3\n",
		"epoch 4 was planned but not committed",
	} {
		if !strings.Contains(run1, want) {
			t.Errorf("run 1 has no %q:\n%s", want, run1)
		}
	}
	// Run 2 replayed epoch 4 and finished; run checks that every order is
	// in the table exactly once.
	for _, want := range []string{
		"recovered: epoch 4 was planned but not committed",
		"epoch 4 committed: orders +1",
		"Checkpoint: last committed epoch 6\n",
		"Each of the 6 orders is in the table exactly once.",
	} {
		if !strings.Contains(run2, want) {
			t.Errorf("run 2 has no %q:\n%s", want, run2)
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
