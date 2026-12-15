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
	for _, want := range []string{
		// The column lineage is printed before anything has run.
		"    amount   source:order_files.amount (identity), source:order_files.status (filter)\n",
		"    total    table:sales.paid.amount (aggregation), table:sales.paid.region (group_by)\n",
		`by_region.total rests on:
  source:order_files.amount (aggregation)
  source:order_files.region (group_by)
  source:order_files.status (filter)
`,
		`Columns that depend on order_files.amount:
  table:sales.by_region.total
  table:sales.paid.amount
`,
		// One file per version, each named once.
		`  version 1 (`,
		"      order_files: day-001.json (102 bytes)\n",
		"      order_files: day-002.json (51 bytes)\n",
		"  sales.paid reads source:order_files\n",
		"  sales.by_region reads table:sales.paid\n",
	} {
		if !strings.Contains(out.String(), want) {
			t.Errorf("output has no %q:\n%s", want, out.String())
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
