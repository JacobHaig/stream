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
	_, day2, found := strings.Cut(out.String(), "== Day 2")
	if !found {
		t.Fatalf("output has no day 2:\n%s", out.String())
	}
	for _, want := range []string{
		"page_views (user_id int, page string, day string, seq int)\n  user_id=1 page=/home day=2026-12-01 seq=NULL\n",
		"page_views_slim (user_id int, page string, day string)\n",
		`append: add column "seq" int at 3`,
	} {
		if !strings.Contains(day2, want) {
			t.Errorf("day 2 output has no %q:\n%s", want, day2)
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
