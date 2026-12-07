package main

import (
	"bytes"
	"strings"
	"testing"
)

// TestRun runs the four days and checks a few lines of the output. The e2e
// tests check every table of every day.
func TestRun(t *testing.T) {
	var out bytes.Buffer
	if err := run(t.Context(), config{dir: t.TempDir()}, &out); err != nil {
		t.Fatalf("run: %v\n%s", err, out.String())
	}
	for _, want := range []string{
		`table page_views: append: add column "seq" int at 3`,
		"page_views         recompute  definition changed",
		"    - user_id=3 page=/health day=2026-12-02 seq=3",
		"    + country=be views=3",
	} {
		if !strings.Contains(out.String(), want) {
			t.Errorf("output has no line %q:\n%s", want, out.String())
		}
	}
}
