package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// TestRun runs the four days and checks a few lines of the output. The e2e
// tests check that the Go and SQL versions give the same tables every day.
func TestRun(t *testing.T) {
	t.Chdir(t.TempDir()) // run changes the working folder; this restores it
	dir := t.TempDir()
	var out bytes.Buffer
	if err := run(t.Context(), config{dir: dir}, &out); err != nil {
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

	// The data folder holds the edited silver.sql, as after day 3.
	silver, err := os.ReadFile(filepath.Join(dir, "silver.sql"))
	if err != nil || !strings.Contains(string(silver), "WHERE page <> '/health'") {
		t.Errorf("silver.sql in the data folder is not the edited one: %v\n%s", err, silver)
	}
}
