package main

import (
	"bytes"
	"os"
	"strings"
	"testing"
	"time"
)

// TestRun checks that the table falls behind its declared bound, says so
// once at each level, and recovers when the waiting file is read.
func TestRun(t *testing.T) {
	var out bytes.Buffer
	if err := run(t.Context(), &out, t.TempDir(), 30*time.Second); err != nil {
		t.Fatalf("run: %v\n%s", err, out.String())
	}
	text := out.String()
	for _, want := range []string{"freshness_warn:", "freshness_breach:", "freshness_recovered:"} {
		if strings.Count(text, want) != 1 {
			t.Errorf("want exactly one %q line, got %d:\n%s", want, strings.Count(text, want), text)
		}
	}
	// The breach names what is late: the table, and the source it reads.
	if !strings.Contains(text, "orders <- source:order_files") {
		t.Errorf("the breach must name the cause chain:\n%s", text)
	}
	warn := strings.Index(text, "freshness_warn:")
	breach := strings.Index(text, "freshness_breach:")
	recovered := strings.Index(text, "freshness_recovered:")
	if !(warn < breach && breach < recovered) {
		t.Errorf("the levels must be reported in order (warn, breach, recovered):\n%s", text)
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
	if code := start(&out, options{wait: 30 * time.Second}); code != 0 {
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
