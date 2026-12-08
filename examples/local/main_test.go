package main

import (
	"bytes"
	"strings"
	"testing"
)

// TestRun runs the local example in a temporary folder and checks a few lines
// of its output. The e2e tests check every table in detail.
func TestRun(t *testing.T) {
	var out bytes.Buffer
	if err := run(t.Context(), config{dir: t.TempDir()}, &out); err != nil {
		t.Fatalf("run: %v\n%s", err, out.String())
	}
	for _, want := range []string{
		"analytics  completed",
		"region=us revenue=80",
		"+ order_id=106 customer_id=3 amount=150",
		"+ region=us revenue=230",
	} {
		if !strings.Contains(out.String(), want) {
			t.Errorf("output has no line %q:\n%s", want, out.String())
		}
	}
}

// TestRunRefusesUsedFolder checks that -dir must be new or empty.
func TestRunRefusesUsedFolder(t *testing.T) {
	dir := t.TempDir()
	if err := run(t.Context(), config{dir: dir}, &bytes.Buffer{}); err != nil {
		t.Fatal(err)
	}
	err := run(t.Context(), config{dir: dir}, &bytes.Buffer{})
	if err == nil || !strings.Contains(err.Error(), "not empty") {
		t.Fatalf("second run in the same folder: got %v, want a 'not empty' error", err)
	}
}
