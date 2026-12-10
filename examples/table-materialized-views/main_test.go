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
	_, second, found := strings.Cut(out.String(), "What the second run changed")
	if !found {
		t.Fatalf("output has no second run:\n%s", out.String())
	}
	for _, want := range []string{
		"  orders=4 customers=3 total=280 average=70.0 smallest=30 largest=120\n",
		"  region=unknown orders=1\n",
		"  id=3 name=Cy region=us\n",
	} {
		if !strings.Contains(out.String(), want) {
			t.Errorf("output has no %q:\n%s", want, out.String())
		}
	}
	for _, want := range []string{
		"  + customer_id=1 orders=3 spent=160\n",
		"  + region=us revenue=280\n",
		"  - id=3 name=Cy region=us\n",
	} {
		if !strings.Contains(second, want) {
			t.Errorf("the second run's changes have no %q:\n%s", want, second)
		}
	}
	// customer 2 had no new order: its row did not change.
	if strings.Contains(second, "customer_id=2") {
		t.Errorf("customer 2 changed in the second run:\n%s", second)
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
