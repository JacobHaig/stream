package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestRun(t *testing.T) {
	workDir, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.Chdir(workDir) })
	var out bytes.Buffer
	if err := run(t.Context(), &out, filepath.Join(t.TempDir(), "shop")); err != nil {
		t.Fatalf("run: %v\n%s", err, out.String())
	}
	second := `
items after %s:
  id=1 customer=Ada item={"sku":"pen","qty":3}
  id=2 customer=Bo item={"sku":"pen","qty":5}
  id=3 customer=Cy item={"sku":"pad","qty":4}

sku_totals after %s:
  sku=pad qty=4 lines=1
  sku=pen qty=8 lines=2
`
	want := `
items after the first batch:
  id=1 customer=Ada item={"sku":"ink","qty":1}
  id=1 customer=Ada item={"sku":"pen","qty":2}
  id=2 customer=Bo item={"sku":"pen","qty":5}

sku_totals after the first batch:
  sku=ink qty=1 lines=1
  sku=pen qty=7 lines=2
` + strings.ReplaceAll(second, "%s", "the second batch") + strings.ReplaceAll(second, "%s", "a full refresh")
	if !strings.HasSuffix(out.String(), want) {
		t.Errorf("output:\n%s\nwant it to end with:%s", out.String(), want)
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
