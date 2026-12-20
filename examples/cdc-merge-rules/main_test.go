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
	if err := run(t.Context(), &out, filepath.Join(t.TempDir(), "league")); err != nil {
		t.Fatalf("run: %v\n%s", err, out.String())
	}
	want := `
players after the first batch:
  id=1 name=Ada joined=2026-01 best=10 games=2 email=ada@old
  id=2 name=Bo joined=2026-02 best=5 games=1 email=bo@mail

players after the second batch:
  id=1 name=Ada joined=2026-01 best=40 games=3 email=ada@new
  id=2 name=Bo joined=2026-02 best=5 games=1 email=bo@mail
  id=3 name=Cy joined=2026-04 best=1 games=1 email=NULL

players after a full refresh:
  id=1 name=Ada joined=2026-01 best=40 games=3 email=ada@new
  id=2 name=Bo joined=2026-02 best=5 games=1 email=bo@mail
  id=3 name=Cy joined=2026-04 best=1 games=1 email=NULL
`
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
