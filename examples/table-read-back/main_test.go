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
		"Schema: id int, name string, region string, email string\n",
		"  id=2 name=Bo region=eu email=bo@example.com\n",
		"Preview (table.RowPreview, 2 rows of 3, version 2):\n",
		"  version 1: +3 -0 rows, 3 rows in all (pipeline crm, epoch 1)\n",
		"  version 2: +1 -1 rows, 3 rows in all (pipeline crm, epoch 2)\n",
		"  from version 1: id int, name string, region string\n",
		`Changes since the first batch (table.Rows):
  - id=2 name=Bo region=us email=NULL
  + id=2 name=Bo region=eu email=bo@example.com
`,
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
