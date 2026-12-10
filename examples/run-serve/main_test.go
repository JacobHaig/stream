package main

import (
	"bytes"
	"os"
	"strings"
	"testing"
)

// TestRun serves the project on a free port (never 8080 or 8081), drops the
// file, and checks the updates and rows the API reports.
func TestRun(t *testing.T) {
	t.Chdir(t.TempDir()) // run changes the working folder; this restores it
	var out bytes.Buffer
	opts := options{dir: t.TempDir(), addr: "127.0.0.1:0"}
	if err := run(t.Context(), &out, opts); err != nil {
		t.Fatalf("run: %v\n%s", err, out.String())
	}
	// reports runs after ingest's update (cause upstream), unless its own
	// 500 ms check sees the new table version first (cause new_data):
	// which comes first is a matter of timing. The tests of schedule check
	// the wake-up itself.
	if !strings.Contains(out.String(), "  reports: update 2, cause upstream, completed\n") &&
		!strings.Contains(out.String(), "  reports: update 2, cause new_data, completed\n") {
		t.Errorf("output has no completed second update of reports:\n%s", out.String())
	}
	for _, want := range []string{
		"  ingest: update 2, cause new_data, completed\n",
		"  customer_id=1 spent=150\n  customer_id=2 spent=80\n",
		"Stopped.\n",
	} {
		if !strings.Contains(out.String(), want) {
			t.Errorf("output has no %q:\n%s", want, out.String())
		}
	}
}

// TestStartRemovesItsFolder checks that a run without -dir leaves nothing
// behind: the temporary folder the example made is gone when it returns.
func TestStartRemovesItsFolder(t *testing.T) {
	t.Chdir(t.TempDir()) // the example changes the working folder
	tmp := t.TempDir()
	t.Setenv("TMPDIR", tmp) // os.MkdirTemp("", ...) reads these
	t.Setenv("TMP", tmp)
	t.Setenv("TEMP", tmp)
	var out bytes.Buffer
	if code := start(&out, options{addr: "127.0.0.1:0"}); code != 0 {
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
