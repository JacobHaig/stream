package cli

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// TestRunRefusesARenamedPipeline: the pipeline's name comes from its
// folder, so renaming the folder renames the pipeline. Its checkpoints go
// with the old name, so the renamed one would read the landing folder
// again and write every row into the same table a second time. The run
// stops instead, and --adopt-tables is how to go on.
func TestRunRefusesARenamedPipeline(t *testing.T) {
	dir := t.TempDir()
	write(t, filepath.Join(dir, "pipelines", "shop", "bronze.sql"),
		"CREATE OR REFRESH STREAMING TABLE views AS\n"+
			"SELECT * FROM STREAM read_files('landing/', format => 'json');\n")
	write(t, filepath.Join(dir, "landing", "a.json"), `{"user_id": 1, "page": "a"}`+"\n")
	t.Chdir(dir)

	run := func(args ...string) (int, string) {
		t.Helper()
		var stdout, stderr bytes.Buffer
		code := Main(t.Context(), append([]string{"run", dir, "--once"}, args...), &stdout, &stderr)
		return code, stdout.String() + stderr.String()
	}
	if code, out := run(); code != 0 {
		t.Fatalf("first run: exit %d\n%s", code, out)
	}
	if err := os.Rename(filepath.Join(dir, "pipelines", "shop"), filepath.Join(dir, "pipelines", "shop_renamed")); err != nil {
		t.Fatal(err)
	}
	code, out := run()
	if code == 0 {
		t.Fatalf("the renamed pipeline ran and wrote the old one's table:\n%s", out)
	}
	for _, want := range []string{"shop", "shop_renamed", "AdoptTables", "FullRefresh"} {
		if !strings.Contains(out, want) {
			t.Errorf("the message does not name %q:\n%s", want, out)
		}
	}
	if code, out := run("--adopt-tables"); code != 0 {
		t.Fatalf("run with --adopt-tables: exit %d\n%s", code, out)
	}
	if code, out := run(); code != 0 {
		t.Fatalf("run after adopting: exit %d\n%s", code, out)
	}
}
