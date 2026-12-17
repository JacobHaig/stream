package cli

import (
	"encoding/json"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/uhstray-io/stream/storage/s3/s3test"
)

func TestValidateChanges(t *testing.T) {
	dir := t.TempDir()
	t.Chdir(dir)
	sql := filepath.Join(dir, "sales", "orders.sql")
	write(t, filepath.Join(dir, "landing", "a.json"), `{"order_id":1,"amount":20}`+"\n")
	const source = " FROM STREAM read_files('landing/', format => 'json');\n"
	const orders = "CREATE STREAMING TABLE orders AS SELECT "
	write(t, sql, orders+"*"+source+"CREATE MATERIALIZED VIEW amounts AS SELECT amount FROM orders;\n")

	if output := runCLI(t, "validate", dir, "--changes"); !strings.Contains(output, "orders  new  first run") {
		t.Fatalf("missing first run decision:\n%s", output)
	}
	checkpoints := filepath.Join(dir, "state")
	runCLI(t, "run", dir, "--once", "--checkpoints", checkpoints)
	write(t, sql, orders+"order_id"+source)

	output := runCLI(t, "validate", dir, "--changes", "--checkpoints", checkpoints)
	for _, want := range []string{"orders  breaking change (full refresh needed)", "column amount dropped", "amounts  recompute", "table removed"} {
		if !strings.Contains(output, want) {
			t.Errorf("missing %q:\n%s", want, output)
		}
	}
	output = runCLI(t, "validate", dir, "--changes", "--checkpoints", checkpoints, "--json")
	var result report
	if err := json.Unmarshal([]byte(output), &result); err != nil {
		t.Fatal(err)
	}
	if !result.OK || len(result.Pipelines) != 1 {
		t.Fatalf("unexpected report:\n%s", output)
	}
	changes := result.Pipelines[0].Changes
	if len(changes) != 2 || changes[0].Table != "orders" || changes[0].Decision != "breaking" ||
		!strings.Contains(changes[0].Reason, "amount") || changes[1].Table != "amounts" ||
		changes[1].Decision != "recompute" || !strings.Contains(changes[1].Reason, "removed") {
		t.Fatalf("unexpected preview: %+v", changes)
	}
}

func TestValidateChangesCheckpointError(t *testing.T) {
	dir := selectProject(t)
	const bad = "unknown://checkpoints"
	if output := runCLI(t, "validate", dir, "--checkpoints", bad, "--json"); strings.Contains(output, `"changes"`) {
		t.Fatalf("unexpected preview without --changes:\n%s", output)
	}
	for _, format := range [][]string{nil, {"--json"}} {
		code, output, stderr := validateProject(t, dir, append([]string{"--changes", "--checkpoints", bad}, format...)...)
		if code != 1 || !strings.Contains(output, "preview changes for sales") || !strings.Contains(output, "unknown") {
			t.Errorf("want checkpoint error, got exit %d:\n%s\n%s", code, output, stderr)
		}
	}
}

func TestValidateChangesConfigS3(t *testing.T) {
	t.Chdir(t.TempDir())
	server := s3test.NewServer(t)
	dir := s3Project(t, server, "PREVIEW")
	runCLI(t, "run", dir, "--once")
	before := server.Keys("lake")
	output := runCLI(t, "validate", dir, "--changes")
	if after := server.Keys("lake"); !slices.Equal(before, after) {
		t.Errorf("preview changed stored objects: %v -> %v", before, after)
	}
	for _, table := range []string{"views", "per_page"} {
		if !strings.Contains(output, table+"  unchanged") {
			t.Errorf("missing decision for %s:\n%s", table, output)
		}
	}
}
