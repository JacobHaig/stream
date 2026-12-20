package cli

import (
	"encoding/json"
	"path/filepath"
	"strings"
	"testing"
)

// customersProject writes an AUTO CDC table of customers and runs it twice:
// version 1 holds customers 1, 2 and 3; version 2 moves customer 1,
// deletes customer 3 and adds customer 4.
func customersProject(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	write(t, filepath.Join(dir, "crm", "crm.sql"),
		"CREATE STREAMING TABLE customers;\n"+
			"CREATE FLOW changes AS AUTO CDC INTO customers\n"+
			"  FROM STREAM read_files('landing/', format => 'json')\n"+
			"  KEYS (id) APPLY AS DELETE WHEN op = 'D' SEQUENCE BY seq COLUMNS * EXCEPT (op) STORED AS SCD TYPE 1;\n")
	t.Chdir(dir)
	write(t, filepath.Join(dir, "landing", "a.jsonl"),
		`{"id":1,"seq":1,"city":"Oslo","op":"U"}`+"\n"+`{"id":2,"seq":1,"city":"Oslo","op":"U"}`+"\n"+`{"id":3,"seq":1,"city":"Oslo","op":"U"}`+"\n")
	runCLI(t, "run", dir, "--once")
	write(t, filepath.Join(dir, "landing", "b.jsonl"),
		`{"id":1,"seq":2,"city":"Bergen","op":"U"}`+"\n"+`{"id":3,"seq":2,"city":"Oslo","op":"D"}`+"\n"+`{"id":4,"seq":1,"city":"Bodø","op":"U"}`+"\n")
	runCLI(t, "run", dir, "--once")
	return dir
}

func TestDiffCommand(t *testing.T) {
	dir := customersProject(t)
	var diff struct {
		Older     int64 `json:"from"`
		Newer     int64 `json:"to"`
		Key       []string
		KeySource string `json:"key_source"`
		Counts    map[string]int64
		Samples   struct {
			Changed []struct{ Columns []string }
		}
	}
	output := runCLI(t, "diff", "crm.customers", dir, "--from", "1", "--json")
	if err := json.Unmarshal([]byte(output), &diff); err != nil {
		t.Fatal(err, output)
	}
	if strings.Join(diff.Key, ",") != "id" || diff.KeySource != "auto cdc keys" || diff.Older != 1 || diff.Newer < 2 {
		t.Fatalf("key %v from %q, versions %d to %d", diff.Key, diff.KeySource, diff.Older, diff.Newer)
	}
	if diff.Counts["match"] != 1 || diff.Counts["changed"] != 1 || diff.Counts["missing"] != 1 || diff.Counts["extra"] != 1 {
		t.Fatalf("counts = %v", diff.Counts)
	}
	if len(diff.Samples.Changed) != 1 || !strings.Contains(strings.Join(diff.Samples.Changed[0].Columns, ","), "city") {
		t.Fatalf("changed sample = %+v", diff.Samples.Changed)
	}
	text := runCLI(t, "diff", "customers", "--from", "1", "--key", "city")
	for _, want := range []string{"key city (given)", "duplicate", `city="Oslo": 3 rows in version 1`} {
		if !strings.Contains(text, want) {
			t.Errorf("text output lacks %q:\n%s", want, text)
		}
	}
	if code, out := runStream(t, "diff", "customers", "--from", "1", "--exit-code"); code != 1 {
		t.Fatalf("--exit-code with a difference: exit %d\n%s", code, out)
	}
	if code, out := runStream(t, "diff", "customers", "--from", "1", "--to", "1", "--exit-code"); code != 0 {
		t.Fatalf("--exit-code with no difference: exit %d\n%s", code, out)
	}
	if code, out := runStream(t, "diff", "other.customers", "--from", "1"); code != 1 || !strings.Contains(out, "is in pipeline crm") {
		t.Fatalf("wrong pipeline: exit %d\n%s", code, out)
	}
	if code, _ := runStream(t, "diff", "customers"); code != 2 {
		t.Fatalf("no --from: exit %d, want 2", code)
	}
}

func TestTagCommand(t *testing.T) {
	dir := customersProject(t)
	created := runCLI(t, "tag", "create", "crm.customers", "first", dir, "--version", "1", "--note", "before the move", "--by", "alice")
	if !strings.Contains(created, "tagged version 1 of crm.customers as first") {
		t.Fatal(created)
	}
	runCLI(t, "tag", "create", "customers", "now")
	var tags []struct {
		Name      string
		Version   int64
		CreatedBy string
		Note      string
	}
	if err := json.Unmarshal([]byte(runCLI(t, "tag", "list", "customers", "--json")), &tags); err != nil {
		t.Fatal(err)
	}
	if len(tags) != 2 || tags[0].Name != "first" || tags[0].Version != 1 || tags[0].CreatedBy != "alice" || tags[0].Note != "before the move" || tags[1].Name != "now" {
		t.Fatalf("tags = %+v", tags)
	}
	if text := runCLI(t, "tag", "list", "customers"); !strings.Contains(text, "first") || !strings.Contains(text, "alice") {
		t.Fatal(text)
	}
	if code, out := runStream(t, "tag", "create", "customers", "first"); code != 1 || !strings.Contains(out, "exists") {
		t.Fatalf("a second tag of one name: exit %d\n%s", code, out)
	}
	// The tagged version reads with stream show, as SQL reads it.
	shown := runCLI(t, "show", "customers", "--tag", "first", "--json")
	if !strings.Contains(shown, `"version": 1`) || !strings.Contains(shown, `"total_rows": 3`) {
		t.Fatalf("show --tag first:\n%s", shown)
	}
	runCLI(t, "tag", "delete", "customers", "first")
	if code, out := runStream(t, "tag", "delete", "customers", "first"); code != 1 || !strings.Contains(out, "no tag") {
		t.Fatalf("delete twice: exit %d\n%s", code, out)
	}
	for _, args := range [][]string{{"tag"}, {"tag", "move", "customers"}, {"tag", "create", "customers"}, {"tag", "create", "customers", "a/b"}, {"tag", "list", "customers", "--version", "2"}} {
		if code, _ := runStream(t, args...); code != 2 {
			t.Errorf("stream %s: exit %d, want 2", strings.Join(args, " "), code)
		}
	}
}
