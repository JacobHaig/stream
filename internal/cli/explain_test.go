package cli

import (
	"encoding/json"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/uhstray-io/stream/engine"
)

// TestValidateExplain adds a column to a view, plans it with validate
// --explain, runs it, and checks that the table below, which is kept, ends
// as a full refresh leaves it.
func TestValidateExplain(t *testing.T) {
	dir := t.TempDir()
	t.Chdir(dir)
	sql := filepath.Join(dir, "shop", "shop.sql")
	const (
		orders = "CREATE STREAMING TABLE orders AS SELECT * FROM STREAM read_files('landing/', format => 'json');\n"
		totals = "CREATE MATERIALIZED VIEW totals AS SELECT region, SUM(amount) AS total FROM silver GROUP BY region;\n"
	)
	write(t, filepath.Join(dir, "landing", "a.jsonl"), `{"id":1,"region":"eu","amount":10}`+"\n"+`{"id":2,"region":"us","amount":3}`+"\n")
	write(t, sql, orders+"CREATE MATERIALIZED VIEW silver AS SELECT id, region, amount FROM orders;\n"+totals)
	runCLI(t, "run", dir, "--once")

	write(t, sql, orders+"CREATE MATERIALIZED VIEW silver AS SELECT id, region, amount, amount * 2 AS twice FROM orders;\n"+totals)
	write(t, filepath.Join(dir, "landing", "b.jsonl"), `{"id":3,"region":"eu","amount":4}`+"\n")
	output := runCLI(t, "validate", dir, "--explain")
	for table, want := range map[string][]string{
		"orders": {"keep", "-", "same definition and schema"},
		"silver": {"recompute", "direct, non-breaking", "only adds columns"},
		"totals": {"keep", "indirect, non-breaking", "an input changed (silver)"},
	} {
		if line := planLine(output, table); !containsAll(line, want) {
			t.Errorf("%s: want %q in %q\n%s", table, want, line, output)
		}
	}
	if !strings.Contains(output, "plan since the last commit") || !strings.Contains(output, "non-breaking: they stay") {
		t.Errorf("missing the plan's title or its key:\n%s", output)
	}

	var result report
	if err := json.Unmarshal([]byte(runCLI(t, "validate", dir, "--explain", "--json")), &result); err != nil {
		t.Fatal(err)
	}
	categories := map[string]engine.Category{}
	for _, change := range result.Pipelines[0].Changes {
		categories[change.Table] = change.Category
	}
	if categories["silver"] != engine.CategoryDirectlyNonBreaking || categories["totals"] != engine.CategoryIndirectlyNonBreaking || categories["orders"] != "" {
		t.Errorf("categories %v", categories)
	}

	runCLI(t, "run", dir, "--once")
	kept := sortedLines(shownRows(runCLI(t, "show", "totals", "--dir", dir)))
	if !strings.Contains(kept, "14") {
		t.Errorf("the kept table did not take in the new file:\n%s", kept)
	}
	if output := runCLI(t, "validate", dir, "--explain"); !containsAll(planLine(output, "totals"), []string{"keep", "same definition"}) {
		t.Errorf("after the run totals is not unchanged:\n%s", output)
	}
	runCLI(t, "run", dir, "--once", "--full-refresh", "all")
	if refreshed := sortedLines(shownRows(runCLI(t, "show", "totals", "--dir", dir))); refreshed != kept {
		t.Errorf("the kept table differs from a full refresh:\n%s\nfull refresh:\n%s", kept, refreshed)
	}
}

// planLine returns the line of validate --explain's plan for a table.
func planLine(output, table string) string {
	for line := range strings.Lines(output) {
		if fields := strings.Fields(line); len(fields) > 0 && fields[0] == table && !strings.Contains(line, "  kind ") {
			return line
		}
	}
	return ""
}

// sortedLines sorts the lines of a table as stream show prints it, whose
// row order is not fixed.
func sortedLines(text string) string {
	lines := strings.Split(text, "\n")
	slices.Sort(lines)
	return strings.Join(lines, "\n")
}

func containsAll(text string, parts []string) bool {
	return !slices.ContainsFunc(parts, func(part string) bool { return !strings.Contains(text, part) })
}
