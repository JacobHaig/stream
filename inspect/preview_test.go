package inspect_test

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/uhstray-io/stream"
	"github.com/uhstray-io/stream/inspect"
	"github.com/uhstray-io/stream/plan"
)

// draft writes a landing folder of JSON Lines orders and returns the plan of
// a two-table pipeline over it: a silver table that filters and projects,
// and a gold materialized view that aggregates.
func draft(t *testing.T) *plan.Pipeline {
	t.Helper()
	dir := t.TempDir()
	landing := filepath.Join(dir, "orders")
	if err := os.MkdirAll(landing, 0o777); err != nil {
		t.Fatal(err)
	}
	var first, second strings.Builder
	for id := 1; id <= 20; id++ {
		amount := id * 10
		if id%5 == 0 {
			amount = -amount // these fail the filter
		}
		region := "north"
		if id%2 == 0 {
			region = "south"
		}
		line := fmt.Sprintf("{\"id\":%d,\"amount\":%d,\"region\":%q}\n", id, amount, region)
		if id <= 10 {
			first.WriteString(line)
		} else {
			second.WriteString(line)
		}
	}
	write := func(name, body string) {
		if err := os.WriteFile(filepath.Join(landing, name), []byte(body), 0o666); err != nil {
			t.Fatal(err)
		}
	}
	write("a.jsonl", first.String())
	write("b.jsonl", second.String())

	pipeline := stream.NewPipeline("shop", stream.Storage(filepath.Join(dir, "lake")))
	pipeline.SQLFile("shop.sql", fmt.Sprintf(`
CREATE OR REFRESH STREAMING TABLE clean (
  CONSTRAINT small_orders EXPECT (amount < 150) ON VIOLATION DROP ROW
) AS
SELECT id, amount, amount * 2 AS doubled, region
FROM STREAM read_files(%q, format => 'json')
WHERE amount > 0 AND region IS NOT NULL;

CREATE OR REFRESH MATERIALIZED VIEW per_region AS
SELECT region, sum(amount) AS total, count(*) AS orders FROM clean GROUP BY region;
`, filepath.ToSlash(landing)))
	compiled, err := pipeline.Plan()
	if err != nil {
		t.Fatalf("plan: %v", err)
	}
	return compiled
}

func TestPreviewShowsEveryStep(t *testing.T) {
	report, err := inspect.Preview(t.Context(), draft(t), inspect.Options{Focus: -1})
	if err != nil {
		t.Fatalf("preview: %v", err)
	}
	if len(report.Sources) != 1 || report.Sources[0].Rows != 20 {
		t.Fatalf("sources = %+v, want one source with 20 rows", report.Sources)
	}
	if got := report.Sources[0].Files; got != 2 {
		t.Errorf("files read = %d, want 2", got)
	}
	byOperator := map[string]*inspect.Step{}
	for index := range report.Steps {
		step := &report.Steps[index]
		byOperator[step.Operator] = step
	}
	filter := byOperator["filter"]
	if filter == nil {
		t.Fatalf("no filter step in %v", ops(report))
	}
	// Four of the twenty orders have a negative amount.
	if filter.RowsIn != 20 || filter.RowsOut != 16 || filter.Dropped != 4 {
		t.Errorf("filter: in=%d out=%d dropped=%d, want 20/16/4", filter.RowsIn, filter.RowsOut, filter.Dropped)
	}
	if filter.Align != inspect.AlignKeep {
		t.Errorf("filter align = %q, want keep", filter.Align)
	}
	project := byOperator["project"]
	if project == nil || project.Align != inspect.AlignRow {
		t.Fatalf("project step = %+v, want one that aligns row for row", project)
	}
	added := false
	for _, diff := range project.ColumnDiff {
		if diff.Name == "doubled" && diff.Change == inspect.ColumnAdded {
			added = true
		}
	}
	if !added {
		t.Errorf("project column diff = %+v, want doubled added", project.ColumnDiff)
	}
}

func TestPreviewExplainsDrops(t *testing.T) {
	pipeline := draft(t)
	// Focus the clean table: its expectation drops the large orders.
	report, err := inspect.Preview(t.Context(), pipeline, inspect.Options{Focus: -1})
	if err != nil {
		t.Fatalf("preview: %v", err)
	}
	var table *inspect.Step
	for index := range report.Steps {
		if report.Steps[index].Label == "table clean" {
			table = &report.Steps[index]
		}
	}
	if table == nil {
		t.Fatalf("no clean table step in %v", ops(report))
	}
	focused, err := inspect.Preview(t.Context(), pipeline, inspect.Options{Focus: table.Node})
	if err != nil {
		t.Fatalf("preview: %v", err)
	}
	table = focused.Step(table.Node)
	if len(table.DroppedRows) == 0 {
		t.Fatalf("the clean table dropped %d rows but listed none", table.Dropped)
	}
	for _, dropped := range table.DroppedRows {
		if dropped.Drop == nil || dropped.Drop.Expectation != "small_orders" {
			t.Fatalf("dropped row %+v, want the small_orders expectation as the reason", dropped.Drop)
		}
		if dropped.Drop.Policy != "drop" {
			t.Errorf("policy = %q, want drop", dropped.Drop.Policy)
		}
	}
	if table.Pairing == nil || table.Pairing.Align != inspect.AlignKeep {
		t.Fatalf("pairing = %+v, want a keep alignment", table.Pairing)
	}
}

func TestPreviewFilterNamesTheFailingPart(t *testing.T) {
	pipeline := draft(t)
	report, err := inspect.Preview(t.Context(), pipeline, inspect.Options{Focus: -1})
	if err != nil {
		t.Fatalf("preview: %v", err)
	}
	var filter *inspect.Step
	for index := range report.Steps {
		if report.Steps[index].Operator == "filter" {
			filter = &report.Steps[index]
		}
	}
	focused, err := inspect.Preview(t.Context(), pipeline, inspect.Options{Focus: filter.Node})
	if err != nil {
		t.Fatalf("preview: %v", err)
	}
	filter = focused.Step(filter.Node)
	if len(filter.DroppedRows) != 4 {
		t.Fatalf("dropped rows = %d, want 4", len(filter.DroppedRows))
	}
	for _, dropped := range filter.DroppedRows {
		// Only "amount > 0" can fail: every row has a region.
		if dropped.Drop.Reason != "filter" || !strings.Contains(dropped.Drop.Text, "amount") {
			t.Fatalf("drop reason = %+v, want the amount condition", dropped.Drop)
		}
		if dropped.Origin == nil || !strings.HasSuffix(dropped.Origin.File, ".jsonl") || dropped.Origin.Line == 0 {
			t.Fatalf("origin = %+v, want a file and a line", dropped.Origin)
		}
	}
}

func TestPreviewProfilesAndLineage(t *testing.T) {
	report, err := inspect.Preview(t.Context(), draft(t), inspect.Options{Focus: -1})
	if err != nil {
		t.Fatalf("preview: %v", err)
	}
	var source *inspect.Step
	for index := range report.Steps {
		if report.Steps[index].Kind == "source" {
			source = &report.Steps[index]
		}
	}
	profiles := map[string]inspect.Profile{}
	for _, profile := range source.Profiles {
		profiles[profile.Name] = profile
	}
	region := profiles["region"]
	if region.Distinct != 2 || !region.Exact {
		t.Errorf("region distinct = %d (exact %v), want 2 exact", region.Distinct, region.Exact)
	}
	if region.Nulls != 0 || region.NullPct != 0 {
		t.Errorf("region nulls = %d, want 0", region.Nulls)
	}
	amount := profiles["amount"]
	if amount.Histogram == nil || len(amount.Histogram.Counts) == 0 {
		t.Errorf("amount has no histogram: %+v", amount)
	}
	if string(amount.Max) != "190" {
		t.Errorf("amount max = %s, want 190", amount.Max)
	}
	// Every sampled source row knows the file and the line it came from.
	for _, sampled := range source.Sample.Rows {
		if sampled.Origin == nil || sampled.Origin.File == "" || sampled.Origin.Line == 0 {
			t.Fatalf("sampled row %d has no origin: %+v", sampled.Position, sampled.Origin)
		}
	}
}

// TestPreviewIsDeterministic runs the same preview twice and requires the
// same JSON, apart from the time it took.
func TestPreviewIsDeterministic(t *testing.T) {
	pipeline := draft(t)
	first := encode(t, run(t, pipeline))
	second := encode(t, run(t, pipeline))
	if first != second {
		t.Errorf("two previews of the same data differ:\n%s\n---\n%s", first, second)
	}
}

func run(t *testing.T, pipeline *plan.Pipeline) *inspect.Report {
	t.Helper()
	report, err := inspect.Preview(context.Background(), pipeline, inspect.Options{Focus: -1})
	if err != nil {
		t.Fatalf("preview: %v", err)
	}
	report.TookMS = 0
	for index := range report.Steps {
		report.Steps[index].DurationUS = 0 // how long a step took is not part of the sample
	}
	return report
}

func encode(t *testing.T, report *inspect.Report) string {
	t.Helper()
	out, err := json.Marshal(report)
	if err != nil {
		t.Fatal(err)
	}
	return string(out)
}

func ops(report *inspect.Report) []string {
	var out []string
	for _, step := range report.Steps {
		out = append(out, step.Label+"("+step.Operator+")")
	}
	return out
}

// firstDifference returns the position of the first byte at which two
// reports differ, so a failure names the field instead of printing both.
func firstDifference(left, right string) int {
	for index := range min(len(left), len(right)) {
		if left[index] != right[index] {
			return index
		}
	}
	return min(len(left), len(right))
}

// TestPreviewNamesTheContractThatDroppedARow: the step of a table says which
// column of its contract kept a row out, as the quarantine table does.
func TestPreviewNamesTheContractThatDroppedARow(t *testing.T) {
	for _, mode := range []stream.ContractMode{stream.ContractDrop, stream.ContractQuarantine} {
		dir := t.TempDir()
		if err := os.WriteFile(filepath.Join(dir, "a.jsonl"), []byte("{\"id\":1,\"amount\":2}\n{\"id\":null,\"amount\":3}\n{\"id\":4,\"amount\":null}\n"), 0o666); err != nil {
			t.Fatal(err)
		}
		pipeline := stream.NewPipeline("shop", stream.Storage(filepath.Join(t.TempDir(), "lake")))
		pipeline.StreamingTable("orders", pipeline.ReadFiles("raw", dir, stream.JSON),
			stream.Contract(stream.Column("id", stream.Int).NotNull(), stream.Column("amount", stream.Int).NotNull()), stream.OnViolation(mode))
		compiled, err := pipeline.Plan()
		if err != nil {
			t.Fatal(err)
		}
		report, err := inspect.Preview(t.Context(), compiled, inspect.Options{Focus: -1})
		if err != nil {
			t.Fatal(err)
		}
		step := report.Step(report.Focus)
		var rules []string
		for _, dropped := range step.DroppedRows {
			rules = append(rules, dropped.Drop.Expectation+" "+dropped.Drop.Policy+": "+dropped.Drop.Text)
		}
		want := []string{"contract.id " + mode.String() + ": id int NOT NULL", "contract.amount " + mode.String() + ": amount int NOT NULL"}
		if step.RowsOut != 1 || !slices.Equal(rules, want) {
			t.Errorf("%s: %d rows pass and the others are dropped by %q, want 1 and %q", mode, step.RowsOut, rules, want)
		}
	}
}
