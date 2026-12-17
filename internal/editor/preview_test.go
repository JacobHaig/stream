package editor

import (
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"sync/atomic"
	"testing"

	"github.com/uhstray-io/stream/inspect"
	"github.com/uhstray-io/stream/storage"
)

// Independent SQL for each stage of the example, including the sink.
func TestPreviewSteps(t *testing.T) {
	folder := landing(t)
	lake := t.TempDir()
	options := Options{Storage: lake}
	doc := demo(folder)
	read := fmt.Sprintf("SELECT * FROM read_files('%s', format=>'json')", folder)
	filter := read + " WHERE amount>500"
	added := "SELECT *, amount*rate AS amount_usd FROM (" + filter + ")"
	total := "SELECT country, sum(amount_usd) AS total FROM (" + added + ") GROUP BY country"
	var previous []inspect.Row
	for index, query := range []string{read, filter, added, total, total} {
		node := doc.Nodes[index]
		report, err := PreviewNode(t.Context(), doc, node.NodeID, options, DefaultPreviewBudget)
		if err != nil {
			t.Fatal(err)
		}
		focus := report.Step(report.Focus)
		direct, err := options.plan("reference", &SQL{Files: []File{{Name: "reference.sql", Text: "CREATE MATERIALIZED VIEW expected AS " + query}}})
		if err != nil {
			t.Fatal(err)
		}
		expected, err := inspect.Preview(t.Context(), direct, inspect.Options{Focus: -1})
		if err != nil {
			t.Fatal(err)
		}
		compare := func(actual, want []inspect.Row) {
			t.Helper()
			if len(actual) != len(want) {
				t.Fatalf("%s: %v, want %v", node.Kind, actual, want)
			}
			for position, row := range actual {
				if row.Weight != want[position].Weight || !reflect.DeepEqual(row.Values, want[position].Values) {
					t.Fatalf("%s row %d: %v, want %v", node.Kind, position, row, want[position])
				}
			}
		}
		compare(focus.Sample.Rows, expected.Step(expected.Focus).Sample.Rows)
		if index > 0 {
			compare(report.Step(focus.Inputs[0]).Sample.Rows, previous)
		}
		previous = focus.Sample.Rows
	}
	if entries, err := os.ReadDir(lake); err != nil || len(entries) != 0 {
		t.Fatalf("lake: %v, %v", entries, err)
	}
}

type countedSource struct {
	storage.Bucket
	opens atomic.Int64
}

func (source *countedSource) Open(ctx context.Context, key string) (io.ReadCloser, error) {
	source.opens.Add(1)
	return source.Bucket.Open(ctx, key)
}

func TestPreviewReadBudget(t *testing.T) {
	folder := landing(t)
	data, err := os.ReadFile(filepath.Join(folder, "day1.json"))
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"day2.json", "_ignore.json"} {
		if err := os.WriteFile(filepath.Join(folder, name), data, 0644); err != nil {
			t.Fatal(err)
		}
	}
	bucket, err := storage.OpenReadOnly(t.Context(), folder)
	if err != nil {
		t.Fatal(err)
	}
	source := &countedSource{Bucket: bucket}
	ctx := storage.WithOpener(t.Context(), func(context.Context, string) (storage.Bucket, error) { return source, nil })
	doc := demo(folder)
	size := int64(len(data))
	for _, test := range []struct {
		budget PreviewBudget
		limit  string
	}{
		{PreviewBudget{Files: 1}, ""},
		{PreviewBudget{MaxBytes: size*2 - 1}, ""},
		{PreviewBudget{}, "1"},
		{PreviewBudget{Rows: 2, Show: 1, MaxBytes: size}, ""},
	} {
		source.opens.Store(0)
		doc.Lookup("n_read").Fields["max_files"] = test.limit
		report, err := PreviewNode(ctx, doc, "n_filt", Options{}, test.budget)
		if err != nil {
			t.Fatal(err)
		}
		read := report.Sources[0]
		if read.Files != 1 || read.Bytes != size || source.opens.Load() != 1 || len(report.Warnings) == 0 {
			t.Fatalf("budget %+v read %+v, opens %d", test, read, source.opens.Load())
		}
		if test.budget.Rows > 0 && (read.Rows != 2 || report.Step(report.Focus).RowsOut != 1 || len(report.Step(report.Step(report.Focus).Inputs[0]).Sample.Rows) != 1) {
			t.Fatal("row limits not applied")
		}
	}
	source.opens.Store(0)
	if _, err := PreviewNode(ctx, doc, "n_filt", Options{}, PreviewBudget{MaxBytes: size - 1}); err == nil || source.opens.Load() != 0 {
		t.Fatalf("oversize first file: %v, %d opens", err, source.opens.Load())
	}
}

func TestPreviewBothJoinInputs(t *testing.T) {
	folder := landing(t)
	doc, err := FromSQL("shop", fmt.Sprintf(`CREATE STREAMING TABLE orders AS SELECT * FROM read_files('%s', format=>'json');
CREATE MATERIALIZED VIEW joined AS SELECT * FROM orders AS left_rows INNER JOIN (SELECT *, nodeID AS ref FROM orders WHERE amount>500) AS right_rows ON left_rows.nodeID=right_rows.ref;`, folder))
	if err != nil {
		t.Fatal(err)
	}
	for _, node := range doc.Nodes {
		if node.Kind != "join" {
			continue
		}
		report, err := PreviewNode(t.Context(), doc, node.NodeID, Options{}, PreviewBudget{Show: 1})
		if err != nil {
			t.Fatal(err)
		}
		focus := report.Step(report.Focus)
		if len(focus.Inputs) != 2 || focus.RowsOut != 2 || len(focus.Sample.Rows) != 1 {
			t.Fatalf("join: %+v", focus)
		}
		for index, count := range []int{3, 2} {
			input := report.Step(focus.Inputs[index])
			if input.RowsOut != count || input.Sample == nil || len(input.Sample.Rows) != 1 {
				t.Fatalf("input %d: %+v", index, input)
			}
		}
		return
	}
	t.Fatal("no join")
}

func TestPreviewHealthyBranch(t *testing.T) {
	doc := demo(landing(t))
	branch(doc, "loop", "loop_filter", "true")
	edges := append([]Edge(nil), doc.Edges...)
	report, err := PreviewNode(t.Context(), doc, "n_filt", Options{}, DefaultPreviewBudget)
	if err != nil {
		t.Fatal(err)
	}
	if report.Step(report.Focus).RowsOut != 2 || !reflect.DeepEqual(doc.Edges, edges) {
		t.Fatal("isolated preview lost rows or changed the document")
	}
	if _, err := PreviewNode(t.Context(), doc, "loop_filter", Options{}, DefaultPreviewBudget); err == nil {
		t.Fatal("preview accepted cycle")
	}
}
