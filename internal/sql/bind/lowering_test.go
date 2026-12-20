package bind_test

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/uhstray-io/stream/internal/sql/bind"
	"github.com/uhstray-io/stream/plan"
	"github.com/uhstray-io/stream/row"
)

// shapeSource is a source with a fixed schema and no data: enough to
// compile a query and look at the operators it becomes.
type shapeSource struct {
	name   string
	schema *row.Schema
}

func (source shapeSource) Name() string { return source.name }
func (source shapeSource) Schema(context.Context) (*row.Schema, error) {
	return source.schema, nil
}
func (shapeSource) Latest(context.Context, []byte) ([]byte, error) { return nil, nil }
func (shapeSource) Read(context.Context, []byte, []byte) (plan.Batch, error) {
	return plan.Batch{}, nil
}

type shapeSources struct{ noTravel }

func (shapeSources) ReadFiles(name, url string, _ map[string]string) (plan.Source, error) {
	columns := []row.Column{{ID: 1, Name: "k", Kind: row.KindInt, Nullable: true},
		{ID: 2, Name: "v", Kind: row.KindInt, Nullable: true},
		{ID: 3, Name: "s", Kind: row.KindString, Nullable: true}}
	if strings.Contains(url, "right") {
		columns = []row.Column{{ID: 1, Name: "k", Kind: row.KindInt, Nullable: true},
			{ID: 2, Name: "w", Kind: row.KindInt, Nullable: true}}
	}
	return shapeSource{name: name, schema: row.MustSchema(columns...)}, nil
}

func (shapeSources) ReadTable(location string) (plan.Source, error) {
	return nil, fmt.Errorf("no table %s", location)
}

// physical compiles one materialized view over sql and returns its
// operators, each with the dataflow node that runs it, and the nodes of the
// graph in the order they run.
func physical(t *testing.T, sql string) (operators, nodes string) {
	t.Helper()
	query, err := bind.Query(&bind.Config{Sources: shapeSources{}}, "q", sql)
	if err != nil {
		t.Fatal(err)
	}
	program, err := plan.Compile(context.Background(), &plan.Pipeline{Name: "p", Parallelism: 1,
		Tables: []*plan.Table{{Name: "out", Kind: plan.MaterializedView, Query: query}}})
	if err != nil {
		t.Fatal(err)
	}
	var text strings.Builder
	var walk func(node *plan.Explain, depth int)
	walk = func(node *plan.Explain, depth int) {
		fmt.Fprintf(&text, "%s%s %s @%d\n", strings.Repeat("  ", depth), node.Op, node.Detail, node.NodeID)
		for _, child := range node.Children {
			walk(child, depth+1)
		}
	}
	walk(program.Table("out").Explain, 0)
	var labels []string
	for _, node := range program.NewGraph().Nodes() {
		labels = append(labels, node.Label())
	}
	return text.String(), strings.Join(labels, ", ")
}

// The editor saves compact SQL: each step folds into the SELECT before it
// where it can, and nests it where it cannot. These are the shapes it
// writes for steps in a row, and the dataflow nodes each one runs as.
func TestCompactStepsLowering(t *testing.T) {
	const left = "read_files('left', format => 'csv')"
	const right = "read_files('right', format => 'csv')"
	cases := []struct{ name, sql, operators, nodes string }{
		{"filter, filter", "SELECT * FROM (SELECT * FROM " + left + " WHERE v > 0) WHERE k < 5",
			lines("table materialized_view out @2", "  filter (k < 5) @1", "    filter (v > 0) @1", "      scan source q_files @0"),
			"source q_files, filter, table out"},
		{"new column, filter on it", "SELECT * FROM (SELECT *, v * 2 AS d FROM " + left + ") WHERE d > 3",
			lines("table materialized_view out @3", "  filter (d > 3) @2", "    project *, (v * 2) AS d @1", "      scan source q_files @0"),
			"source q_files, map, filter, table out"},
		{"new column, filter on another", "SELECT * FROM (SELECT *, v * 2 AS d FROM " + left + ") WHERE k > 3",
			lines("table materialized_view out @3", "  project *, (v * 2) AS d @2", "    filter (k > 3) @1", "      scan source q_files @0"),
			"source q_files, filter, map, table out"},
		{"filter, new column", "SELECT *, v * 2 AS d FROM " + left + " WHERE k > 0",
			lines("table materialized_view out @3", "  project *, (v * 2) AS d @2", "    filter (k > 0) @1", "      scan source q_files @0"),
			"source q_files, filter, map, table out"},
		{"new column, new column", "SELECT *, d + 1 AS e FROM (SELECT *, v * 2 AS d FROM " + left + ")",
			lines("table materialized_view out @2", "  project *, (d + 1) AS e @1", "    project *, (v * 2) AS d @1", "      scan source q_files @0"),
			"source q_files, map, table out"},
		{"pick, filter", "SELECT * FROM (SELECT k, v FROM " + left + ") WHERE v > 1",
			lines("table materialized_view out @3", "  project k, v @2", "    filter (v > 1) @1", "      scan source q_files @0"),
			"source q_files, filter, map, table out"},
		{"filter, SQL expressions, filter", "SELECT * FROM (SELECT k, upper(s) AS u FROM " + left + " WHERE v > 0) WHERE k > 1 AND u <> 'X'",
			lines("table materialized_view out @4", "  filter (u <> 'X') @3", "    project k, upper(s) AS u @2", "      filter (k > 1) @1",
				"        filter (v > 0) @1", "          scan source q_files @0"),
			"source q_files, filter, map, filter, table out"},
		{"join, filter", "SELECT * FROM " + left + " AS left_rows JOIN " + right + " AS right_rows ON left_rows.k = right_rows.k WHERE left_rows.v > 0",
			lines("table materialized_view out @4", "  join INNER JOIN ON (left_rows.k = right_rows.k) @3", "    filter (left_rows.v > 0) @1",
				"      scan source q_files AS left_rows @0", "    scan source q_files2 AS right_rows @2"),
			"source q_files, filter, source q_files2, join, table out"},
		// The pick is written by the join itself, so the filter stays
		// above it; moving it below the join would change what the join
		// keeps, which a restart from older state could not see.
		{"join, pick, filter", "SELECT * FROM (SELECT left_rows.k, left_rows.v, right_rows.w FROM " + left + " AS left_rows JOIN " + right +
			" AS right_rows ON left_rows.k = right_rows.k) WHERE v > 0 AND w > 1",
			lines("table materialized_view out @5", "  filter ((v > 0) AND (w > 1)) @4", "    project left_rows.k, left_rows.v, right_rows.w @3",
				"      join INNER JOIN ON (left_rows.k = right_rows.k) @3", "        narrow keep k, v @1", "          scan source q_files AS left_rows @0",
				"        scan source q_files2 AS right_rows @2"),
			"source q_files, map, source q_files2, join, filter, table out"},
		{"filter, filter, group", "SELECT k, count(*) AS n FROM (SELECT * FROM " + left + " WHERE v > 0) WHERE s <> 'x' GROUP BY k",
			lines("table materialized_view out @3", "  aggregate k, count(*) AS n GROUP BY k @2", "    filter (s <> 'x') @1", "      filter (v > 0) @1",
				"        scan source q_files @0"),
			"source q_files, filter, group, table out"},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			operators, nodes := physical(t, test.sql)
			if operators != test.operators || nodes != test.nodes {
				t.Errorf("%s\nplan\n%snodes: %s\nwant\n%snodes: %s", test.sql, operators, nodes, test.operators, test.nodes)
			}
		})
	}
}
