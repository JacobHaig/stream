package stream_test

import (
	"slices"
	"strings"
	"testing"

	"github.com/uhstray-io/stream"
	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/table"
	"github.com/uhstray-io/stream/zset"
)

// writeOrders writes three versions of a dynamic table: v1 inserts orders
// 1 and 2, v2 changes order 2 and inserts 3, v3 deletes order 1.
func writeOrders(t *testing.T, location string) {
	t.Helper()
	schema := row.MustSchema(row.Column{Name: "id", Kind: row.KindInt, Nullable: true}, row.Column{Name: "amount", Kind: row.KindInt, Nullable: true})
	order := func(key, amount int64) row.Row { return row.Make(row.Int(key), row.Int(amount)) }
	writer, err := table.OpenWriter(t.Context(), location, table.WriterID{Pipeline: "ingest", Table: "orders"})
	if err != nil {
		t.Fatal(err)
	}
	for epoch, delta := range []zset.Batch[row.Row]{
		zset.Insert(order(1, 10), order(2, 20)),
		{{Row: order(2, 20), Weight: -1}, {Row: order(2, 25), Weight: 1}, {Row: order(3, 30), Weight: 1}},
		{{Row: order(1, 10), Weight: -1}},
	} {
		if _, _, err := writer.CommitRows(t.Context(), uint64(epoch+1), schema, delta); err != nil {
			t.Fatal(err)
		}
	}
}

// A materialized view reads an older version of a table with AT (...), and
// the changes of a range of versions with table_changes.
func TestTimeTravelInSQL(t *testing.T) {
	lake := memURL(t)
	orders := lake + "/orders"
	writeOrders(t, orders)
	if _, err := table.CreateTag(t.Context(), orders, table.Tag{Name: "first", Version: 1}); err != nil {
		t.Fatal(err)
	}
	pipeline := stream.NewPipeline("report", stream.Storage(lake))
	pipeline.SQLFile("report.sql", strings.ReplaceAll(`
CREATE MATERIALIZED VIEW at_two AS SELECT id, amount FROM `+"`ORDERS`"+` AT (VERSION => 2);
CREATE MATERIALIZED VIEW at_tag AS SELECT o.id FROM `+"`ORDERS`"+` AT (TAG => 'first') AS o;
CREATE MATERIALIZED VIEW at_now AS SELECT count(*) AS n FROM `+"`ORDERS`"+` AT (TIMESTAMP => '2999-01-01 00:00:00');
CREATE MATERIALIZED VIEW changes AS
  SELECT id, amount, _commit_version AS version, _change_type AS kind FROM table_changes('ORDERS', 2, 3);
`, "ORDERS", orders))
	program, err := pipeline.Compile(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	run := newRunner(program)
	run.epoch(t)
	checks := map[string]string{
		"at_two": "id=1 amount=10 x1\nid=2 amount=25 x1\nid=3 amount=30 x1",
		"at_tag": "id=1 x1\nid=2 x1",
		"at_now": "n=2 x1",
		"changes": strings.Join([]string{
			"id=1 amount=10 version=3 kind=delete x1",
			"id=2 amount=20 version=2 kind=delete x1",
			"id=2 amount=25 version=2 kind=insert x1",
			"id=3 amount=30 version=2 kind=insert x1",
		}, "\n"),
	}
	for name, want := range checks {
		if got := run.contents(name); got != sortedLines(want) {
			t.Errorf("%s =\n%s\nwant\n%s", name, got, sortedLines(want))
		}
	}
	// A second epoch reads nothing new: the versions are fixed.
	run.epoch(t)
	if got := run.contents("at_two"); got != sortedLines(checks["at_two"]) {
		t.Errorf("at_two after a second epoch =\n%s", got)
	}
}

// sortedLines sorts the lines of text, as runner.contents does.
func sortedLines(text string) string {
	lines := strings.Split(text, "\n")
	slices.Sort(lines)
	return strings.Join(lines, "\n")
}

// A streaming table cannot read an older version: the error says why and
// what to do.
func TestTimeTravelRefusedInAStreamingTable(t *testing.T) {
	lake := memURL(t)
	orders := lake + "/orders"
	writeOrders(t, orders)
	for _, sql := range []string{
		"CREATE STREAMING TABLE copy AS SELECT * FROM `ORDERS` AT (VERSION => 1);",
		"CREATE STREAMING TABLE copy AS SELECT * FROM table_changes('ORDERS', 1, 2);",
		"CREATE MATERIALIZED VIEW copy AS SELECT * FROM STREAM(`ORDERS`) AT (VERSION => 1);",
	} {
		pipeline := stream.NewPipeline("report", stream.Storage(lake))
		pipeline.SQLFile("report.sql", strings.ReplaceAll(sql, "ORDERS", orders))
		_, err := pipeline.Compile(t.Context())
		if err == nil || !strings.Contains(err.Error(), "materialized view") {
			t.Errorf("%s: %v, want an error that suggests a materialized view", sql, err)
		}
	}
}
