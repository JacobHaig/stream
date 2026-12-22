package bind_test

import (
	"bytes"
	"context"
	"slices"
	"strings"
	"testing"

	"github.com/uhstray-io/stream/internal/dataflow"
	"github.com/uhstray-io/stream/internal/sql/bind"
	"github.com/uhstray-io/stream/internal/sql/parser"
	"github.com/uhstray-io/stream/plan"
	"github.com/uhstray-io/stream/row"
)

func neighbours(left, _ bag) bag {
	partitions := map[row.Value][]row.Row{}
	for record, copies := range left {
		key := record.Get(keyColumn)
		for range copies {
			partitions[key] = append(partitions[key], record)
		}
	}
	out := bag{}
	for _, records := range partitions {
		slices.SortFunc(records, func(first, second row.Row) int {
			if order := orderBy(first.Get(valueColumn), second.Get(valueColumn), true, true); order != 0 {
				return order
			}
			return row.Compare(first.Get(timeColumn), second.Get(timeColumn))
		})
		for index, record := range records {
			previous, following := row.Null(), row.Int(-1)
			if index > 0 {
				previous = records[index-1].Get(timeColumn)
			}
			if index+2 < len(records) {
				following = records[index+2].Get(valueColumn)
				if !following.IsNull() {
					following = row.Int(following.Int() + 1)
				}
			}
			out[row.Concat(record, 3, row.Make(previous, following, record.Get(valueColumn)))]++
		}
	}
	return out
}

func scalarReference(correlated, filter bool) func(bag, bag) bag {
	return func(left, right bag) bag {
		out := bag{}
		for record, weight := range left {
			biggest := row.Null()
			var copies int64
			for other, count := range right {
				if correlated && !equal(record.Get(keyColumn), other.Get(keyColumn)) {
					continue
				}
				copies += count
				value := other.Get(valueColumn)
				if correlated && !filter && !positive(value) {
					continue
				}
				if biggest.IsNull() || greater(value, biggest) {
					biggest = value
				}
			}
			if filter {
				if greater(biggest, record.Get(valueColumn)) {
					out[record] += weight
				}
				continue
			}
			width := 3
			if correlated {
				width = 2
				record = row.Project(record, []int{keyColumn, valueColumn})
			}
			out[row.Concat(record, width, row.Make(biggest, row.Int(copies)))] += weight
		}
		return out
	}
}

func TestScalarCardinality(t *testing.T) {
	schema := row.MustSchema(row.Column{ID: 1, Name: "v", Kind: row.KindInt})
	file, err := parser.ParseFile("scalar.sql", "CREATE MATERIALIZED VIEW out AS SELECT *, (SELECT v FROM s) AS single_value FROM t")
	if err != nil {
		t.Fatal(err)
	}
	tables, err := bind.Files(&bind.Config{Views: map[string]plan.Node{
		"t": plan.Scan{Source: portSource{"t", schema, true}},
		"s": plan.Scan{Source: portSource{"s", schema, true}},
	}}, file)
	if err != nil {
		t.Fatal(err)
	}
	program, err := plan.Compile(context.Background(), &plan.Pipeline{Name: "scalar", Tables: tables})
	if err != nil {
		t.Fatal(err)
	}
	outer, first, second := row.Make(row.Int(7)), row.Make(row.Int(1)), row.Make(row.Int(2))
	for _, extra := range []row.Row{first, second} {
		live := newPortRun(t, program)
		for index, step := range []struct {
			delta bag
			want  row.Value
		}{
			{bag{}, row.Null()}, {bag{first: 1}, row.Int(1)}, {bag{first: -1, second: 1}, row.Int(2)}, {bag{second: -1}, row.Null()}, {bag{first: 1}, row.Int(1)},
		} {
			left := bag{}
			if index == 0 {
				left[outer] = 2
			}
			live.step(map[string]plan.Batch{"t": left.batch(schema), "s": step.delta.batch(schema)})
			want := bag{row.Make(row.Int(7), step.want): 2}
			if !slices.Equal(live.tables["out"].text(), want.text()) {
				t.Fatalf("step %d got %v want %v", index, live.tables["out"].text(), want.text())
			}
			var saved bytes.Buffer
			if err := live.graph.Snapshot(&saved); err != nil {
				t.Fatal(err)
			}
			live.graph = program.NewGraph()
			if err := live.graph.Restore(&saved); err != nil {
				t.Fatal(err)
			}
		}
		_, err := live.graph.Exec(context.Background(), map[dataflow.NodeID]any{live.sources["s"]: bag{extra: 1}.batch(schema), live.sources["t"]: bag{}.batch(schema)})
		if err == nil || !strings.Contains(err.Error(), "scalar subquery returned more than one row") {
			t.Fatalf("got %v", err)
		}
	}
}
