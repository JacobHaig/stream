package plan

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/uhstray-io/stream/internal/dataflow"
	"github.com/uhstray-io/stream/internal/deltacopy"
)

func TestDeltaCopyProperties(t *testing.T) {
	for _, check := range []struct {
		name       string
		properties map[string]string
		location   string
		weights    deltacopy.Weights
		fails      string
	}{
		{name: "none", properties: map[string]string{"owner": "sales"}},
		{name: "off", properties: map[string]string{DeltaCopyProperty: "false"}},
		{name: "beside", properties: map[string]string{DeltaCopyProperty: " TRUE "}, location: "/lake/orders_delta"},
		{name: "a URL", properties: map[string]string{DeltaCopyProperty: "s3://lake/delta/orders"}, location: "s3://lake/delta/orders"},
		{name: "a path", properties: map[string]string{DeltaCopyProperty: "/exports/orders"}, location: "/exports/orders"},
		{name: "column weights", properties: map[string]string{DeltaCopyProperty: "true", DeltaCopyWeightsProperty: "column"},
			location: "/lake/orders_delta", weights: deltacopy.Column},
		{name: "row weights", properties: map[string]string{DeltaCopyProperty: "true", DeltaCopyWeightsProperty: "Rows"},
			location: "/lake/orders_delta"},
		{name: "a relative path", properties: map[string]string{DeltaCopyProperty: "exports/orders"}, fails: "absolute path"},
		{name: "a word", properties: map[string]string{DeltaCopyProperty: "yes"}, fails: "want true, false"},
		{name: "the table itself", properties: map[string]string{DeltaCopyProperty: "/lake/orders/"}, fails: "the table's own location"},
		{name: "bad weights", properties: map[string]string{DeltaCopyWeightsProperty: "explode"}, fails: "'rows'"},
		{name: "bad checkpoint interval", properties: map[string]string{DeltaCopyProperty: "true", deltacopy.CheckpointIntervalProperty: "0"},
			fails: "delta.copy.checkpointInterval"},
		{name: "short retention", properties: map[string]string{DeltaCopyProperty: "true", deltacopy.FileRetentionProperty: "interval 5 minutes"},
			fails: "delta.copy.deletedFileRetentionDuration"},
	} {
		got, err := DeltaCopyOf(check.properties, "/lake/orders")
		switch {
		case check.fails != "":
			if err == nil || !strings.Contains(err.Error(), check.fails) {
				t.Errorf("%s: got %v, want an error with %q", check.name, err, check.fails)
			}
		case err != nil:
			t.Errorf("%s: %v", check.name, err)
		case got.Location != check.location || got.Weights != check.weights || got.On() != (check.location != ""):
			t.Errorf("%s: got %+v, want %s %v", check.name, got, check.location, check.weights)
		}
	}
	got, err := DeltaCopyOf(map[string]string{DeltaCopyProperty: "true", deltacopy.CheckpointIntervalProperty: "4",
		deltacopy.FileRetentionProperty: "interval 2 days", deltacopy.LogRetentionProperty: "interval 1 week"}, "/lake/orders")
	if want := (deltacopy.Maintenance{CheckpointInterval: 4, FileRetention: 48 * time.Hour, LogRetention: 7 * 24 * time.Hour}); err != nil || got.Maintenance != want {
		t.Errorf("maintenance: got %+v, %v; want %+v", got.Maintenance, err, want)
	}
	bad := &Table{Name: "orders", Properties: map[string]string{DeltaCopyProperty: "maybe"}}
	if err := CheckProperties(bad); err == nil || !strings.Contains(err.Error(), "table orders: delta.copy") {
		t.Fatalf("CheckProperties: %v", err)
	}
}

// A table with a Delta copy gets the copy as its last sink, and a column
// name that Delta does not allow is refused when the pipeline binds, not
// when the first epoch commits.
func TestDeltaCopySinkAndColumnNames(t *testing.T) {
	copied := map[string]string{DeltaCopyProperty: "true"}
	scan := Scan{Source: orders}
	good := mv("spend", Aggregate{Input: scan, Keys: []Item{{Expr: C("customer_id")}},
		Aggs: []Agg{{Func: AggSum, Args: []Expr{C("amount")}, Name: "total"}}})
	good.Properties = copied
	pipeline := pipe(good)
	pipeline.Storage = "/lake"
	program, err := Compile(context.Background(), pipeline)
	if err != nil {
		t.Fatal(err)
	}
	var sinks []dataflow.Sink
	for _, node := range program.NewGraph().Tables() {
		sinks = append(sinks, node.Sinks()...)
	}
	if len(sinks) != 1 || sinks[0].Name() != deltacopy.SinkName {
		t.Fatalf("the sinks of a copied table: %v", sinks)
	}

	unnamed := mv("spend", Aggregate{Input: scan, Keys: []Item{{Expr: C("customer_id")}},
		Aggs: []Agg{{Func: AggSum, Args: []Expr{C("amount")}}}})
	unnamed.Properties = copied
	pipeline = pipe(unnamed)
	pipeline.Storage = "/lake"
	_, err = Compile(context.Background(), pipeline)
	if message := fmt.Sprint(err); !strings.Contains(message, "delta.copy") || !strings.Contains(message, "name it with AS") {
		t.Fatalf("an unnamed sum: %s", message)
	}

	// A nested column has no Delta type in the copy yet: refused when the
	// plan is compiled, never written as text. Its JSON text is fine.
	docs := &memSource{name: "docs", schema: schema("k int, raw string"), retracting: true}
	nested := mv("parsed", Project{Input: Scan{Source: docs}, Items: []Item{{Expr: C("k")}, {Expr: Fn("from_json", C("raw"), V(docSchema)), Name: "body"}}})
	nested.Properties = copied
	pipeline = pipe(nested)
	pipeline.Storage = "/lake"
	_, err = Compile(context.Background(), pipeline)
	if message := fmt.Sprint(err); !strings.Contains(message, `delta.copy: column "body" is a STRUCT, and a Delta copy cannot hold arrays, structs or maps yet: write it as JSON text with to_json(body)`) {
		t.Fatalf("a struct column: %s", message)
	}
	text := mv("parsed", Project{Input: Scan{Source: docs}, Items: []Item{{Expr: C("k")}, {Expr: Fn("to_json", Fn("from_json", C("raw"), V(docSchema))), Name: "body"}}})
	text.Properties = copied
	pipeline = pipe(text)
	pipeline.Storage = "/lake"
	if _, err := Compile(context.Background(), pipeline); err != nil {
		t.Fatalf("the struct as JSON text: %v", err)
	}
}
