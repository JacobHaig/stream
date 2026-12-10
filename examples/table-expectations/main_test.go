package main

import (
	"bytes"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/uhstray-io/stream"
	"github.com/uhstray-io/stream/engine"
)

func TestRun(t *testing.T) {
	dir := t.TempDir()
	var out bytes.Buffer
	if err := run(t.Context(), &out, dir); err != nil {
		t.Fatalf("run: %v\n%s", err, out.String())
	}
	for _, want := range []string{
		"amount_is_usual    warn  2 passed, 1 failed",
		"amount_is_positive drop  2 passed, 1 failed",
		"has_order_id       fail  3 passed, 0 failed",
		"  order_id=102 customer_id=2 amount=5000\n",
		"expectation has_order_id failed for 1 row(s)",
		"Rows the failed run wrote: 0 added, 0 removed",
	} {
		if !strings.Contains(out.String(), want) {
			t.Errorf("output has no %q:\n%s", want, out.String())
		}
	}
	if strings.Contains(out.String(), "amount=-10") {
		t.Errorf("the dropped order is in the table:\n%s", out.String())
	}

	// As the README says: after the rule is changed to Drop, the next run
	// reads the failed batch again, and keeps its good order.
	landing := filepath.Join(dir, "landing", "orders")
	lake := filepath.Join(dir, "lake")
	pipeline := stream.NewPipeline("shop", stream.Storage(lake))
	pipeline.StreamingTable("orders", pipeline.ReadFiles("order_files", landing, stream.JSON),
		stream.Expect("amount_is_usual", "amount < 1000", stream.Warn),
		stream.Expect("amount_is_positive", stream.Col("amount").Gt(0), stream.Drop),
		stream.Expect("has_order_id", "order_id IS NOT NULL", stream.Drop))
	pipelineEngine := newEngine(lake)
	if err := pipelineEngine.Add(pipeline, engine.Triggered()); err != nil {
		t.Fatal(err)
	}
	if err := pipelineEngine.Run(t.Context()); err != nil {
		t.Fatalf("run after the fix: %v", err)
	}
	orders, err := stream.ReadSnapshot(t.Context(), pipeline.TableLocation("orders"))
	if err != nil {
		t.Fatal(err)
	}
	want := []string{
		"order_id=101 customer_id=1 amount=120",
		"order_id=102 customer_id=2 amount=5000",
		"order_id=104 customer_id=3 amount=40",
	}
	if !slices.Equal(orders.Lines(), want) {
		t.Errorf("after the fix, orders = %q, want %q", orders.Lines(), want)
	}
}

// TestStartRemovesItsFolder checks that a run without -dir leaves nothing
// behind: the temporary folder the example made is gone when it returns.
func TestStartRemovesItsFolder(t *testing.T) {
	tmp := t.TempDir()
	t.Setenv("TMPDIR", tmp) // os.MkdirTemp("", ...) reads these
	t.Setenv("TMP", tmp)
	t.Setenv("TEMP", tmp)
	var out bytes.Buffer
	if code := start(&out, "", false); code != 0 {
		t.Fatalf("exit code %d\n%s", code, out.String())
	}
	entries, err := os.ReadDir(tmp)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) > 0 {
		t.Errorf("%d entry left in the temporary folder: %v", len(entries), entries[0].Name())
	}
}
