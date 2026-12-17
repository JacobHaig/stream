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
		"  order_id=101 customer_id=1 amount=120\n",
		"  order_id=103 customer_id=2 amount=90\n",
		"_rules=has_customer _source=order_files _source_file=1.jsonl _source_offset=46 order_id=102 customer_id=NULL amount=40",
		"gate one_per_order failed: unique(order_id), measured 1",
		"first duplicate key (101)",
		"Rows the refused epoch wrote: 0 added, 0 removed",
	} {
		if !strings.Contains(out.String(), want) {
			t.Errorf("output has no %q:\n%s", want, out.String())
		}
	}
	if strings.Contains(out.String(), "order_id=104") {
		t.Errorf("the refused epoch published a row:\n%s", out.String())
	}

	// As the README says: the offsets still point before the refused
	// batch, so changing the gate to warn and running again reads the
	// same files and publishes them, duplicate and all.
	landing := filepath.Join(dir, "landing", "orders")
	lake := filepath.Join(dir, "lake")
	pipeline := stream.NewPipeline("shop", stream.Storage(lake))
	pipeline.StreamingTable("orders", pipeline.ReadFiles("order_files", landing, stream.JSON),
		stream.Expect("has_customer", "customer_id IS NOT NULL", stream.Quarantine),
		stream.Gate("one_per_order", "unique(order_id)", stream.Warn),
		stream.Gate("not_empty", "row_count() >= 1", stream.Warn))
	if err := runOnce(t.Context(), lake, pipeline); err != nil {
		t.Fatalf("run after the rule changed: %v", err)
	}
	orders, err := stream.ReadSnapshot(t.Context(), pipeline.TableLocation("orders"))
	if err != nil {
		t.Fatal(err)
	}
	want := []string{
		"order_id=101 customer_id=1 amount=120",
		"order_id=101 customer_id=4 amount=200",
		"order_id=103 customer_id=2 amount=90",
		"order_id=104 customer_id=3 amount=15",
	}
	if got := slices.Sorted(slices.Values(orders.Lines())); !slices.Equal(got, want) {
		t.Errorf("after the rule changed, orders = %q, want %q", got, want)
	}

	// The quarantine table did not change: the held row is kept once.
	held, err := stream.ReadSnapshot(t.Context(), engine.QuarantineLocation(pipeline.TableLocation("orders")))
	if err != nil {
		t.Fatal(err)
	}
	if wantHeld := []string{"_rules=has_customer _source=order_files _source_file=1.jsonl _source_offset=46 order_id=102 customer_id=NULL amount=40"}; !slices.Equal(held.Lines(), wantHeld) {
		t.Errorf("quarantine = %q, want %q", held.Lines(), wantHeld)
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
