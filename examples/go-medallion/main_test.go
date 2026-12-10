package main

import (
	"bytes"
	"os"
	"strings"
	"testing"
)

// TestRun checks every table. examples/sql-medallion prints the same
// tables from the same input.
func TestRun(t *testing.T) {
	var out bytes.Buffer
	if err := run(t.Context(), &out, t.TempDir()); err != nil {
		t.Fatalf("run: %v\n%s", err, out.String())
	}
	want := `
Rules:
  amount_is_positive on orders: 5 passed, 1 failed
  has_customer on orders: 5 passed, 1 failed

orders_raw:
  order_id=101 customer_id=1 amount=120
  order_id=102 customer_id=2 amount=80
  order_id=103 customer_id=1 amount=30
  order_id=104 customer_id=NULL amount=50
  order_id=105 customer_id=2 amount=-10
  order_id=106 customer_id=3 amount=40

customer_changes:
  id=1 name=Ada region=eu seq=1 op=upsert
  id=2 name=Bo region=apac seq=2 op=upsert
  id=2 name=Bo region=us seq=1 op=upsert
  id=3 name=Cy region=apac seq=1 op=upsert
  id=3 name=Cy region=apac seq=2 op=delete

orders:
  order_id=101 customer_id=1 amount=120
  order_id=102 customer_id=2 amount=80
  order_id=103 customer_id=1 amount=30
  order_id=104 customer_id=NULL amount=50
  order_id=106 customer_id=3 amount=40

customers:
  id=1 name=Ada region=eu
  id=2 name=Bo region=apac

spend_per_customer:
  customer_id=1 spent=150 orders=2
  customer_id=2 spent=80 orders=1
  customer_id=3 spent=40 orders=1
  customer_id=NULL spent=50 orders=1

revenue_per_region:
  region=apac revenue=80
  region=eu revenue=150
`
	if !strings.HasSuffix(out.String(), want) {
		t.Errorf("output:\n%s\nwant it to end with:%s", out.String(), want)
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
