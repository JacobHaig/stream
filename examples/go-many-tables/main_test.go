package main

import (
	"bytes"
	"strings"
	"testing"
)

func TestRun(t *testing.T) {
	var out bytes.Buffer
	if err := run(t.Context(), &out, t.TempDir()); err != nil {
		t.Fatalf("run: %v\n%s", err, out.String())
	}
	want := `
orders:
  order_id=101 customer_id=1 amount=120 size=large
  order_id=102 customer_id=2 amount=80 size=small
  order_id=103 customer_id=1 amount=30 size=small
  order_id=105 customer_id=3 amount=250 size=large

revenue_per_customer:
  customer_id=1 revenue=150 orders=2
  customer_id=2 revenue=80 orders=1
  customer_id=3 revenue=250 orders=1

orders_per_size:
  size=large count=2
  size=small count=2
`
	if !strings.HasSuffix(out.String(), want) {
		t.Errorf("output:\n%s\nwant it to end with:%s", out.String(), want)
	}
}
