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
  order_id=101 customer_id=1 country=nl amount=120 large=true
  order_id=102 customer_id=2 country=de amount=80 large=false
  order_id=103 customer_id=1 country=nl amount=30 large=false
  order_id=105 customer_id=3 country=de amount=250 large=true

revenue_per_country:
  country=de revenue=330 orders=2
  country=nl revenue=150 orders=2

big_countries:
  country=de revenue=330 orders=2
`
	if !strings.HasSuffix(out.String(), want) {
		t.Errorf("output:\n%s\nwant it to end with:%s", out.String(), want)
	}
}
