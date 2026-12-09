package main

import (
	"bytes"
	"strings"
	"testing"
)

func TestRun(t *testing.T) {
	t.Chdir(t.TempDir()) // run changes the working folder; this restores it
	var out bytes.Buffer
	if err := run(t.Context(), &out, t.TempDir()); err != nil {
		t.Fatalf("run: %v\n%s", err, out.String())
	}
	for _, want := range []string{
		"  reports   completed  ingest\n",
		"  audit     completed  -\n",
		"  ingest    completed  -\n",
		"reports.revenue_per_region:\n  region=apac revenue=200\n  region=eu revenue=150\n  region=us revenue=80\n",
		"audit.large_orders_per_customer:\n  customer_id=1 large_orders=1\n  customer_id=3 large_orders=1\n",
	} {
		if !strings.Contains(out.String(), want) {
			t.Errorf("output has no %q:\n%s", want, out.String())
		}
	}
}
