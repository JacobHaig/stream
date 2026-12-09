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
		"amount_is_positive on orders: 5 passed, 1 failed",
		"has_customer on orders: 5 passed, 1 failed",
		"customers:\n  id=1 name=Ada region=eu\n  id=2 name=Bo region=apac\n",
		"  customer_id=NULL spent=50 orders=1\n",
		"revenue_per_region:\n  region=apac revenue=80\n  region=eu revenue=150\n",
	} {
		if !strings.Contains(out.String(), want) {
			t.Errorf("output has no %q:\n%s", want, out.String())
		}
	}
}
