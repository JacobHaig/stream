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
		"amount_is_positive on orders: 3 passed, 1 dropped",
		"  order_id=104 customer_id=2 amount=-10\n\norders:\n",
		"spend_per_customer:\n  customer_id=1 spent=150 orders=2\n  customer_id=2 spent=80 orders=1\n",
	} {
		if !strings.Contains(out.String(), want) {
			t.Errorf("output has no %q:\n%s", want, out.String())
		}
	}
}
