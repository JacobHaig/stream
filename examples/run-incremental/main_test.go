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
	// The second run writes only what changed.
	want := `
== Run 2: one new file ==
epochs: 1, changes written: 5
  orders:
    + order_id=104 customer_id=3 amount=50
    + order_id=105 customer_id=1 amount=10
  spend_per_customer:
    - customer_id=1 spent=150
    + customer_id=1 spent=160
    + customer_id=3 spent=50
`
	if !strings.Contains(out.String(), want) {
		t.Errorf("output:\n%s\nwant it to contain:%s", out.String(), want)
	}
	// The third run has nothing to do.
	if !strings.Contains(out.String(), "== Run 3: no new file ==\nepochs: 0, changes written: 0\n") {
		t.Errorf("run 3 wrote something:\n%s", out.String())
	}
}
