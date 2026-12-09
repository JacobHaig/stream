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
	for _, want := range []string{
		`
pipeline   state      waited for
ingest     completed  -
analytics  completed  ingest
audit      completed  -
`,
		`
analytics.revenue_per_region:
  region=eu revenue=150
  region=us revenue=80
`,
		`
audit.large_orders:
  order_id=101 customer_id=1 amount=120
`,
	} {
		if !strings.Contains(out.String(), want) {
			t.Errorf("output has no lines%s\noutput:\n%s", want, out.String())
		}
	}
}
