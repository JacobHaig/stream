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
		`full refresh needed: table spend_per_customer: breaking: rename column "spent" to "total"`,
		"spend_per_customer  full_refresh  full refresh requested",
	} {
		if !strings.Contains(out.String(), want) {
			t.Errorf("output has no %q:\n%s", want, out.String())
		}
	}
	// After the full refresh, the table is built again with the new name.
	want := `
spend_per_customer:
  customer_id=1 total=150
  customer_id=2 total=80
  customer_id=3 total=60
`
	if !strings.HasSuffix(out.String(), want) {
		t.Errorf("output:\n%s\nwant it to end with:%s", out.String(), want)
	}
}
