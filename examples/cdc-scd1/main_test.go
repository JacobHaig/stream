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
customers after the first batch:
  id=1 name=Ada region=eu
  id=2 name=Bo region=us
  id=3 name=Cy region=apac

What the second batch changed (- removed, + added):
  - id=3 name=Cy region=apac
  + id=3 name=Cy region=us
  + id=5 name=Eve region=apac
`
	if !strings.HasSuffix(out.String(), want) {
		t.Errorf("output:\n%s\nwant it to end with:%s", out.String(), want)
	}
}
