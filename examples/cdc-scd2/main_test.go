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
customer_history after the second batch:
  id=1 name=Ada region=eu __START_AT=2 __END_AT=NULL
  id=1 name=Ada region=nl __START_AT=1 __END_AT=2
  id=2 name=Bo region=apac __START_AT=2 __END_AT=3
  id=2 name=Bo region=us __START_AT=1 __END_AT=2
  id=2 name=Bo region=us __START_AT=3 __END_AT=NULL
  id=3 name=Cy region=apac __START_AT=1 __END_AT=2
`
	if !strings.HasSuffix(out.String(), want) {
		t.Errorf("output:\n%s\nwant it to end with:%s", out.String(), want)
	}
}
