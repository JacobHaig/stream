package main

import (
	"bytes"
	"os"
	"strings"
	"testing"
)

// TestRun checks what each of the four steps does: the sound pipeline
// commits, the broken consumer is refused before anything is written, the
// runtime violation leaves the table as it was, and ON VIOLATION DROP
// keeps the good rows.
func TestRun(t *testing.T) {
	var out bytes.Buffer
	if err := run(t.Context(), &out, t.TempDir()); err != nil {
		t.Fatalf("run: %v\n%s", err, out.String())
	}
	want := `
1. A contract the data meets
  orders:
    order_id=101 customer=ada amount=120
    order_id=102 customer=bo amount=80
    order_id=103 customer=ada amount=30
  per_customer:
    customer=ada spent=150
    customer=bo spent=80

2. A producer change that breaks a consumer
  refused: pipeline shop: contract: orders -> per_customer: column "amount": the promised type does not fit: want int, got string (contract orders 2.0)

3. A row that breaks the promise at run time
  refused: pipeline shop: table orders: audit contract: orders (output): column "order_id": the value is NULL and the column is declared NOT NULL: want int, got null (contract 1.0)
  orders:
    order_id=101 customer=ada amount=120
    order_id=102 customer=bo amount=80
    order_id=103 customer=ada amount=30

4. The same row under ON VIOLATION DROP
  orders:
    order_id=101 customer=ada amount=120
    order_id=102 customer=bo amount=80
    order_id=103 customer=ada amount=30
    order_id=104 customer=cy amount=40

5. The same row under ON VIOLATION QUARANTINE
  orders:
    order_id=101 customer=ada amount=120
    order_id=102 customer=bo amount=80
    order_id=103 customer=ada amount=30
    order_id=104 customer=cy amount=40
  orders_quarantine:
    _rules=contract.order_id _source=order_files _source_file=2.jsonl _source_offset=45 order_id=NULL customer=dee amount=50
`
	if !strings.HasSuffix(out.String(), want) {
		t.Errorf("output:\n%s\nwant it to end with:%s", out.String(), want)
	}
}

// TestStartRemovesItsFolder checks that a run without -dir leaves nothing
// behind: the temporary folder the example made is gone when it returns.
func TestStartRemovesItsFolder(t *testing.T) {
	tmp := t.TempDir()
	t.Setenv("TMPDIR", tmp) // os.MkdirTemp("", ...) reads these
	t.Setenv("TMP", tmp)
	t.Setenv("TEMP", tmp)
	var out bytes.Buffer
	if code := start(&out, "", false); code != 0 {
		t.Fatalf("exit code %d\n%s", code, out.String())
	}
	entries, err := os.ReadDir(tmp)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) > 0 {
		t.Errorf("%d entry left in the temporary folder: %v", len(entries), entries[0].Name())
	}
}
