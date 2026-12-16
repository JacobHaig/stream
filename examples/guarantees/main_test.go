package main

import (
	"bytes"
	"io"
	"os"
	"strings"
	"testing"

	"github.com/uhstray-io/stream/table"
)

func setup(t *testing.T) {
	t.Helper()
	t.Chdir(t.TempDir())
	if err := os.CopyFS(".", project); err != nil {
		t.Fatal(err)
	}
}

func TestGuarantees(t *testing.T) {
	setup(t)
	var output bytes.Buffer
	if err := run(t.Context(), &output); err != nil {
		t.Fatalf("%v\n%s", err, output.String())
	}
	for _, want := range []string{
		"Paused after commit: rows_per_epoch used 3, limit 2",
		"Freshness breach: second.jsonl is waiting.",
		"Fresh again.",
		"orders\n  order_id=101 amount=120\n  order_id=103 amount=80\n  order_id=104 amount=35\norders_quarantine",
		"_rules=positive_amount",
		"order_id=102 amount=-5",
		"orders version 1 read orders.jsonl",
		"orders version 2 read second.jsonl",
	} {
		if !strings.Contains(output.String(), want) {
			t.Errorf("missing %q in:\n%s", want, output.String())
		}
	}
}

func TestRejectedOrders(t *testing.T) {
	for _, test := range []struct{ name, row, want string }{
		{"contract", `{"order_id":null,"amount":20}`, "declared NOT NULL"},
		{"gate", `{"order_id":101,"amount":20}`, "gate one_per_order failed"},
	} {
		t.Run(test.name, func(t *testing.T) {
			setup(t)
			const path = "landing/orders.jsonl"
			rows, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(path, append(rows, test.row+"\n"...), 0o644); err != nil {
				t.Fatal(err)
			}
			if err := run(t.Context(), io.Discard); err == nil || !strings.Contains(err.Error(), test.want) {
				t.Fatalf("got %v, want %q", err, test.want)
			}
			for _, location := range []string{"_lake/orders", "_lake/orders_quarantine"} {
				commits, err := table.Log(t.Context(), location)
				if err != nil {
					t.Fatal(err)
				}
				if len(commits) != 0 {
					t.Errorf("%s has %d commits after a rejected epoch", location, len(commits))
				}
			}
		})
	}
}
