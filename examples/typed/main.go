// Command typed shows the optional typed API (package typed): the same kind
// of pipeline, with Go structs for the rows. Use it when you want the
// compiler to check row types; the main API (package stream) needs no
// structs at all.
//
//	go run ./examples/typed
package main

import (
	"cmp"
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"
	"slices"
	"strings"

	"github.com/uhstray-io/stream/engine"
	"github.com/uhstray-io/stream/format"
	"github.com/uhstray-io/stream/source/files"
	"github.com/uhstray-io/stream/storage"
	"github.com/uhstray-io/stream/table"
	"github.com/uhstray-io/stream/typed"
)

// Order is one line of an orders file. The `json` tags name the fields.
type Order struct {
	OrderID    int64 `json:"order_id"`
	CustomerID int64 `json:"customer_id"`
	Amount     int64 `json:"amount"`
}

// Spend is one row of the spend_per_customer table: a customer and the sum
// of their orders.
type Spend = typed.KV[int64, int64]

// The small functions the pipeline uses.
func amountIsPositive(o Order) bool { return o.Amount > 0 }
func orderCustomer(o Order) int64   { return o.CustomerID }
func orderAmount(o Order) int64     { return o.Amount }

// orderFile is the input: three orders, one with a negative amount.
const orderFile = `{"order_id":101,"customer_id":1,"amount":120}
{"order_id":102,"customer_id":2,"amount":80}
{"order_id":103,"customer_id":1,"amount":-5}
`

func main() {
	if err := run(context.Background(), os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

// run is the whole program. Tests call it directly.
func run(ctx context.Context, out io.Writer) error {
	// 1. A temporary folder for the input file, the tables and the
	//    checkpoints.
	dir, err := os.MkdirTemp("", "stream-typed-")
	if err != nil {
		return err
	}
	fmt.Fprintf(out, "Data folder: %s\n", dir)

	// 2. Write the orders file.
	if err := writeFile(ctx, dir+"/landing", "orders/1.jsonl", orderFile); err != nil {
		return err
	}

	// 3. Define the pipeline. Rows are Order values.
	p := typed.NewPipeline("typed_sales", typed.Storage(dir+"/lake"))
	orderFiles := files.Source("order_files", dir+"/landing/orders", format.JSONLines[Order]())
	orders := p.StreamingTable("orders", p.Read(orderFiles),
		typed.Expect("amount_is_positive", amountIsPositive, typed.Drop))
	spend := orders.GroupBy(orderCustomer).Sum(orderAmount)
	p.MaterializedView("spend_per_customer", spend)

	// 4. Run it once.
	e := engine.New(engine.Checkpoints(dir+"/checkpoints"), engine.Logger(slog.New(slog.DiscardHandler)))
	if err := e.Add(p, engine.Triggered()); err != nil {
		return err
	}
	if err := e.Run(ctx); err != nil {
		return err
	}

	// 5. Read the table back, as Spend values.
	rows, err := table.Snapshot[Spend](ctx, dir+"/lake/spend_per_customer")
	if err != nil {
		return err
	}
	slices.SortFunc(rows, bySpendKey)
	fmt.Fprintln(out, "spend_per_customer:")
	for _, r := range rows {
		fmt.Fprintf(out, "  customer %d spent %d\n", r.Key, r.Value)
	}
	return nil
}

// bySpendKey orders Spend rows by customer.
func bySpendKey(a, b Spend) int { return cmp.Compare(a.Key, b.Key) }

// writeFile writes one file into the folder (or URL) dir.
func writeFile(ctx context.Context, dir, name, content string) error {
	b, err := storage.Open(ctx, dir)
	if err != nil {
		return err
	}
	return b.Put(ctx, name, strings.NewReader(content))
}
