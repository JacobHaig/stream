// Command go-typed shows the optional typed API (package typed): a
// pipeline whose rows are Go structs, so the compiler checks the row types.
// The main API (package stream) needs no structs at all; use this one only
// when you want that check.
//
//	go run ./examples/go-typed              # a new temporary folder, removed at the end
//	go run ./examples/go-typed -keep        # keep that folder and say where it is
//	go run ./examples/go-typed -dir ./demo  # uses ./demo (must be new or empty)
package main

import (
	"cmp"
	"context"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"path/filepath"
	"slices"

	"github.com/uhstray-io/stream/engine"
	"github.com/uhstray-io/stream/format"
	"github.com/uhstray-io/stream/source/files"
	"github.com/uhstray-io/stream/table"
	"github.com/uhstray-io/stream/typed"
	"github.com/uhstray-io/stream/zset"
)

// Order is one line of an orders file. The `json` tags name the fields.
type Order struct {
	OrderID    int64 `json:"order_id"`
	CustomerID int64 `json:"customer_id"`
	Amount     int64 `json:"amount"`
}

// Spend is one row of the spend_per_customer table: a customer (Key) and
// the sum of their orders (Value).
type Spend = typed.KV[int64, int64]

// The small functions the pipeline uses. They take and return Go types,
// so a mistake (such as a wrong field type) does not compile.
func amountIsPositive(order Order) bool { return order.Amount > 0 }
func orderCustomer(order Order) int64   { return order.CustomerID }
func orderAmount(order Order) int64     { return order.Amount }

// orders is the input: four orders, one with a negative amount.
const orders = `{"order_id":101,"customer_id":1,"amount":120}
{"order_id":102,"customer_id":2,"amount":80}
{"order_id":103,"customer_id":1,"amount":30}
{"order_id":104,"customer_id":1,"amount":-5}
`

func main() {
	dir := flag.String("dir", "", "folder for the input files, tables and checkpoints (default: a new temporary folder, removed at the end)")
	keep := flag.Bool("keep", false, "keep the temporary folder instead of removing it")
	flag.Parse()
	slog.SetLogLoggerLevel(slog.LevelWarn) // show only the engine's warnings and errors
	os.Exit(start(os.Stdout, *dir, *keep))
}

// start runs the example in dir, or in a new temporary folder that it
// removes at the end, unless keep is given. It returns the exit code
// instead of exiting, so that the removal also runs after an error and
// after Ctrl-C.
func start(out io.Writer, dir string, keep bool) int {
	if dir == "" {
		tmp, err := os.MkdirTemp("", "stream-example-")
		if err != nil {
			fmt.Fprintln(os.Stderr, "error:", err)
			return 1
		}
		dir = tmp
		if keep {
			defer fmt.Fprintln(out, "kept:", tmp)
		} else {
			defer os.RemoveAll(tmp)
		}
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	if err := run(ctx, out, dir); err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		return 1
	}
	return 0
}

// run is the whole example. The test calls it.
func run(ctx context.Context, out io.Writer, dir string) error {
	// 1. Choose the folder that holds everything.
	dir, err := newFolder(dir)
	if err != nil {
		return err
	}
	fmt.Fprintf(out, "Data folder: %s\n", dir)

	// 2. Write the input file into landing/orders/.
	landing := filepath.Join(dir, "landing", "orders")
	if err := writeFile(filepath.Join(landing, "1.jsonl"), orders); err != nil {
		return err
	}

	// 3. A source of Order values: the files in landing/orders/, read as
	//    JSON Lines into the Order struct.
	orderFiles := files.Source("order_files", landing, format.JSONLines[Order]())

	// 4. Define the pipeline. Its streams are typed: pipeline.Read gives
	//    a stream of Order, and the rule is a Go function on an Order.
	lake := filepath.Join(dir, "lake")
	pipeline := typed.NewPipeline("typed_shop", typed.Storage(lake))
	valid := pipeline.StreamingTable("orders", pipeline.Read(orderFiles),
		typed.Expect("amount_is_positive", amountIsPositive, typed.Drop))

	// 5. Spend per customer: group by a Go function, and sum another. The
	//    result is a stream of Spend, kept in a materialized view.
	spend := valid.GroupBy(orderCustomer).Sum(orderAmount)
	pipeline.MaterializedView("spend_per_customer", spend)

	// 6. Run it once. The engine runs typed pipelines just as it runs the
	//    others.
	pipelineEngine := engine.New(engine.Checkpoints(filepath.Join(lake, "_checkpoints")))
	if err := pipelineEngine.Add(pipeline, engine.Triggered()); err != nil {
		return err
	}
	if err := pipelineEngine.Run(ctx); err != nil {
		return err
	}

	// 7. Read the tables back as Go values: ReadTyped returns each distinct
	//    value and its number of copies.
	stored, err := table.ReadTyped[Order](ctx, filepath.Join(lake, "orders"))
	if err != nil {
		return err
	}
	slices.SortFunc(stored, func(left, right zset.Change[Order]) int { return cmp.Compare(left.Row.OrderID, right.Row.OrderID) })
	fmt.Fprintln(out, "\norders:")
	for order, copies := range stored.Rows() {
		for range copies {
			fmt.Fprintf(out, "  order %d: customer %d, amount %d\n", order.OrderID, order.CustomerID, order.Amount)
		}
	}

	rows, err := table.ReadTyped[Spend](ctx, filepath.Join(lake, "spend_per_customer"))
	if err != nil {
		return err
	}
	slices.SortFunc(rows, func(left, right zset.Change[Spend]) int { return cmp.Compare(left.Row.Key, right.Row.Key) })
	fmt.Fprintln(out, "\nspend_per_customer:")
	for row, copies := range rows.Rows() {
		for range copies {
			fmt.Fprintf(out, "  customer %d spent %d\n", row.Key, row.Value)
		}
	}
	return nil
}

// newFolder returns the absolute path of dir. dir must be new or empty:
// the files of an earlier run were read already, and the example would
// have nothing to do.
func newFolder(dir string) (string, error) {
	if entries, _ := os.ReadDir(dir); len(entries) > 0 {
		return "", fmt.Errorf("folder %s is not empty: choose a new or empty folder", dir)
	}
	return filepath.Abs(dir)
}

// writeFile writes one input file, and the folders above it.
func writeFile(path, content string) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	return os.WriteFile(path, []byte(content), 0o644)
}
