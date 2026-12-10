// Command go-udf uses Go functions in a pipeline (user functions): one
// called from Go, and one registered by name and called from SQL text. It
// runs the pipeline once and prints every table.
//
//	go run ./examples/go-udf              # a new temporary folder, removed at the end
//	go run ./examples/go-udf -keep        # keep that folder and say where it is
//	go run ./examples/go-udf -dir ./demo  # uses ./demo (must be new or empty)
package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"path/filepath"
	"strings"

	"github.com/uhstray-io/stream"
	"github.com/uhstray-io/stream/engine"
)

// orders is the input: five orders. The country is written in different
// ways; the function normalizeCountry cleans it.
const orders = `{"order_id":101,"customer_id":1,"country":" nl","amount":120}
{"order_id":102,"customer_id":2,"country":"DE","amount":80}
{"order_id":103,"customer_id":1,"country":"NL ","amount":60}
{"order_id":104,"customer_id":3,"country":"de","amount":300}
{"order_id":105,"customer_id":2,"country":"De","amount":40}
`

// tables lists the tables in the order they are printed.
var tables = []string{"orders", "spend_per_customer", "vips"}

// normalizeCountry is a plain Go function: trim the spaces and use capital
// letters. A user function must be pure (the same arguments always give the
// same result) and safe to call from several goroutines at once.
func normalizeCountry(country string) string {
	return strings.ToUpper(strings.TrimSpace(country))
}

// isVIP says whether a customer who spent this much in this country is a
// VIP. The bar is higher in some countries.
func isVIP(country string, spent int64) bool {
	if country == "DE" {
		return spent >= 200
	}
	return spent >= 150
}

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

	// 3. Wrap the Go functions as user functions. The name is how SQL text
	//    calls them. Func1 and Func2 check the argument and result types
	//    when the program is compiled; stream.Func takes any function and
	//    checks them when the pipeline is built.
	normalize := stream.Func1("normalize_country", normalizeCountry)
	vip := stream.Func2("is_vip", isVIP)

	// 4. Call a function from Go: Call gives an expression, like
	//    stream.Col. Here it replaces the country column with the clean one.
	lake := filepath.Join(dir, "lake")
	pipeline := stream.NewPipeline("shop", stream.Storage(lake))
	raw := pipeline.ReadFiles("order_files", landing, stream.JSON)
	clean := raw.WithColumn("country", normalize.Call(stream.Col("country")))
	pipeline.StreamingTable("orders", clean)

	// 5. Spend per customer and country.
	spend := pipeline.SQL("spend", `
		SELECT customer_id, country, sum(amount) AS spent
		FROM orders
		GROUP BY customer_id, country`)
	pipeline.MaterializedView("spend_per_customer", spend)

	// 6. Call a function from SQL text: register it on the pipeline first.
	//    Then pipeline.SQL, Where("...") and .sql files can call it by name.
	pipeline.Register(vip)
	pipeline.MaterializedView("vips", spend.Where("is_vip(country, spent)"))

	// 7. Run it once.
	pipelineEngine := engine.New(engine.Checkpoints(filepath.Join(lake, "_checkpoints")))
	if err := pipelineEngine.Add(pipeline, engine.Triggered()); err != nil {
		return err
	}
	if err := pipelineEngine.Run(ctx); err != nil {
		return err
	}

	// 8. Print every table.
	for _, name := range tables {
		table, err := stream.ReadSnapshot(ctx, pipeline.TableLocation(name))
		if err != nil {
			return err
		}
		fmt.Fprintf(out, "\n%s:\n", name)
		for _, line := range table.Lines() {
			fmt.Fprintf(out, "  %s\n", line)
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
