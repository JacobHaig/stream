// Command storagebytes measures what a pipeline run stores, byte by byte:
// table data files, the table commit log, the checkpoint records and the
// operator state snapshots. Nothing touches the file system. The input
// rows are made up as they are read (bench/gen), and the tables and the
// checkpoints go in an in-memory bucket, so the numbers are exact and a
// run on a busy machine gives the same bytes as a run on an idle one.
//
//	go run ./bench/cmd/storagebytes                      # every shape
//	go run ./bench/cmd/storagebytes -shape wide -rows 1e5
//	go run ./bench/cmd/storagebytes -json                # one JSON object per shape
//
// Three row shapes are measured:
//
//	narrow  four integer columns (ids, a latency and a timestamp)
//	wide    eleven columns, mostly short strings from small value sets
//	cdc     user change events run through AUTO CDC (SCD type 1)
//
// Sizes are exact and need no benchmark lock. Encode and decode speed is
// measured by the benchmarks in package table, not here.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"strconv"
	"strings"

	"github.com/uhstray-io/stream/bench/storagebytes"
)

func main() {
	shape := flag.String("shape", "all", "which shape to measure: all, narrow, wide or cdc")
	rows := flag.String("rows", "200000", "input rows per shape (1e5 and 100000 both work)")
	epochs := flag.Int("epochs", 10, "epochs the rows are spread over")
	asJSON := flag.Bool("json", false, "print one JSON object per shape instead of a table")
	flag.Parse()
	slog.SetLogLoggerLevel(slog.LevelWarn)

	count, err := parseCount(*rows)
	if err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(2)
	}
	shapes, err := storagebytes.Pick(*shape)
	if err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(2)
	}
	ctx := context.Background()
	var results []storagebytes.Result
	for _, name := range shapes {
		result, err := storagebytes.Run(ctx, storagebytes.Options{Shape: name, Rows: count, Epochs: *epochs})
		if err != nil {
			fmt.Fprintf(os.Stderr, "error: shape %s: %v\n", name, err)
			os.Exit(1)
		}
		results = append(results, result)
	}
	if *asJSON {
		encoder := json.NewEncoder(os.Stdout)
		encoder.SetIndent("", "  ")
		for _, result := range results {
			if err := encoder.Encode(result); err != nil {
				fmt.Fprintln(os.Stderr, "error:", err)
				os.Exit(1)
			}
		}
		return
	}
	fmt.Print(storagebytes.Table(results))
}

// parseCount reads a row count written as a plain integer or in the
// 1e5 form that the other benchmark commands accept.
func parseCount(text string) (int, error) {
	if value, err := strconv.Atoi(text); err == nil {
		return value, nil
	}
	value, err := strconv.ParseFloat(strings.TrimSpace(text), 64)
	if err != nil || value < 1 {
		return 0, fmt.Errorf("bad row count %q", text)
	}
	return int(value), nil
}
