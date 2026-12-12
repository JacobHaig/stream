// Command statebudget measures what a memory budget costs and buys for a
// pipeline whose join keeps more state than the budget allows.
//
//	go run ./bench/cmd/statebudget -backend memory -json a.json
//	go run ./bench/cmd/statebudget -backend spine -budget 80MiB -json b.json
//
// The pipeline is one inner join of two streaming tables, both read from
// generated JSON files, with a streaming table over the join so that every
// joined row is kept and neither side of the index is narrowed away. The
// join is the operator phase 0 of the distributed compute plan moves onto
// the spine, and the two sides of its index are the state the budget is
// about.
//
// # What it reports
//
// The peak resident set of the process as the operating system gives it,
// the state on disk, the input rows a second, and the checksum of every
// table. The checksums are what makes two runs comparable: a run that was
// faster because it built different tables measures nothing.
//
// # Why GOMEMLIMIT
//
// A budget bounds what the operator state holds; the collector decides
// what the process holds. At the default GOGC the heap may reach twice the
// live data, so a budget alone does not bound the resident set. With
// -backend spine the command derives a runtime memory limit from the
// budget and says what it set, exactly as internal/spine's own harness
// does. Pass -memlimit to set one by hand, or -memlimit 0 for none.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io/fs"
	"log/slog"
	"math/rand/v2"
	"os"
	"path/filepath"
	"runtime/debug"
	"strconv"
	"strings"
	"time"

	stream "github.com/uhstray-io/stream"
	"github.com/uhstray-io/stream/engine"
	"github.com/uhstray-io/stream/internal/memstat"
	"github.com/uhstray-io/stream/table"
)

func main() { os.Exit(run()) }

// pipelineName is the name of the pipeline, and so the folder its state
// goes in.
const pipelineName = "statebudget"

// recordEnd ends a line of JSON input. It is a raw literal holding one
// newline.
const recordEnd = `
`

// tables are the tables the report checksums, in pipeline order.
var tables = []string{"customers", "orders", "orders_by_city"}

func run() int {
	backend := flag.String("backend", "memory", "memory (Go maps, the default) or spine (sorted runs on local disk)")
	budgetText := flag.String("budget", "80MiB", "memory the keyed operator state may hold, with -backend spine")
	memLimitText := flag.String("memlimit", "auto", "the runtime memory limit: auto (from the budget), off, or a size")
	customers := flag.Int("customers", 1_500_000, "rows on the right of the join")
	orders := flag.Int("orders", 1_500_000, "rows on the left of the join")
	perFile := flag.Int("per-file", 100_000, "rows in one input file")
	dir := flag.String("dir", "", "run folder, empty or new (default: a new temporary folder)")
	keep := flag.Bool("keep", false, "keep the run folder")
	jsonOut := flag.String("json", "", "write the run's figures to this file as JSON")
	seed := flag.Uint64("seed", 1, "random seed of the generated input")
	showLog := flag.Bool("log", false, "print the engine's own log to standard error")
	flag.Parse()

	budget, err := parseSize(*budgetText)
	if err != nil {
		fmt.Fprintln(os.Stderr, "statebudget: -budget:", err)
		return 2
	}
	if *backend != "memory" && *backend != "spine" {
		fmt.Fprintf(os.Stderr, "statebudget: -backend %q: want memory or spine\n", *backend)
		return 2
	}
	if *backend == "memory" {
		budget = 0
	}

	work := *dir
	if work == "" {
		made, err := os.MkdirTemp("", "stream-statebudget-")
		if err != nil {
			fmt.Fprintln(os.Stderr, "statebudget:", err)
			return 1
		}
		work = made
	}
	if abs, err := filepath.Abs(work); err == nil {
		work = abs
	}
	if !*keep {
		defer os.RemoveAll(work)
	}

	memLimit, err := memoryLimit(*memLimitText, budget)
	if err != nil {
		fmt.Fprintln(os.Stderr, "statebudget: -memlimit:", err)
		return 2
	}
	if memLimit > 0 {
		debug.SetMemoryLimit(memLimit)
	}

	landing := filepath.Join(work, "landing")
	fmt.Printf("statebudget %s: %d customers, %d orders, budget %s, memory limit %s, in %s\n",
		*backend, *customers, *orders, mib(budget), mib(memLimit), work)
	inputRows, inputBytes, err := generate(landing, *customers, *orders, *perFile, *seed)
	if err != nil {
		fmt.Fprintln(os.Stderr, "statebudget: generate:", err)
		return 1
	}
	fmt.Printf("input       %d rows, %s in %d files\n", inputRows, mib(inputBytes),
		countFiles(filepath.Join(landing, "customers"))+countFiles(filepath.Join(landing, "orders")))

	start := time.Now()
	counters := &spineCounters{}
	if *showLog {
		counters.echo = slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelDebug})
	}
	if err := runPipeline(context.Background(), work, landing, budget, counters); err != nil {
		fmt.Fprintln(os.Stderr, "statebudget: run:", err)
		return 1
	}
	wall := time.Since(start)

	report, err := collect(work, *backend, budget, memLimit, inputRows, wall)
	report.Spine = counters.found
	if err != nil {
		fmt.Fprintln(os.Stderr, "statebudget:", err)
		return 1
	}
	print(report)
	if *jsonOut != "" {
		if err := writeJSON(*jsonOut, report); err != nil {
			fmt.Fprintln(os.Stderr, "statebudget: json:", err)
			return 1
		}
		fmt.Println("json:", *jsonOut)
	}
	return 0
}

// pipeline is one inner join of two streaming tables, with a streaming
// table over it. Both sides of the join keep real columns, so neither
// index collapses: a join that needs nothing from one side holds one empty
// row per key, which would make the state the key count and not the rows.
func pipeline(storage, landing string) *stream.Pipeline {
	built := stream.NewPipeline(pipelineName, stream.Storage(storage))
	built.StreamingTable("customers", built.ReadFiles("customer_files", filepath.Join(landing, "customers"), stream.JSON))
	built.StreamingTable("orders", built.ReadFiles("order_files", filepath.Join(landing, "orders"), stream.JSON))
	joined := built.ReadTable("orders").Join(built.ReadTable("customers"), "customer = customer_id")
	built.StreamingTable("orders_by_city", joined.SelectExpr("order_id", "city", "amount", "note", "name"))
	return built
}

// runPipeline runs the pipeline once over everything in the landing
// folder, as `stream run --once` would.
func runPipeline(ctx context.Context, work, landing string, budget int64, collector slog.Handler) error {
	options := []engine.Option{
		engine.Checkpoints(filepath.Join(work, "lake", "checkpoints")),
		engine.Logger(slog.New(collector)),
		engine.Retries(0),
	}
	if budget > 0 {
		options = append(options, engine.StateBudget(budget, filepath.Join(work, "lake", "state")))
	}
	running := engine.New(options...)
	built := pipeline(filepath.Join(work, "lake", "tables"), landing)
	if err := running.Add(built, engine.Triggered()); err != nil {
		return err
	}
	if err := running.Run(ctx); err != nil {
		return err
	}
	for _, status := range running.Status() {
		if status.LastError != nil {
			return status.LastError
		}
	}
	return nil
}

// generate writes the input files: the customers, then the orders, each
// kind in its own folder.
func generate(landing string, customers, orders, perFile int, seed uint64) (rows int64, bytes int64, err error) {
	cities := []string{"oslo", "rome", "lisbon", "tallinn", "porto", "bergen", "valletta", "riga"}
	notes := strings.Repeat("x", 48)
	customerRows, customerBytes, err := generateInto(filepath.Join(landing, "customers"), customers, perFile,
		func(out *strings.Builder, number int) {
			fmt.Fprintf(out, `{"customer_id":%d,"city":%q,"name":"customer-%d"}`+recordEnd, number, cities[number%len(cities)], number)
		})
	if err != nil {
		return customerRows, customerBytes, err
	}
	random := rand.New(rand.NewPCG(seed, seed+1))
	orderRows, orderBytes, err := generateInto(filepath.Join(landing, "orders"), orders, perFile,
		func(out *strings.Builder, number int) {
			fmt.Fprintf(out, `{"order_id":%d,"customer":%d,"amount":%d,"note":%q}`+recordEnd,
				number, random.IntN(customers), random.IntN(1000), notes)
		})
	return customerRows + orderRows, customerBytes + orderBytes, err
}

// generateInto writes count rows into dir, perFile to a file. Each kind of
// row gets its own folder because a source infers its schema from the
// first file it reads, so two shapes in one folder is one shape with the
// other's columns missing.
func generateInto(dir string, count, perFile int, line func(out *strings.Builder, number int)) (rows int64, bytes int64, err error) {
	if err := os.MkdirAll(dir, 0o777); err != nil {
		return 0, 0, err
	}
	var out strings.Builder
	file := 0
	flush := func() error {
		file++
		data := out.String()
		bytes += int64(len(data))
		out.Reset()
		return os.WriteFile(filepath.Join(dir, fmt.Sprintf("part-%06d.json", file)), []byte(data), 0o666)
	}
	for at := range count {
		line(&out, at)
		rows++
		if (at+1)%perFile == 0 {
			if err := flush(); err != nil {
				return rows, bytes, err
			}
		}
	}
	if out.Len() > 0 {
		if err := flush(); err != nil {
			return rows, bytes, err
		}
	}
	return rows, bytes, nil
}

// Report is what one run measured.
type Report struct {
	Backend      string  `json:"backend"`
	Budget       int64   `json:"state_budget_bytes"`
	MemoryLimit  int64   `json:"memory_limit_bytes"`
	InputRows    int64   `json:"input_rows"`
	WallMS       int64   `json:"wall_ms"`
	RowsPerSec   float64 `json:"input_rows_per_second"`
	PeakRSS      int64   `json:"peak_rss_bytes"`
	PeakPrivate  int64   `json:"peak_private_bytes"`
	RSSOverLimit float64 `json:"peak_rss_over_memory_limit"`
	// PrivateOverBudget is the figure a budget is answerable for: what
	// the process committed for itself against what the operator state
	// was allowed to hold.
	PrivateOverBudget float64            `json:"peak_private_over_budget"`
	StateDisk         int64              `json:"state_disk_bytes"`
	StateRuns         int                `json:"state_run_files"`
	StateRatio        float64            `json:"state_over_budget"`
	LakeDisk          int64              `json:"lake_disk_bytes"`
	Tables            map[string]Check   `json:"tables"`
	Spine             map[string]float64 `json:"spine,omitempty"`
}

// Check is a table's row count and a checksum that does not depend on the
// order the rows were written in.
type Check struct {
	Rows     int64  `json:"rows"`
	Checksum string `json:"checksum"`
}

func collect(work, backend string, budget, memLimit, inputRows int64, wall time.Duration) (Report, error) {
	_, peak := memstat.Resident()
	_, peakPrivate := memstat.Private()
	stateBytes, runs := treeBytes(filepath.Join(work, "lake", "state"))
	lakeBytes, _ := treeBytes(filepath.Join(work, "lake"))
	report := Report{
		Backend: backend, Budget: budget, MemoryLimit: memLimit,
		InputRows: inputRows, WallMS: wall.Milliseconds(), PeakRSS: peak,
		PeakPrivate: peakPrivate,
		StateDisk:   stateBytes, StateRuns: runs, LakeDisk: lakeBytes,
		Tables: map[string]Check{},
	}
	if wall > 0 {
		report.RowsPerSec = float64(inputRows) / wall.Seconds()
	}
	if memLimit > 0 {
		report.RSSOverLimit = float64(peak) / float64(memLimit)
	}
	if budget > 0 {
		report.StateRatio = float64(stateBytes) / float64(budget)
		report.PrivateOverBudget = float64(peakPrivate) / float64(budget)
	}
	for _, name := range tables {
		location := filepath.Join(work, "lake", "tables", name)
		schema, changes, err := table.RowSnapshot(context.Background(), location)
		if err != nil {
			return report, fmt.Errorf("snapshot %s: %w", name, err)
		}
		_ = schema
		var count, sum int64
		for _, change := range changes {
			count += change.Weight
			sum += change.Weight * int64(hashString(change.Row.Encoding()))
		}
		report.Tables[name] = Check{Rows: count, Checksum: fmt.Sprintf("%016x", uint64(sum))}
	}
	return report, nil
}

// hashString is FNV-1a 64 over a row's encoding: the same in every process
// and on every build, so two runs can be compared by their checksums.
func hashString(text string) uint64 {
	const offset, prime = uint64(14695981039346656037), uint64(1099511628211)
	hash := offset
	for at := range len(text) {
		hash = (hash ^ uint64(text[at])) * prime
	}
	return hash
}

func print(report Report) {
	fmt.Printf("wall        %s, %.0f input rows a second\n", time.Duration(report.WallMS)*time.Millisecond, report.RowsPerSec)
	fmt.Printf("peak RSS    %s working set, %s committed", mib(report.PeakRSS), mib(report.PeakPrivate))
	if report.MemoryLimit > 0 {
		fmt.Printf(", %.2fx the memory limit", report.RSSOverLimit)
	}
	fmt.Println()
	if report.Backend == "spine" {
		fmt.Printf("state       %s on disk in %d run files, %.2fx the budget\n",
			mib(report.StateDisk), report.StateRuns, report.StateRatio)
	}
	fmt.Printf("lake        %s on disk\n", mib(report.LakeDisk))
	if lookups := report.Spine["lookups"]; lookups > 0 {
		reads := report.Spine["cacheHits"] + report.Spine["cacheMisses"]
		fmt.Printf("lookups     %.0f, %.1f block reads each, %.0f%% of them missed the cache\n",
			lookups, reads/lookups, 100*report.Spine["cacheMisses"]/max(reads, 1))
		fmt.Printf("spine work  %.0f runs written, %.0f compactions, %s written; %.1fs sorting, %.1fs flushing, %.1fs merging\n",
			report.Spine["runsWritten"], report.Spine["compactions"], mib(int64(report.Spine["bytesWritten"])),
			report.Spine["sortSeconds"], report.Spine["flushSeconds"], report.Spine["mergeSeconds"])
	}
	for _, name := range tables {
		check := report.Tables[name]
		fmt.Printf("table       %-16s %10d rows  %s\n", name, check.Rows, check.Checksum)
	}
}

func writeJSON(path string, report Report) error {
	file, err := os.Create(path)
	if err != nil {
		return err
	}
	encoder := json.NewEncoder(file)
	encoder.SetIndent("", "  ")
	return errors.Join(encoder.Encode(report), file.Close())
}

// collectorHeadroom is the share of the budget the collector is given
// above everything the state may hold. It is the same shape of figure
// internal/spine's harness derives its limit from.
const collectorHeadroom = 4

// memoryLimit returns the runtime memory limit to set: none for "off" or
// for a run with no budget, a size when one is given, and otherwise what
// the budget plus the resident set the process already holds plus the
// collector's room above both comes to.
func memoryLimit(text string, budget int64) (int64, error) {
	switch {
	case text == "off" || text == "0":
		return 0, nil
	case text != "auto":
		return parseSize(text)
	case budget <= 0:
		return 0, nil
	}
	base, _ := memstat.Resident()
	// The engine holds the epoch's rows and the table writers' buffers
	// beside the state, which the budget says nothing about. Giving the
	// limit the budget again covers them without making the limit a
	// figure the budget cannot be read out of.
	return base + 2*budget + budget/collectorHeadroom, nil
}

// parseSize reads a size: a number of bytes, or one with a KiB, MiB or GiB
// suffix.
func parseSize(text string) (int64, error) {
	text = strings.TrimSpace(text)
	for suffix, scale := range map[string]int64{"KiB": 1 << 10, "MiB": 1 << 20, "GiB": 1 << 30} {
		if rest, found := strings.CutSuffix(text, suffix); found {
			value, err := strconv.ParseInt(strings.TrimSpace(rest), 10, 64)
			return value * scale, err
		}
	}
	return strconv.ParseInt(text, 10, 64)
}

func treeBytes(dir string) (bytes int64, runs int) {
	filepath.WalkDir(dir, func(_ string, entry fs.DirEntry, err error) error {
		if err != nil || entry.IsDir() {
			return nil
		}
		if info, err := entry.Info(); err == nil {
			bytes += info.Size()
		}
		if strings.HasSuffix(entry.Name(), ".run") {
			runs++
		}
		return nil
	})
	return bytes, runs
}

func countFiles(dir string) int {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return 0
	}
	return len(entries)
}

func mib(bytes int64) string {
	if bytes == 0 {
		return "none"
	}
	return fmt.Sprintf("%.1f MiB", float64(bytes)/(1<<20))
}

// spineCounters picks the one record the engine logs about its disk-backed
// operator state out of the log and throws the rest away. Reading it from
// the log rather than from the engine keeps the figure in one place: what
// the harness reports is what an operator would see in its own logs.
type spineCounters struct {
	found map[string]float64
	echo  slog.Handler
}

func (counters *spineCounters) Enabled(context.Context, slog.Level) bool { return true }

func (counters *spineCounters) Handle(ctx context.Context, record slog.Record) error {
	if counters.echo != nil {
		_ = counters.echo.Handle(ctx, record)
	}
	if record.Message != "disk-backed operator state" {
		return nil
	}
	counters.found = map[string]float64{}
	record.Attrs(func(attr slog.Attr) bool {
		switch value := attr.Value.Any().(type) {
		case int64:
			counters.found[attr.Key] = float64(value)
		case float64:
			counters.found[attr.Key] = value
		}
		return true
	})
	return nil
}

func (counters *spineCounters) WithAttrs([]slog.Attr) slog.Handler { return counters }
func (counters *spineCounters) WithGroup(string) slog.Handler      { return counters }
