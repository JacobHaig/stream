// Command partitionexec measures what partitions do to the speed of one
// pipeline on one machine (check 1.5 of the distributed compute plan).
//
//	go run ./bench/cmd/partitionexec
//	go run ./bench/cmd/partitionexec -partitions 1,2,4 -trials 7 -rows 50000
//	go run ./bench/cmd/partitionexec -store
//
// The pipeline has three keyed operators over made-up orders and customers:
// a join, the sums of each customer, and the sums of each region over the
// join. A first epoch fills the state, and the epochs after it, with one
// retraction for every two additions, are measured.
//
// # What is compared
//
// Each trial is a process of its own with as many cores (GOMAXPROCS) as
// partitions, and the variants take turns, so that a change of the load of
// the machine meets all of them:
//
//   - graph is the pipeline as the engine runs it, on one graph. It uses its
//     cores too: it runs nodes at the same time, and large batches are split
//     inside some operators.
//   - parts is the same pipeline on partitions.
//
// With -store, parts runs from checkpoint to checkpoint on local disk, with
// the commits of the tables and of the state, and graph is left out.
//
// Every trial prints a checksum of all deltas, and the command fails unless
// they are the same for all: a variant that made other tables measures
// nothing.
//
// # What limits it
//
// Next to the speedup, the report says where the time of the partitions
// went. The shares of one epoch add up to its wall time times the cores:
//
//   - operators, route, collect and order are work. If their total grows
//     with the partitions, then cores got slower or more was done.
//   - wait is a partition without work: uneven slots, or a core that was
//     not there.
//   - outside is everything that one goroutine does before and after the
//     partitions ran: putting the deltas together, and with -store reading
//     the sources and committing. Of that, a second table gives the wall
//     time of reading, of committing the tables one after another, and of
//     saving the state, which every partition does for its own slots.
//
// The default sizes are small and use two cores. More partitions need a
// machine with nothing else to do.
package main

import (
	"bytes"
	"cmp"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"hash/fnv"
	"io"
	"math/rand/v2"
	"os"
	"os/exec"
	"runtime"
	"runtime/metrics"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/uhstray-io/stream/internal/dataflow"
	"github.com/uhstray-io/stream/internal/partitionexec"
	"github.com/uhstray-io/stream/plan"
	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/storage"
	"github.com/uhstray-io/stream/zset"
)

// settings is what the flags ask for. A trial gets them as JSON.
type settings struct {
	Variant    string // graph or parts, of a trial
	Partitions int    // of a trial
	Slots      int
	Fill       int // rows of the first epoch
	Rows       int // rows of a measured epoch
	Epochs     int // measured epochs
	Customers  int
	Regions    int
	Hot        int // percent of the orders that are of one customer
	Seed       uint64
	Store      bool
	MaxMemory  int64 // MiB of resident set at which a trial stops, 0 for none
}

// trial is what one process measured. Times are in nanoseconds and of all
// measured epochs together.
type trial struct {
	Wall     int64
	Operator int64 // of all partitions together, as the next ones
	Route    int64
	Collect  int64
	Order    int64
	Wait     int64
	Busiest  int64   // the work of the partition with the most of it, epoch by epoch
	Sent     int64   // rows through an exchange
	Read     int64   // the sources and the plan, with -store
	Tables   int64   // committing them, with -store
	State    int64   // saving it and the commit record, with -store
	Garbage  float64 // CPU seconds of the garbage collector
	Resident int64   // peak resident set in bytes, as the parent saw it
	Checksum uint64
	Changes  int // rows in all deltas
}

// trialFlag makes the process run one trial.
const trialFlag = "-trial"

func main() {
	var err error
	if len(os.Args) == 3 && os.Args[1] == trialFlag {
		err = runTrial(os.Args[2])
	} else {
		err = compare()
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "partitionexec:", err)
		os.Exit(1)
	}
}

func compare() error {
	var given settings
	list := flag.String("partitions", "1,2", "the numbers of partitions, and of cores, to compare")
	trials := flag.Int("trials", 5, "processes for each variant")
	flag.IntVar(&given.Slots, "slots", partitionexec.DefaultSlots, "slots of the pipeline")
	flag.IntVar(&given.Fill, "fill", 60_000, "orders in the first epoch, which is not measured")
	flag.IntVar(&given.Rows, "rows", 20_000, "changes of orders in a measured epoch")
	flag.IntVar(&given.Epochs, "epochs", 6, "measured epochs")
	flag.IntVar(&given.Customers, "customers", 10_000, "customers, which the orders are joined with")
	flag.IntVar(&given.Regions, "regions", 500, "regions of the customers")
	flag.IntVar(&given.Hot, "hot", 0, "percent of the orders that are of one customer")
	flag.Uint64Var(&given.Seed, "seed", 1, "seed of the input")
	flag.BoolVar(&given.Store, "store", false, "commit tables and checkpoints to a temporary folder")
	flag.Int64Var(&given.MaxMemory, "max-rss", 1024, "stop when a process has had a resident set of more MiB than this, 0 for no limit")
	jsonOut := flag.String("json", "", "write all trials to this file as JSON")
	flag.Parse()

	var variants []settings
	for _, text := range strings.Split(*list, ",") {
		partitions, err := strconv.Atoi(strings.TrimSpace(text))
		if err != nil || partitions < 1 {
			return fmt.Errorf("-partitions: %q is not a number of partitions", text)
		}
		if partitions > runtime.NumCPU() {
			return fmt.Errorf("-partitions: %d, but the machine has %d cores", partitions, runtime.NumCPU())
		}
		given.Partitions = partitions
		for _, variant := range []string{"graph", "parts"} {
			if given.Store && variant == "graph" {
				continue
			}
			given.Variant = variant
			variants = append(variants, given)
		}
	}
	if *trials < 1 || given.Epochs < 1 || given.Rows < 1 || given.Customers < 1 || given.Regions < 1 {
		return errors.New("-trials, -epochs, -rows, -customers and -regions must be at least 1")
	}

	measured := make([][]trial, len(variants))
	for round := range *trials {
		for turn := range variants {
			// Every other round goes backwards, so that no variant is always
			// behind the same one.
			index := turn
			if round%2 == 1 {
				index = len(variants) - 1 - turn
			}
			got, err := startTrial(variants[index])
			if err != nil {
				return fmt.Errorf("%s on %d: %w", variants[index].Variant, variants[index].Partitions, err)
			}
			measured[index] = append(measured[index], got)
		}
	}
	for index, results := range measured {
		for _, got := range results {
			if got.Checksum != measured[0][0].Checksum || got.Changes != measured[0][0].Changes {
				return fmt.Errorf("%s on %d made other tables than %s on %d: %d changes with checksum %x, want %d with %x", variants[index].Variant,
					variants[index].Partitions, variants[0].Variant, variants[0].Partitions, got.Changes, got.Checksum, measured[0][0].Changes, measured[0][0].Checksum)
			}
		}
	}
	report(os.Stdout, variants, measured)
	if *jsonOut == "" {
		return nil
	}
	content, err := json.MarshalIndent(map[string]any{"variants": variants, "trials": measured}, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(*jsonOut, content, 0o644)
}

// startTrial runs one trial in a process with a core for each partition.
func startTrial(work settings) (trial, error) {
	content, err := json.Marshal(work)
	if err != nil {
		return trial{}, err
	}
	program, err := os.Executable()
	if err != nil {
		return trial{}, err
	}
	command := exec.Command(program, trialFlag, string(content))
	command.Env = append(os.Environ(), "GOMAXPROCS="+strconv.Itoa(work.Partitions))
	command.Stderr = os.Stderr
	out, err := command.Output()
	if err != nil {
		return trial{}, err
	}
	var got trial
	if err := json.Unmarshal(out, &got); err != nil {
		return trial{}, fmt.Errorf("the trial printed %q: %w", out, err)
	}
	got.Resident = peakResident(command.ProcessState)
	return got, work.checkMemory(got.Resident)
}

// checkMemory returns an error when a process had more memory than allowed.
func (work settings) checkMemory(resident int64) error {
	if work.MaxMemory > 0 && resident > work.MaxMemory<<20 {
		return fmt.Errorf("the resident set reached %d MiB, and the limit is %d", resident>>20, work.MaxMemory)
	}
	return nil
}

func runTrial(text string) error {
	var work settings
	if err := json.Unmarshal([]byte(text), &work); err != nil {
		return err
	}
	got, err := measure(context.Background(), work)
	if err != nil {
		return err
	}
	return json.NewEncoder(os.Stdout).Encode(got)
}

// stepper runs one epoch. One graph gives a result with deltas only.
type stepper func(ctx context.Context, epoch int) (*partitionexec.Result, error)

func measure(ctx context.Context, work settings) (trial, error) {
	orders, customers := work.input()
	if err := work.checkMemory(ownResident()); err != nil {
		return trial{}, err
	}
	folder := ""
	if work.Store {
		made, err := os.MkdirTemp("", "partitionexec-")
		if err != nil {
			return trial{}, err
		}
		defer os.RemoveAll(made)
		folder = made
	}
	pipeline := pipelineOf(orders, customers, folder)
	step, err := work.open(ctx, pipeline, folder, orders, customers)
	if err != nil {
		return trial{}, err
	}
	var got trial
	var before float64
	for epoch := range work.Epochs + 1 {
		if epoch == 1 {
			runtime.GC() // what filling the state left behind is not measured
			before = collectorSeconds()
		}
		began := time.Now()
		result, err := step(ctx, epoch)
		took := time.Since(began)
		if err != nil {
			return trial{}, err
		}
		for _, delta := range result.Deltas {
			got.add(epoch, delta)
		}
		if err := work.checkMemory(ownResident()); err != nil {
			return trial{}, err
		}
		if epoch == 0 {
			continue
		}
		got.Wall += took.Nanoseconds()
		got.Read += result.Read.Nanoseconds()
		got.Tables += result.Tables.Nanoseconds()
		got.State += result.State.Nanoseconds()
		var busiest time.Duration
		for _, part := range result.Work {
			got.Operator += part.Step.Nanoseconds()
			got.Route += part.Route.Nanoseconds()
			got.Collect += part.Collect.Nanoseconds()
			got.Order += part.Commit.Nanoseconds()
			got.Wait += part.Wait.Nanoseconds()
			got.Sent += part.Sent
			busiest = max(busiest, part.Busy())
		}
		got.Busiest += busiest.Nanoseconds()
	}
	got.Garbage = collectorSeconds() - before
	return got, nil
}

// open returns what runs the epochs of a variant.
func (work settings) open(ctx context.Context, pipeline *plan.Pipeline, folder string, sources ...*scripted) (stepper, error) {
	if work.Variant == "graph" {
		program, err := plan.Compile(ctx, pipeline)
		if err != nil {
			return nil, err
		}
		graph := program.NewGraph()
		return func(ctx context.Context, epoch int) (*partitionexec.Result, error) {
			batches := map[dataflow.NodeID]any{}
			for _, node := range graph.Sources() {
				for _, source := range sources {
					if source.name == node.Name() {
						batches[node.ID()] = source.batches[epoch]
					}
				}
			}
			result, err := graph.Exec(ctx, batches)
			if err != nil {
				return nil, err
			}
			made := &partitionexec.Result{}
			for _, node := range graph.Tables() {
				batch, _ := result.Output(node.ID()).(plan.Batch)
				made.Deltas = append(made.Deltas, partitionexec.Delta{Table: node.Name(), Schema: batch.Schema, Rows: batch.Rows})
			}
			return made, nil
		}, nil
	}
	layout, err := partitionexec.Even(work.Slots, work.Partitions)
	if err != nil {
		return nil, err
	}
	if work.Store {
		checkpoints, err := storage.Open(ctx, folder+"/checkpoints")
		if err != nil {
			return nil, err
		}
		runner, err := partitionexec.Open(ctx, pipeline, checkpoints, layout)
		if err != nil {
			return nil, err
		}
		return func(ctx context.Context, _ int) (*partitionexec.Result, error) {
			result, err := runner.RunEpoch(ctx)
			if err == nil && result == nil {
				return nil, errors.New("there was no epoch to run")
			}
			return result, err
		}, nil
	}
	executor, err := partitionexec.New(ctx, pipeline, layout)
	if err != nil {
		return nil, err
	}
	return func(ctx context.Context, epoch int) (*partitionexec.Result, error) {
		batches := map[string]plan.Batch{}
		for _, source := range sources {
			batches[source.name] = source.batches[epoch]
		}
		return executor.Step(ctx, batches)
	}, nil
}

// add puts a delta into the checksum. The order of the rows does not count,
// as one graph has another than the partitions.
func (got *trial) add(epoch int, delta partitionexec.Delta) {
	changes := zset.Consolidate(delta.Rows)
	got.Changes += len(changes)
	for _, change := range changes {
		digest := fnv.New64a()
		var numbers [16]byte
		binary.LittleEndian.PutUint64(numbers[:8], uint64(epoch))
		binary.LittleEndian.PutUint64(numbers[8:], uint64(change.Weight))
		digest.Write(numbers[:])
		io.WriteString(digest, delta.Table)
		io.WriteString(digest, change.Row.Encoding())
		got.Checksum += digest.Sum64()
	}
}

// collectorSeconds is the CPU time of the garbage collector so far.
func collectorSeconds() float64 {
	sample := []metrics.Sample{{Name: "/cpu/classes/gc/total:cpu-seconds"}}
	metrics.Read(sample)
	if sample[0].Value.Kind() != metrics.KindFloat64 {
		return 0
	}
	return sample[0].Value.Float64()
}

// scripted is a source whose batches are in memory. An offset is how many of
// them have been read, and an epoch reads one.
type scripted struct {
	name    string
	schema  *row.Schema
	batches []plan.Batch
}

func (source *scripted) Name() string                                { return source.name }
func (source *scripted) Schema(context.Context) (*row.Schema, error) { return source.schema, nil }

func place(offset []byte) int {
	count, _ := strconv.Atoi(string(offset))
	return count
}

func (source *scripted) Latest(_ context.Context, from []byte) ([]byte, error) {
	if place(from) >= len(source.batches) {
		return from, nil
	}
	return strconv.AppendInt(nil, int64(place(from)+1), 10), nil
}

func (source *scripted) Read(_ context.Context, from, upto []byte) (plan.Batch, error) {
	if bytes.Equal(from, upto) {
		return plan.Batch{Schema: source.schema}, nil
	}
	return source.batches[place(upto)-1], nil
}

// input makes the batches of all epochs: the first fills the state.
func (work settings) input() (orders, customers *scripted) {
	whole := func(name string, columns ...string) *scripted {
		made := make([]row.Column, len(columns))
		for index, column := range columns {
			made[index] = row.Column{ID: index + 1, Name: column, Kind: row.KindInt, Nullable: true}
		}
		return &scripted{name: name, schema: row.MustSchema(made...)}
	}
	orders = whole("orders", "id", "customer", "amount")
	customers = whole("customers", "customer", "region")
	random := rand.New(rand.NewPCG(work.Seed, 5))
	var live []row.Row
	last := int64(0)
	order := func() row.Row {
		last++
		customer := random.Int64N(int64(work.Customers))
		if random.IntN(100) < work.Hot {
			customer = 0
		}
		made := row.Make(row.Int(last), row.Int(customer), row.Int(random.Int64N(1000)))
		live = append(live, made)
		return made
	}
	for epoch := range work.Epochs + 1 {
		sales, people := plan.Batch{Schema: orders.schema}, plan.Batch{Schema: customers.schema}
		count := work.Rows
		if epoch == 0 {
			count = work.Fill
			for customer := range work.Customers {
				people.Rows = append(people.Rows, zset.Change[row.Row]{Weight: 1,
					Row: row.Make(row.Int(int64(customer)), row.Int(int64(customer%work.Regions)))})
			}
		}
		for index := range count {
			if epoch > 0 && index%3 == 2 {
				gone := random.IntN(len(live))
				sales.Rows = append(sales.Rows, zset.Change[row.Row]{Row: live[gone], Weight: -1})
				live[gone] = live[len(live)-1]
				live = live[:len(live)-1]
				continue
			}
			sales.Rows = append(sales.Rows, zset.Change[row.Row]{Row: order(), Weight: 1})
		}
		orders.batches = append(orders.batches, sales)
		customers.batches = append(customers.batches, people)
	}
	return orders, customers
}

// pipelineOf returns the pipeline over the two sources.
func pipelineOf(orders, customers plan.Source, folder string) *plan.Pipeline {
	sums := func(input plan.Node, key string) plan.Node {
		return plan.Aggregate{Input: input, Keys: []plan.Item{{Expr: plan.C(key)}}, Aggs: []plan.Agg{
			{Func: plan.AggSum, Args: []plan.Expr{plan.C("amount")}, Name: "total"}, {Func: plan.AggCount, Name: "orders"}}}
	}
	view := func(name string, query plan.Node) *plan.Table {
		return &plan.Table{Name: name, Kind: plan.MaterializedView, Query: query}
	}
	made := &plan.Pipeline{Name: "partitionexec", Tables: []*plan.Table{
		view("placed", plan.Project{
			Input: plan.Join{Left: plan.Scan{Source: orders, Alias: "ord"}, Right: plan.Scan{Source: customers, Alias: "cus"},
				Kind: plan.InnerJoin, On: plan.Eq(plan.C("ord.customer"), plan.C("cus.customer"))},
			Items: []plan.Item{{Expr: plan.C("ord.id")}, {Expr: plan.C("cus.region")}, {Expr: plan.C("ord.amount")}}}),
		view("per_customer", sums(plan.Scan{Source: orders}, "customer")),
		view("per_region", sums(plan.Scan{Table: "placed"}, "region")),
	}}
	if folder != "" {
		made.Storage = folder + "/lake"
	}
	return made
}

// report prints a table of the variants, and where the time went.
func report(out io.Writer, variants []settings, measured [][]trial) {
	given := variants[0]
	fmt.Fprintf(out, "%d epochs of %d changes after %d orders of %d customers, %d slots, %d trials of each variant, %s/%s with %d cores\n",
		given.Epochs, given.Rows, given.Fill, given.Customers, given.Slots, len(measured[0]), runtime.GOOS, runtime.GOARCH, runtime.NumCPU())
	fmt.Fprintf(out, "checksum of all deltas: %x, the same in every trial\n\n", measured[0][0].Checksum)

	wall := func(got trial) float64 { return float64(got.Wall) }
	walls := map[string]float64{} // the median of each variant by name
	name := func(variant settings) string { return variant.Variant + "-" + strconv.Itoa(variant.Partitions) }
	for index, variant := range variants {
		walls[name(variant)] = middle(measured[index], wall)
	}
	smallest := slices.MinFunc(variants, func(one, two settings) int { return cmp.Compare(one.Partitions, two.Partitions) }).Partitions
	fmt.Fprintf(out, "%-10s %28s %12s %10s %10s %8s\n", "variant", "ms an epoch (min, max)", "changes/s", "speedup", "peak MiB", "GC cpu s")
	for index, variant := range variants {
		results := measured[index]
		epochs := float64(variant.Epochs)
		least, most := wall(results[0]), wall(results[0])
		for _, got := range results {
			least, most = min(least, wall(got)), max(most, wall(got))
		}
		median := walls[name(variant)]
		// speedup is against the same variant on the fewest partitions.
		fmt.Fprintf(out, "%-10s %10.2f (%6.2f, %6.2f) %12.0f %10.2f %10.0f %8.2f\n", name(variant),
			median/epochs/1e6, least/epochs/1e6, most/epochs/1e6, float64(variant.Rows)*epochs/(median/1e9),
			walls[variant.Variant+"-"+strconv.Itoa(smallest)]/median,
			middle(results, func(got trial) float64 { return float64(got.Resident) })/(1<<20),
			middle(results, func(got trial) float64 { return got.Garbage }))
	}

	if !given.Store {
		fmt.Fprintf(out, "\npartitions against one graph, the pipeline as the engine runs it (above 1: partitions are faster)\n")
		fmt.Fprintf(out, "%-10s %20s %20s\n", "variant", "on the same cores", "graph on "+strconv.Itoa(smallest))
		for _, variant := range variants {
			if variant.Variant == "parts" {
				median := walls[name(variant)]
				fmt.Fprintf(out, "%-10s %20.2f %20.2f\n", name(variant),
					walls["graph-"+strconv.Itoa(variant.Partitions)]/median, walls["graph-"+strconv.Itoa(smallest)]/median)
			}
		}
	}

	fmt.Fprintf(out, "\nwhere the time of the partitions went, in core-ms an epoch (medians)\n")
	fmt.Fprintf(out, "%-10s %10s %10s %10s %10s %10s %10s %10s %10s %10s\n", "variant", "operators", "route", "collect", "order", "work", "wait", "outside", "uneven", "rows sent")
	for index, variant := range variants {
		if variant.Variant != "parts" {
			continue
		}
		share := func(part func(got trial) float64) float64 {
			return middle(measured[index], part) / float64(variant.Epochs) / 1e6
		}
		partitions := float64(variant.Partitions)
		// uneven is the work of the busiest partition over that of an
		// average one: what the speedup would lose with nothing else.
		uneven := middle(measured[index], func(got trial) float64 { return float64(got.Busiest) * partitions / float64(got.busy()) })
		fmt.Fprintf(out, "%-10s %10.2f %10.2f %10.2f %10.2f %10.2f %10.2f %10.2f %10.2f %10.0f\n", name(variant),
			share(func(got trial) float64 { return float64(got.Operator) }), share(func(got trial) float64 { return float64(got.Route) }),
			share(func(got trial) float64 { return float64(got.Collect) }), share(func(got trial) float64 { return float64(got.Order) }),
			share(func(got trial) float64 { return float64(got.busy()) }), share(func(got trial) float64 { return float64(got.Wait) }),
			share(func(got trial) float64 { return float64(got.Wall)*partitions - float64(got.busy()+got.Wait) }), uneven,
			middle(measured[index], func(got trial) float64 { return float64(got.Sent) })/float64(variant.Epochs))
	}
	if !given.Store {
		return
	}
	fmt.Fprintf(out, "\nwhat a run does around the partitions, in wall ms an epoch (medians)\n%-10s %10s %10s %10s\n", "variant", "read", "tables", "state")
	for index, variant := range variants {
		share := func(part func(got trial) int64) float64 {
			return middle(measured[index], func(got trial) float64 { return float64(part(got)) }) / float64(variant.Epochs) / 1e6
		}
		fmt.Fprintf(out, "%-10s %10.2f %10.2f %10.2f\n", name(variant), share(func(got trial) int64 { return got.Read }),
			share(func(got trial) int64 { return got.Tables }), share(func(got trial) int64 { return got.State }))
	}
}

// busy is the work of all partitions together.
func (got trial) busy() int64 { return got.Operator + got.Route + got.Collect + got.Order }

// middle returns the median of one figure of the trials.
func middle(results []trial, figure func(got trial) float64) float64 {
	figures := make([]float64, len(results))
	for index, got := range results {
		figures[index] = figure(got)
	}
	slices.Sort(figures)
	half := len(figures) / 2
	if len(figures)%2 == 0 {
		return (figures[half-1] + figures[half]) / 2
	}
	return figures[half]
}
