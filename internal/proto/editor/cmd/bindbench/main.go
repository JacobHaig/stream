// Command bindbench measures how long the real binder takes to re-check an
// edited pipeline, so that unit H1 can say whether the editor needs an
// incremental bind at all.
//
// It compiles generated pipelines of a given size with plan.Compile, the
// same entry point `stream validate` and the engine use, against sources
// whose schemas are already in memory. No file is read and no data is
// touched, which is exactly what an editor keystroke can afford.
//
// Three measurements per shape:
//
//	full       plan.Compile over the whole pipeline
//	subset     plan.Compile over the edited table and everything downstream
//	           of it, with upstream tables replaced by a stub source that
//	           carries the schema the last compile produced
//	graph      prog.NewGraph(), the runnable graph, which full already
//	           builds once inside Compile
//
// Run it with:
//
//	go run ./internal/proto/editor/cmd/bindbench
//
// Each number is the median of -runs repetitions, with the smallest and
// largest shown, after -warmup discarded repetitions.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"slices"
	"time"

	"github.com/uhstray-io/stream/internal/proto/editor"
	"github.com/uhstray-io/stream/plan"
	"github.com/uhstray-io/stream/row"
)

func main() {
	runs := flag.Int("runs", 11, "repetitions per measurement")
	warmup := flag.Int("warmup", 3, "repetitions discarded before measuring")
	jsonPath := flag.String("json", "", "also write the results to this file")
	flag.Parse()

	shapes := []namedShape{
		{"10 nodes  (5 tables x 1 op)", editor.Shape{Tables: 5, OpsPerTable: 1, JoinEvery: 4, Columns: 12}},
		{"50 nodes  (25 tables x 1 op)", editor.Shape{Tables: 25, OpsPerTable: 1, JoinEvery: 4, Columns: 12}},
		{"50 nodes  (10 tables x 4 ops)", editor.Shape{Tables: 10, OpsPerTable: 4, JoinEvery: 4, Columns: 12}},
		{"50 nodes  (10 tables x 4 ops, 60 cols)", editor.Shape{Tables: 10, OpsPerTable: 4, JoinEvery: 4, Columns: 60}},
		{"150 nodes (50 tables x 2 ops)", editor.Shape{Tables: 50, OpsPerTable: 2, JoinEvery: 4, Columns: 12}},
		{"300 nodes (100 tables x 2 ops)", editor.Shape{Tables: 100, OpsPerTable: 2, JoinEvery: 4, Columns: 12}},
		{"600 nodes (200 tables x 2 ops)", editor.Shape{Tables: 200, OpsPerTable: 2, JoinEvery: 4, Columns: 12}},
		// The same sizes with the schema width held still, to separate the
		// cost of more nodes from the cost of wider rows.
		{"narrow 150 nodes (50 tables)", editor.Shape{Tables: 50, OpsPerTable: 2, JoinEvery: 4, Columns: 12, Narrow: true}},
		{"narrow 300 nodes (100 tables)", editor.Shape{Tables: 100, OpsPerTable: 2, JoinEvery: 4, Columns: 12, Narrow: true}},
		{"narrow 600 nodes (200 tables)", editor.Shape{Tables: 200, OpsPerTable: 2, JoinEvery: 4, Columns: 12, Narrow: true}},
		{"narrow 1500 nodes (500 tables)", editor.Shape{Tables: 500, OpsPerTable: 2, JoinEvery: 4, Columns: 12, Narrow: true}},
	}

	var report []result
	fmt.Printf("%-40s %8s %10s %10s %10s %10s\n", "shape", "tables", "full", "subset", "graph", "full/node")
	for _, shape := range shapes {
		measured := measure(shape, *runs, *warmup)
		report = append(report, measured)
		fmt.Printf("%-40s %8d %10s %10s %10s %10s\n", measured.Shape, measured.Tables,
			ms(measured.FullMedian), ms(measured.SubsetMedian), ms(measured.GraphMedian),
			ms(measured.FullMedian/time.Duration(max(1, measured.EditorNodes))))
	}
	fmt.Println()
	for _, measured := range report {
		fmt.Printf("%-40s full %s..%s  subset %s..%s  (%d runs)\n", measured.Shape,
			ms(measured.FullMin), ms(measured.FullMax), ms(measured.SubsetMin), ms(measured.SubsetMax), measured.Runs)
	}
	if *jsonPath != "" {
		data, err := json.MarshalIndent(report, "", "  ")
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		if err := os.WriteFile(*jsonPath, data, 0o644); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
	}
}

type namedShape struct {
	Label string
	Shape editor.Shape
}

type result struct {
	Shape        string
	Tables       int
	EditorNodes  int
	Runs         int
	FullMedian   time.Duration
	FullMin      time.Duration
	FullMax      time.Duration
	SubsetMedian time.Duration
	SubsetMin    time.Duration
	SubsetMax    time.Duration
	GraphMedian  time.Duration
	SubsetTables int
}

func measure(shape namedShape, runs, warmup int) result {
	ctx := context.Background()
	pipeline := editor.Generate(shape.Shape)

	program, err := plan.Compile(ctx, pipeline)
	if err != nil {
		fmt.Fprintf(os.Stderr, "compile %s: %v\n", shape.Label, err)
		os.Exit(1)
	}
	schemas := map[string]*row.Schema{}
	for _, table := range program.Tables() {
		schemas[table.Name] = table.Schema
	}

	// The edit is in the last third of the graph, the common case: the
	// user changes a gold table, not the landing source.
	edited := max(1, shape.Shape.Tables*2/3)
	subset := downstreamOf(pipeline, edited, schemas)

	full := timeRuns(runs, warmup, func() {
		if _, err := plan.Compile(ctx, pipeline); err != nil {
			panic(err)
		}
	})
	subsetTimes := timeRuns(runs, warmup, func() {
		if _, err := plan.Compile(ctx, subset); err != nil {
			panic(err)
		}
	})
	graph := timeRuns(runs, warmup, func() { program.NewGraph() })

	return result{
		Shape: shape.Label, Tables: shape.Shape.Tables, EditorNodes: shape.Shape.EditorNodes(), Runs: runs,
		FullMedian: median(full), FullMin: full[0], FullMax: full[len(full)-1],
		SubsetMedian: median(subsetTimes), SubsetMin: subsetTimes[0], SubsetMax: subsetTimes[len(subsetTimes)-1],
		GraphMedian: median(graph), SubsetTables: len(subset.Tables),
	}
}

// downstreamOf returns a pipeline holding table `from` and every table that
// reads it, directly or not. Each reference to a table outside the subset
// becomes a stub source carrying the schema the last full compile produced.
// This is the incremental re-bind an editor service would run.
func downstreamOf(pipeline *plan.Pipeline, from int, schemas map[string]*row.Schema) *plan.Pipeline {
	keep := map[string]bool{}
	for index, table := range pipeline.Tables {
		if index >= from {
			keep[table.Name] = true
		}
	}
	// plan.Compile refuses two different Source values with one name, so
	// every scan of a stubbed table shares one stub.
	stubs := map[string]*editor.StubSource{}
	out := &plan.Pipeline{Name: pipeline.Name, Storage: pipeline.Storage, Parallelism: pipeline.Parallelism}
	for index, table := range pipeline.Tables {
		if index < from {
			continue
		}
		copied := *table
		copied.Query = stubOutside(table.Query, keep, schemas, stubs)
		out.Tables = append(out.Tables, &copied)
	}
	return out
}

// stubOutside rewrites every Scan of a table that is not in keep into a
// Scan of a stub source with that table's cached schema.
func stubOutside(node plan.Node, keep map[string]bool, schemas map[string]*row.Schema, stubs map[string]*editor.StubSource) plan.Node {
	switch typed := node.(type) {
	case plan.Scan:
		if typed.Table != "" && !keep[typed.Table] {
			alias := typed.Alias
			if alias == "" {
				alias = typed.Table
			}
			stub := stubs[typed.Table]
			if stub == nil {
				stub = &editor.StubSource{SourceName: typed.Table, SourceSchema: schemas[typed.Table]}
				stubs[typed.Table] = stub
			}
			return plan.Scan{Source: stub, Alias: alias}
		}
		return typed
	case plan.Filter:
		typed.Input = stubOutside(typed.Input, keep, schemas, stubs)
		return typed
	case plan.Project:
		typed.Input = stubOutside(typed.Input, keep, schemas, stubs)
		return typed
	case plan.Aggregate:
		typed.Input = stubOutside(typed.Input, keep, schemas, stubs)
		return typed
	case plan.Distinct:
		typed.Input = stubOutside(typed.Input, keep, schemas, stubs)
		return typed
	case plan.RowNumber:
		typed.Input = stubOutside(typed.Input, keep, schemas, stubs)
		return typed
	case plan.OffsetWindow:
		typed.Input = stubOutside(typed.Input, keep, schemas, stubs)
		return typed
	case plan.Scalar:
		typed.Input = stubOutside(typed.Input, keep, schemas, stubs)
		return typed
	case plan.Join:
		typed.Left = stubOutside(typed.Left, keep, schemas, stubs)
		typed.Right = stubOutside(typed.Right, keep, schemas, stubs)
		return typed
	case plan.Union:
		inputs := make([]plan.Node, len(typed.Inputs))
		for index, input := range typed.Inputs {
			inputs[index] = stubOutside(input, keep, schemas, stubs)
		}
		typed.Inputs = inputs
		return typed
	}
	return node
}

// timeRuns returns the sorted per-call times of work. The clock on Windows
// resolves to about a millisecond, so a call that is faster than that is
// measured in batches and divided: calibrate picks a batch size that takes
// at least minBatch.
func timeRuns(runs, warmup int, work func()) []time.Duration {
	for range warmup {
		work()
	}
	batch := calibrate(work)
	times := make([]time.Duration, 0, runs)
	for range runs {
		start := time.Now()
		for range batch {
			work()
		}
		times = append(times, time.Since(start)/time.Duration(batch))
	}
	slices.Sort(times)
	return times
}

// minBatch is how long one timed batch must take for the clock's resolution
// to be noise rather than the measurement.
const minBatch = 50 * time.Millisecond

func calibrate(work func()) int {
	for batch := 1; batch < 1<<20; batch *= 2 {
		start := time.Now()
		for range batch {
			work()
		}
		if time.Since(start) >= minBatch {
			return batch
		}
	}
	return 1 << 20
}

func median(sorted []time.Duration) time.Duration { return sorted[len(sorted)/2] }

func ms(duration time.Duration) string {
	return fmt.Sprintf("%.4fms", float64(duration.Nanoseconds())/1e6)
}
