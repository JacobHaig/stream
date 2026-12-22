// Command cdcsweep measures what a watermark on the sequence of an AUTO
// CDC table costs an epoch (ADR-0051, ADR-0056): after each epoch in
// which the watermark moves, the table's stage lets go of the state below
// it. It prints the report's Markdown table, so bench/ab.py can compare
// two builds of it:
//
//	go build -o /tmp/cdcsweep-base ./bench/cmd/cdcsweep    # at the base commit
//	go build -o /tmp/cdcsweep-head ./bench/cmd/cdcsweep
//	python3 -I bench/ab.py /tmp/cdcsweep-base /tmp/cdcsweep-head 5
//
// Each table kind (SCD type 1 with merge rules, plain SCD type 1, plain
// SCD type 2, SCD type 2 with merge rules) is loaded with -keys keys at
// sequence 0, then takes one epoch of a single event at sequence 1, which
// moves the watermark past the load (so the stage lets go of every key's
// load once, outside the measure), then -epochs epochs of -events events
// on random keys, a few of them deletes, with the sequence one higher each
// epoch. The watermark trails the newest sequence by -lag, so it moves
// every epoch. The step "<kind>, watermark" is those epochs with the
// watermark; "<kind>, none" is the same epochs on the same table without
// one, which never lets go of anything. A check says the two gave the
// same changes.
package main

import (
	"cmp"
	"context"
	"flag"
	"fmt"
	"math/rand/v2"
	"os"
	"slices"

	"github.com/uhstray-io/stream/bench"
	"github.com/uhstray-io/stream/internal/dataflow"
	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/zset"
)

// workload is what the flags ask for.
type workload struct {
	keys, epochs, events int
	lag                  int64
}

// The events are rows (key, seq, value, op): op 1 marks a delete.
func eventRow(key, seq, value int64, deletes bool) row.Row {
	operation := int64(0)
	if deletes {
		operation = 1
	}
	return row.Make(row.Int(key), row.Int(seq), row.Int(value), row.Int(operation))
}

func eventKey(event row.Row) row.Row        { return row.Make(event.Get(0)) }
func eventSeq(event row.Row) int64          { return event.Get(1).Int() }
func eventDeletes(event row.Row) bool       { return event.Get(3).Int() == 1 }
func eventTime(event row.Row) (int64, bool) { return eventSeq(event), true }
func current(folded row.Row) row.Row        { return folded }

// greatest keeps the greatest value: an order-free rule, which with a
// delete rule still keeps the events of each key.
func greatest(target, source row.Row) row.Row {
	if target.Get(2).Int() > source.Get(2).Int() {
		return row.Make(source.Get(0), source.Get(1), target.Get(2), source.Get(3))
	}
	return source
}

func version(folded row.Row, from, upto int64, isCurrent bool) row.Row {
	return row.Make(folded.Get(0), folded.Get(2), row.Int(from), row.Int(upto), row.Bool(isCurrent))
}

// kind is one table kind: its stage reading a floor, or without one.
type kind struct {
	name    string
	history bool
	stage   func(floor func() (int64, bool)) dataflow.Stage[row.Row, row.Row]
}

var kinds = []kind{
	{"scd1 merge", false, func(floor func() (int64, bool)) dataflow.Stage[row.Row, row.Row] {
		if floor == nil {
			return dataflow.SCD1MergeStage(eventKey, eventSeq, eventDeletes, greatest, current)
		}
		return dataflow.BoundedSCD1MergeStage(eventKey, eventSeq, eventDeletes, greatest, current, floor)
	}},
	{"scd1", false, func(floor func() (int64, bool)) dataflow.Stage[row.Row, row.Row] {
		if floor == nil {
			return dataflow.SCD1Stage(eventKey, eventSeq, eventDeletes, nil)
		}
		return dataflow.BoundedSCD1Stage(eventKey, eventSeq, eventDeletes, nil, floor)
	}},
	{"scd2", true, func(floor func() (int64, bool)) dataflow.Stage[row.Row, row.Row] {
		if floor == nil {
			return dataflow.SCD2Stage(eventKey, eventSeq, eventDeletes, version)
		}
		return dataflow.BoundedSCD2Stage(eventKey, eventSeq, eventDeletes, version, floor)
	}},
	{"scd2 merge", true, func(floor func() (int64, bool)) dataflow.Stage[row.Row, row.Row] {
		if floor == nil {
			return dataflow.SCD2MergeStage(eventKey, eventSeq, eventDeletes, greatest, version)
		}
		return dataflow.BoundedSCD2MergeStage(eventKey, eventSeq, eventDeletes, greatest, version, floor)
	}},
}

// table is a table node behind a watermark node, or behind none.
type table struct {
	mark  *dataflow.WatermarkNode[row.Row]
	table *dataflow.TableNode[row.Row, row.Row]
}

func newTable(tableKind kind, lag int64, bounded bool) *table {
	nodeKind := dataflow.AutoCDC
	if tableKind.history {
		nodeKind = dataflow.AutoCDCHistory
	}
	var floor func() (int64, bool)
	out := &table{}
	if bounded {
		mark := &dataflow.Watermark{}
		out.mark = dataflow.NewWatermark(0, mark, eventTime, lag)
		floor = mark.Load
	}
	out.table = dataflow.NewCDCTable(nodeKind, dataflow.TableConfig{Name: tableKind.name}, 0, nil, tableKind.stage(floor))
	return out
}

// step runs one epoch and returns the table's changes.
func (node *table) step(ctx context.Context, batch zset.Batch[row.Row]) (zset.Batch[row.Row], error) {
	var input any = batch
	if node.mark != nil {
		var err error
		if input, err = node.mark.Step(ctx, []any{batch}); err != nil {
			return nil, err
		}
	}
	out, err := node.table.Step(ctx, []any{input})
	if err != nil {
		return nil, err
	}
	changes, _ := out.(zset.Batch[row.Row])
	return changes, nil
}

// batches returns the load and the epochs after it.
func (work workload) batches() (zset.Batch[row.Row], []zset.Batch[row.Row]) {
	random := rand.New(rand.NewPCG(1, 2))
	load := make(zset.Batch[row.Row], work.keys)
	for key := range work.keys {
		load[key] = zset.Change[row.Row]{Row: eventRow(int64(key), 0, random.Int64N(1000), false), Weight: 1}
	}
	epochs := make([]zset.Batch[row.Row], work.epochs)
	for epoch := range epochs {
		seq := int64(epoch + 2)
		batch := make(zset.Batch[row.Row], work.events)
		for index := range batch {
			batch[index] = zset.Change[row.Row]{Row: eventRow(random.Int64N(int64(work.keys)), seq, random.Int64N(1000), random.IntN(50) == 0), Weight: 1}
		}
		epochs[epoch] = batch
	}
	return load, epochs
}

// measure loads a new table and measures the epochs on it. It returns the
// changes of each epoch, sorted.
func (work workload) measure(ctx context.Context, tableKind kind, bounded bool, load zset.Batch[row.Row], epochs []zset.Batch[row.Row]) (bench.Measure, [][]string, error) {
	node := newTable(tableKind, work.lag, bounded)
	warm := zset.Batch[row.Row]{{Row: eventRow(0, 1, 0, false), Weight: 1}}
	for _, batch := range []zset.Batch[row.Row]{load, warm} {
		if _, err := node.step(ctx, batch); err != nil {
			return bench.Measure{}, nil, err
		}
	}
	outputs := make([]zset.Batch[row.Row], len(epochs))
	measured, err := bench.Run(func() error {
		for index, batch := range epochs {
			out, err := node.step(ctx, batch)
			if err != nil {
				return err
			}
			outputs[index] = out
		}
		return nil
	})
	lines := make([][]string, len(outputs))
	for index, out := range outputs {
		for _, change := range out {
			lines[index] = append(lines[index], fmt.Sprintf("%s %d", change.Row, change.Weight))
		}
		slices.SortFunc(lines[index], cmp.Compare)
	}
	return measured, lines, err
}

func main() {
	var work workload
	flag.IntVar(&work.keys, "keys", 1_000_000, "keys loaded into each table")
	flag.IntVar(&work.epochs, "epochs", 20, "epochs measured")
	flag.IntVar(&work.events, "events", 10_000, "events in each measured epoch")
	flag.Int64Var(&work.lag, "lag", 0, "how far the watermark trails the newest sequence")
	flag.Parse()
	ctx := context.Background()
	load, epochs := work.batches()
	report := &bench.Report{
		Size: bench.Size{Name: "cdcsweep", Rows: work.keys, Users: work.keys},
		Env: []string{
			fmt.Sprintf("%d keys, %d epochs of %d events, lag %d", work.keys, work.epochs, work.events, work.lag),
			"load average before: " + bench.LoadAverage(),
		},
	}
	for _, tableKind := range kinds {
		var outputs [2][][]string
		for index, bounded := range []bool{true, false} {
			measured, lines, err := work.measure(ctx, tableKind, bounded, load, epochs)
			if err != nil {
				fmt.Fprintln(os.Stderr, err)
				os.Exit(1)
			}
			outputs[index] = lines
			step := tableKind.name + ", none"
			if bounded {
				step = tableKind.name + ", watermark"
			}
			report.Results = append(report.Results, bench.Result{Key: step, Step: step, Rows: work.epochs * work.events, M: measured})
		}
		var differs error
		if !slices.EqualFunc(outputs[0], outputs[1], slices.Equal) {
			differs = fmt.Errorf("the changes differ")
		}
		report.Checks = append(report.Checks, bench.Check{Name: tableKind.name + ": the watermark changes no output", Err: differs})
	}
	report.Env = append(report.Env, "load average after: "+bench.LoadAverage())
	report.Markdown(os.Stdout)
	if report.Failed() != nil {
		os.Exit(1)
	}
}
