package partitionexec

import (
	"context"
	"errors"
	"fmt"
	"runtime/debug"
	"sync"
	"time"

	"github.com/uhstray-io/stream/internal/dataflow"
	"github.com/uhstray-io/stream/plan"
	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/zset"
)

// ErrBroken is returned (wrapped) by an executor after an epoch failed. Some
// operators have applied that epoch and others have not, so it must be
// replaced by one that is restored from a checkpoint.
var ErrBroken = errors.New("partitionexec: an earlier epoch failed")

// Executor runs the epochs of one pipeline on partitions. Its methods must
// not be called at the same time.
type Executor struct {
	program *plan.Program
	layout  Layout
	steps   []step
	outputs []output
	slots   []*dataflow.Graph // the operators of each slot, with its state
	// routers has one graph for each partition that never runs: only its
	// key functions are used. They keep scratch state and build keys in
	// memory that many keys share, so a partition must not use those of an
	// operator, of its own or of another.
	routers []routing
	changed [][]bool // by slot and node: the state differs from the last checkpoint
	chains  [][]chain
	failed  error
}

// routing is what one partition finds the owner of a row with.
type routing struct {
	router
	keys [][]func(row.Row) row.Row // by node and input
}

// New compiles a pipeline for a layout. The options are those of
// plan.Compile.
func New(ctx context.Context, pipeline *plan.Pipeline, layout Layout, options ...plan.CompileOption) (*Executor, error) {
	if err := layout.check(); err != nil {
		return nil, err
	}
	if pipeline == nil {
		return nil, errors.New("partitionexec: nil pipeline")
	}
	if err := checkQueries(pipeline); err != nil {
		return nil, err
	}
	program, err := plan.Compile(ctx, pipeline, options...)
	if err != nil {
		return nil, err
	}
	executor := &Executor{program: program}
	for range layout.Slots {
		executor.slots = append(executor.slots, program.NewGraph())
	}
	if executor.steps, executor.outputs, err = topology(executor.slots[0]); err != nil {
		return nil, err
	}
	executor.changed = make([][]bool, layout.Slots)
	executor.chains = make([][]chain, layout.Slots)
	for slot := range layout.Slots {
		executor.changed[slot] = make([]bool, len(executor.steps))
		executor.chains[slot] = make([]chain, len(executor.steps))
	}
	return executor, executor.Assign(layout)
}

// Assign changes which partition runs which slots, from the next epoch on.
// The number of slots must stay what it is. State stays where it is: in one
// process every partition can reach every slot.
func (executor *Executor) Assign(layout Layout) error {
	if err := layout.check(); err != nil {
		return err
	}
	if layout.Slots != len(executor.slots) {
		return fmt.Errorf("%w: %d slots, but the pipeline has %d", ErrLayout, layout.Slots, len(executor.slots))
	}
	for len(executor.routers) < len(layout.Owners) {
		graph := executor.program.NewGraph()
		keys := make([][]func(row.Row) row.Row, graph.Len())
		for _, node := range graph.Nodes() {
			keys[node.ID()], _ = dataflow.RowKeys(node)
		}
		executor.routers = append(executor.routers, routing{keys: keys})
	}
	executor.layout = layout
	return nil
}

// Program returns the compiled pipeline.
func (executor *Executor) Program() *plan.Program { return executor.program }

// Delta is what one epoch changes in one table.
type Delta struct {
	Table  string
	Schema *row.Schema
	Rows   zset.Batch[row.Row]
	// Expectations are the counts of the table's rules over all slots.
	Expectations []dataflow.ExpectationResult
}

// Work is where one partition spent the time of an epoch.
type Work struct {
	Route   time.Duration // finding the owner of rows and sending them
	Collect time.Duration // putting together what was sent, and sorting it
	Step    time.Duration // in the operators
	Commit  time.Duration // putting the deltas in the order they are committed in
	Wait    time.Duration // for other partitions
	Sent    int64         // rows that went through an exchange
}

// Busy is the time the partition did not wait.
func (work Work) Busy() time.Duration { return work.Route + work.Collect + work.Step + work.Commit }

// Result is the outcome of one epoch.
type Result struct {
	Deltas []Delta // one for each table, in the order of Program.Tables
	Work   []Work  // one for each partition
	// What a Runner does around the partitions; an Executor leaves it zero.
	Read   time.Duration // planning the epoch and reading the sources
	Tables time.Duration // committing the deltas, one table after another
	State  time.Duration // saving the state, and the commit record
}

// epoch is one epoch while it runs. Its slices are by node and slot: a slot's
// element is written by the partition that owns the slot, and read by others
// only after the gate that the slot passes next.
type epoch struct {
	sources map[string]plan.Batch
	done    [][]dataflow.RowBatch // what each node gave
	given   []*gate               // by node: all slots have done it
	parcels [][][]parcel          // by node, then input
	sent    []*gate               // by node: all slots have sent its inputs
	ordered [][]parcel            // by output: the rows on their way to the commit order
	posted  []*gate               // by output
	deltas  [][]dataflow.RowBatch // by output: what each slot commits
}

// Step runs one epoch. batches are the new rows of each source by name; a
// source that is missing has none. After an error the executor is broken.
func (executor *Executor) Step(ctx context.Context, batches map[string]plan.Batch) (*Result, error) {
	if executor.failed != nil {
		return nil, fmt.Errorf("%w: %w", ErrBroken, executor.failed)
	}
	for name := range batches {
		if !executor.hasSource(name) {
			return nil, fmt.Errorf("partitionexec: pipeline %s has no source %q", executor.program.Name(), name)
		}
	}
	result, err := executor.run(ctx, batches)
	if err != nil {
		executor.failed = err
		return nil, err
	}
	return result, nil
}

func (executor *Executor) hasSource(name string) bool {
	for _, next := range executor.steps {
		if next.role == reads && next.source == name {
			return true
		}
	}
	return false
}

// run runs the partitions and puts their results together.
func (executor *Executor) run(parent context.Context, batches map[string]plan.Batch) (*Result, error) {
	slots := len(executor.slots)
	nodes := len(executor.steps)
	run := &epoch{sources: batches, done: make([][]dataflow.RowBatch, nodes), given: make([]*gate, nodes),
		parcels: make([][][]parcel, nodes), sent: make([]*gate, nodes)}
	for index, next := range executor.steps {
		run.done[index], run.given[index], run.sent[index] = make([]dataflow.RowBatch, slots), newGate(slots), newGate(slots)
		if next.role == exchange {
			run.parcels[index] = make([][]parcel, len(next.inputs))
			for input := range next.inputs {
				run.parcels[index][input] = make([]parcel, slots)
			}
		}
	}
	for range executor.outputs {
		run.ordered = append(run.ordered, make([]parcel, slots))
		run.posted = append(run.posted, newGate(slots))
		run.deltas = append(run.deltas, make([]dataflow.RowBatch, slots))
	}

	ctx, cancel := context.WithCancelCause(parent)
	defer cancel(nil)
	result := &Result{Work: make([]Work, len(executor.layout.Owners))}
	var group sync.WaitGroup
	for partition := range executor.layout.Owners {
		group.Go(func() {
			worker := &worker{executor: executor, run: run, owned: executor.layout.Owners[partition],
				routing: &executor.routers[partition], work: &result.Work[partition]}
			if err := worker.walk(ctx); err != nil {
				cancel(err) // the first one stays the cause
			}
		})
	}
	group.Wait()
	if err := context.Cause(ctx); err != nil {
		return nil, err
	}
	for index, table := range executor.outputs {
		result.Deltas = append(result.Deltas, executor.delta(table, run.deltas[index]))
	}
	return result, nil
}

// delta puts the parts of all slots together.
func (executor *Executor) delta(table output, parts []dataflow.RowBatch) Delta {
	whole := Delta{Table: table.name, Schema: parts[0].Schema}
	total := 0
	for _, part := range parts {
		total += len(part.Rows)
	}
	if total > 0 {
		whole.Rows = make(zset.Batch[row.Row], 0, total)
	}
	for _, part := range parts {
		whole.Rows = append(whole.Rows, part.Rows...)
	}
	for _, graph := range executor.slots {
		counts := graph.Node(table.node).(dataflow.Table).Expectations()
		if whole.Expectations == nil {
			whole.Expectations = append(whole.Expectations, counts...)
			continue
		}
		for index, count := range counts {
			whole.Expectations[index].Passed += count.Passed
			whole.Expectations[index].Failed += count.Failed
		}
	}
	return whole
}

// worker is one partition during one epoch.
type worker struct {
	executor *Executor
	run      *epoch
	owned    []int
	routing  *routing
	work     *Work
	label    string // of the node it runs, for a panic
	since    time.Time
}

// lap adds the time since the last lap to one part of the work.
func (worker *worker) lap(part *time.Duration) {
	now := time.Now()
	*part += now.Sub(worker.since)
	worker.since = now
}

// wait waits for a gate.
func (worker *worker) wait(ctx context.Context, passed *gate) error {
	err := passed.wait(ctx)
	worker.lap(&worker.work.Wait)
	return err
}

// walk runs every node for the slots of the partition, in the order of the
// graph, and then orders the deltas. A panic, for example in a user
// function, is returned as an error.
func (worker *worker) walk(ctx context.Context) (err error) {
	defer func() {
		if value := recover(); value != nil {
			if cause, isRaised := dataflow.Raised(value); isRaised {
				err = fmt.Errorf("%s: %w", worker.label, cause)
				return
			}
			err = fmt.Errorf("partitionexec: %s: panic: %v\n%s", worker.label, value, debug.Stack())
		}
	}()
	worker.since = time.Now()
	for index := range worker.executor.steps {
		next := &worker.executor.steps[index]
		worker.label = next.label
		if err := worker.prepare(ctx, next); err != nil {
			return err
		}
		for _, slot := range worker.owned {
			if err := ctx.Err(); err != nil {
				return context.Cause(ctx)
			}
			if err := worker.step(ctx, next, slot); err != nil {
				return fmt.Errorf("%s: %w", next.label, err)
			}
		}
		worker.run.given[index].pass(len(worker.owned))
	}
	for index, table := range worker.executor.outputs {
		worker.label = "delta of table " + table.name
		if err := worker.deliver(ctx, index, table); err != nil {
			return err
		}
	}
	return nil
}

// prepare does what has to happen in all slots before one of them can run a
// node.
func (worker *worker) prepare(ctx context.Context, next *step) error {
	switch next.role {
	case gathers:
		for _, input := range next.inputs {
			if err := worker.wait(ctx, worker.run.given[input]); err != nil {
				return err
			}
		}
	case exchange:
		for input, from := range next.inputs {
			key := worker.routing.keys[next.node][input]
			for _, slot := range worker.owned {
				batch := worker.run.done[from][slot]
				worker.run.parcels[next.node][input][slot] = worker.routing.split(batch, worker.executor.layout.Slots, key)
				worker.work.Sent += int64(len(batch.Rows))
			}
		}
		worker.run.sent[next.node].pass(len(worker.owned))
		worker.lap(&worker.work.Route)
		return worker.wait(ctx, worker.run.sent[next.node])
	}
	return nil
}

// step runs one node for one slot.
func (worker *worker) step(ctx context.Context, next *step, slot int) error {
	run := worker.run
	var inputs []dataflow.RowBatch
	switch next.role {
	case reads:
		batch := run.sources[next.source]
		slots := worker.executor.layout.Slots
		first, last := slot*len(batch.Rows)/slots, (slot+1)*len(batch.Rows)/slots
		inputs = []dataflow.RowBatch{{Schema: batch.Schema, Rows: batch.Rows[first:last:last]}}
	case gathers:
		pieces := make([][]dataflow.RowBatch, len(next.inputs))
		for input, from := range next.inputs {
			pieces[input] = run.done[from]
		}
		inputs = share(pieces, slot, worker.executor.layout.Slots)
	case exchange:
		for input, from := range next.inputs {
			got := collect(run.parcels[next.node][input], slot)
			if !worker.executor.steps[from].ordered {
				sortRows(got.Rows)
			}
			inputs = append(inputs, got)
		}
	default:
		for _, from := range next.inputs {
			inputs = append(inputs, run.done[from][slot])
		}
	}
	worker.lap(&worker.work.Collect)

	boxed := make([]any, len(inputs))
	moved := false
	for index, input := range inputs {
		boxed[index] = input
		moved = moved || len(input.Rows) > 0
	}
	out, err := worker.executor.slots[slot].Node(next.node).Step(ctx, boxed)
	if err != nil {
		return err
	}
	batch, ok := out.(dataflow.RowBatch)
	if !ok {
		return fmt.Errorf("partitionexec: the output is %T, want rows", out)
	}
	run.done[next.node][slot] = batch
	if next.stateful && (moved || len(batch.Rows) > 0) {
		worker.executor.changed[slot][next.node] = true
	}
	worker.lap(&worker.work.Step)
	return nil
}

// deliver puts a table's delta in the order in which it is committed. Equal
// rows can be in two slots, for example when a projection dropped the key,
// so the rows go through one more exchange, by the row itself.
func (worker *worker) deliver(ctx context.Context, index int, table output) error {
	run := worker.run
	if table.ordered {
		for _, slot := range worker.owned {
			run.deltas[index][slot] = run.done[table.node][slot]
		}
		return nil
	}
	whole := func(content row.Row) row.Row { return content }
	for _, slot := range worker.owned {
		run.ordered[index][slot] = worker.routing.split(run.done[table.node][slot], worker.executor.layout.Slots, whole)
	}
	run.posted[index].pass(len(worker.owned))
	worker.lap(&worker.work.Commit)
	if err := worker.wait(ctx, run.posted[index]); err != nil {
		return err
	}
	for _, slot := range worker.owned {
		got := collect(run.ordered[index], slot)
		run.deltas[index][slot] = dataflow.RowBatch{Schema: got.Schema, Rows: commitOrder(got.Rows)}
	}
	worker.lap(&worker.work.Commit)
	return nil
}
