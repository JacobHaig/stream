// Package typedtest runs pipelines in memory, epoch by epoch, without the
// engine. It provides an in-memory replayable Source, an in-memory Sink, and
// a Harness that reads every table's deltas and integrated contents.
//
//	src := typedtest.NewSource[Order]("orders")
//	p := typed.NewPipeline("test")
//	orders := p.StreamingTable("orders", p.Read(src))
//
//	h := typedtest.MustNew(t, p)
//	src.Insert(Order{ID: 1, Amount: 10})
//	h.MustStep(t)
//	got := typedtest.Contents(h, orders) // map[Order]int64
//
// The reference evaluator for property tests is in package
// typed/internal/ref.
package typedtest

import (
	"bytes"
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"

	"github.com/uhstray-io/stream/internal/dataflow"
	"github.com/uhstray-io/stream/typed"
	"github.com/uhstray-io/stream/zset"
)

// Harness runs a built pipeline one epoch at a time, in memory. It is not
// safe for concurrent use.
type Harness struct {
	g       *dataflow.Graph
	epoch   uint64
	offsets map[string][]byte
	deltas  map[string][]any // per table, the output of every epoch
}

// New builds p and returns a harness for the new graph. Every call gives an
// independent run with fresh operator state.
func New(p *typed.Pipeline) (*Harness, error) {
	g, err := p.Build()
	if err != nil {
		return nil, err
	}
	h := &Harness{g: g, offsets: map[string][]byte{}, deltas: map[string][]any{}}
	for _, t := range g.Tables() {
		h.deltas[t.Name()] = nil
	}
	return h, nil
}

// MustNew is New that fails the test on error.
func MustNew(tb testing.TB, p *typed.Pipeline) *Harness {
	tb.Helper()
	h, err := New(p)
	if err != nil {
		tb.Fatal(err)
	}
	return h
}

// Epoch returns the number of epochs run successfully.
func (h *Harness) Epoch() uint64 { return h.epoch }

// Step runs one epoch: it reads everything new from every source, runs the
// graph, and commits each table's delta to its ExportTo sinks.
//
// Like the engine, Step is all or nothing for the pipeline: on error (for
// example a Fail expectation) the operator state and source offsets roll
// back to where they were. Sinks see the epoch only if the graph ran; a
// sink error after another sink committed is not undone (sinks are
// idempotent by epoch, so a retried Step commits again safely).
func (h *Harness) Step(ctx context.Context) error {
	var saved bytes.Buffer
	if err := h.g.Snapshot(&saved); err != nil {
		return err
	}
	rollback := func(err error) error {
		if rerr := h.g.Restore(bytes.NewReader(saved.Bytes())); rerr != nil {
			return fmt.Errorf("%w (and rollback failed: %v)", err, rerr)
		}
		return err
	}
	res, next, err := h.exec(ctx)
	if err != nil {
		return rollback(err)
	}
	epoch := h.epoch + 1
	for _, t := range h.g.Tables() {
		for _, s := range t.Sinks() {
			if err := s.Commit(ctx, epoch, res.Output(t.ID())); err != nil {
				return rollback(fmt.Errorf("typedtest: table %s: sink %s: %w", t.Name(), s.Name(), err))
			}
		}
	}
	for _, t := range h.g.Tables() {
		h.deltas[t.Name()] = append(h.deltas[t.Name()], res.Output(t.ID()))
	}
	h.offsets = next
	h.epoch = epoch
	return nil
}

func (h *Harness) exec(ctx context.Context) (*dataflow.Result, map[string][]byte, error) {
	next := maps.Clone(h.offsets)
	batches := map[dataflow.NodeID]any{}
	for _, src := range h.g.Sources() {
		from := h.offsets[src.Name()]
		to, err := src.Latest(ctx, from)
		if err != nil {
			return nil, nil, err
		}
		b, err := src.Read(ctx, from, to)
		if err != nil {
			return nil, nil, err
		}
		batches[src.ID()] = b
		next[src.Name()] = to
	}
	res, err := h.g.Exec(ctx, batches)
	return res, next, err
}

// MustStep is Step that fails the test on error.
func (h *Harness) MustStep(tb testing.TB) {
	tb.Helper()
	if err := h.Step(tb.Context()); err != nil {
		tb.Fatal(err)
	}
}

// LateRows returns the events the named AUTO CDC table's watermark on its
// sequence (typed.SequenceWatermark) dropped as late in the latest epoch:
// 0 when the table declares none.
func (harness *Harness) LateRows(table string) int64 {
	node := harness.g.Table(table)
	if node == nil {
		panic(fmt.Sprintf("typedtest: no table %q", table))
	}
	for _, input := range node.Inputs() {
		if counter, ok := harness.g.Node(input).(dataflow.LateCounter); ok {
			return counter.LateRows()
		}
	}
	return 0
}

// ExpectationCount is the pass and fail count of one expectation in the
// latest epoch.
type ExpectationCount struct {
	Name   string
	Policy typed.Policy
	Passed int64
	Failed int64
}

// Expectations returns the expectation counts of the named table for the
// latest epoch (including a failed one), in declaration order.
func (h *Harness) Expectations(table string) []ExpectationCount {
	t := h.g.Table(table)
	if t == nil {
		panic(fmt.Sprintf("typedtest: no table %q", table))
	}
	var out []ExpectationCount
	for _, r := range t.Expectations() {
		out = append(out, ExpectationCount{Name: r.Name, Policy: typed.Policy(r.Policy), Passed: r.Passed, Failed: r.Failed})
	}
	return out
}

// Tables returns the table names in definition order.
func (h *Harness) Tables() []string {
	var names []string
	for _, t := range h.g.Tables() {
		names = append(names, t.Name())
	}
	return names
}

// Location returns the resolved storage location of the named table.
func (h *Harness) Location(table string) string {
	if t := h.g.Table(table); t != nil {
		return t.Location()
	}
	return ""
}

// Checkpoint is a saved harness: operator state, source offsets and the
// deltas recorded so far.
type Checkpoint struct {
	Epoch   uint64
	Offsets map[string][]byte
	State   []byte
	deltas  map[string][]any
}

// Checkpoint saves the harness. Restore it into a harness built from the
// same pipeline definition to continue the run there.
func (h *Harness) Checkpoint() (Checkpoint, error) {
	var buf bytes.Buffer
	if err := h.g.Snapshot(&buf); err != nil {
		return Checkpoint{}, err
	}
	deltas := map[string][]any{}
	for k, v := range h.deltas {
		deltas[k] = slices.Clone(v)
	}
	return Checkpoint{Epoch: h.epoch, Offsets: maps.Clone(h.offsets), State: buf.Bytes(), deltas: deltas}, nil
}

// Restore loads a checkpoint into h. It replaces h's state, offsets, epoch
// and recorded deltas.
func (h *Harness) Restore(cp Checkpoint) error {
	if err := h.g.Restore(bytes.NewReader(cp.State)); err != nil {
		return err
	}
	h.epoch = cp.Epoch
	h.offsets = maps.Clone(cp.Offsets)
	if h.offsets == nil {
		h.offsets = map[string][]byte{}
	}
	h.deltas = map[string][]any{}
	for _, t := range h.g.Tables() {
		h.deltas[t.Name()] = slices.Clone(cp.deltas[t.Name()])
	}
	return nil
}

// deltasOf returns the recorded deltas of table s.
func deltasOf[T comparable](h *Harness, s typed.Stream[T]) []zset.Batch[T] {
	name := s.Table()
	if name == "" {
		panic("typedtest: the stream is not a table; pass the stream returned by a table method")
	}
	raw, ok := h.deltas[name]
	if !ok {
		panic(fmt.Sprintf("typedtest: no table %q in the harness", name))
	}
	out := make([]zset.Batch[T], len(raw))
	for i, v := range raw {
		if v == nil {
			continue
		}
		b, ok := v.(zset.Batch[T])
		if !ok {
			panic(fmt.Sprintf("typedtest: table %q has rows of type %T, not %T", name, v, b))
		}
		out[i] = b
	}
	return out
}

// Delta returns the delta of table s in the latest epoch.
func Delta[T comparable](h *Harness, s typed.Stream[T]) zset.Batch[T] {
	ds := deltasOf(h, s)
	if len(ds) == 0 {
		return nil
	}
	return ds[len(ds)-1]
}

// Deltas returns the delta of table s for every epoch; Deltas(h, s)[i] is
// the delta of epoch i+1.
func Deltas[T comparable](h *Harness, s typed.Stream[T]) []zset.Batch[T] {
	return deltasOf(h, s)
}

// Contents returns the current contents of table s: the sum of all its
// deltas, as a multiset of rows.
func Contents[T comparable](h *Harness, s typed.Stream[T]) map[T]int64 {
	m := map[T]int64{}
	for _, d := range deltasOf(h, s) {
		zset.Integrate(m, d)
	}
	return m
}

// Rows returns the current contents of table s as a list of rows, each row
// repeated by its weight, in no particular order. Rows with a negative
// weight are not listed.
func Rows[T comparable](h *Harness, s typed.Stream[T]) []T {
	var out []T
	for r, w := range Contents(h, s) {
		for range w {
			out = append(out, r)
		}
	}
	return out
}

// Trace returns a printable record of the named table's deltas, one line per
// epoch, with rows in the order the pipeline produced them. Two runs with
// equal traces produced the same changes in the same order.
func (h *Harness) Trace(table string) string {
	raw, ok := h.deltas[table]
	if !ok {
		panic(fmt.Sprintf("typedtest: no table %q", table))
	}
	var b strings.Builder
	for i, d := range raw {
		fmt.Fprintf(&b, "epoch %d: %v\n", i+1, d)
	}
	return b.String()
}
