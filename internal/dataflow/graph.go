package dataflow

import (
	"bytes"
	"context"
	"encoding/gob"
	"errors"
	"fmt"
	"io"
	"runtime/debug"
	"sync"
	"time"
)

// Graph is the erased form of one pipeline. Nodes are kept in insertion
// order, which is a topological order: every input of a node has a smaller ID.
//
// A Graph owns the state of its operators, so one Graph is one running
// instance of a pipeline. Call stream.Pipeline.Build again for a fresh one.
type Graph struct {
	name        string
	parallelism int
	nodes       []Node
	sources     []Source
	tables      []Table
}

// NewGraph returns an empty graph for the named pipeline. parallelism is the
// largest number of nodes that Exec runs at the same time; values below 1
// mean 1.
func NewGraph(name string, parallelism int) *Graph {
	return &Graph{name: name, parallelism: max(parallelism, 1)}
}

// Name returns the pipeline name.
func (g *Graph) Name() string { return g.name }

// Parallelism returns the largest number of nodes Exec runs at once.
func (g *Graph) Parallelism() int { return g.parallelism }

// Add appends n to the graph, gives it the next ID, and returns that ID. It
// panics if n is not a node of this package, if it was already added, or if
// one of its inputs is not already in the graph.
func (g *Graph) Add(n Node) NodeID {
	b, ok := n.(interface{ base() *nodeBase })
	if !ok {
		panic(fmt.Sprintf("dataflow: %T is not a dataflow node", n))
	}
	nb := b.base()
	if nb.id != -1 {
		panic(fmt.Sprintf("dataflow: node %q added twice", nb.label))
	}
	id := NodeID(len(g.nodes))
	for _, in := range nb.inputs {
		if in < 0 || in >= id {
			panic(fmt.Sprintf("dataflow: node %q has input %d, which is not in the graph", nb.label, in))
		}
	}
	nb.setID(id)
	g.nodes = append(g.nodes, n)
	if s, ok := n.(Source); ok && n.Kind() == KindSource {
		g.sources = append(g.sources, s)
	}
	if t, ok := n.(Table); ok && n.Kind() == KindTable {
		g.tables = append(g.tables, t)
	}
	return id
}

// Len returns the number of nodes.
func (g *Graph) Len() int { return len(g.nodes) }

// Node returns the node with the given ID.
func (g *Graph) Node(id NodeID) Node { return g.nodes[id] }

// Nodes returns all nodes in topological (insertion) order. The caller must
// not modify the slice.
func (g *Graph) Nodes() []Node { return g.nodes }

// Sources returns the source nodes in insertion order. The caller must not
// modify the slice.
func (g *Graph) Sources() []Source { return g.sources }

// Tables returns the table nodes in insertion order, which is a topological
// order of the table DAG. The caller must not modify the slice.
func (g *Graph) Tables() []Table { return g.tables }

// Table returns the table with the given name, or nil.
func (g *Graph) Table(name string) Table {
	for _, t := range g.tables {
		if t.Name() == name {
			return t
		}
	}
	return nil
}

// Result holds the output of every node for one epoch, and per-node
// statistics.
type Result struct {
	outputs []any
	stats   []NodeStats
}

// NodeStats measures one node during one Exec.
type NodeStats struct {
	RowsIn   int           // changes in the node's inputs (for a source: read)
	RowsOut  int           // changes in its output
	Duration time.Duration // time spent in Step
}

// Stats returns the statistics of node id for this epoch.
func (r *Result) Stats(id NodeID) NodeStats { return r.stats[id] }

// lenOf returns the number of changes in a boxed batch.
func lenOf(v any) int {
	if l, ok := v.(interface{ Len() int }); ok {
		return l.Len()
	}
	return 0
}

// Output returns the output batch of node id, a zset.Batch[X] boxed in `any`.
// It is nil when the node produced an empty batch.
func (r *Result) Output(id NodeID) any { return r.outputs[id] }

// Rows returns the number of changes in the output of node id.
func (r *Result) Rows(id NodeID) int { return lenOf(r.outputs[id]) }

// Exec runs one epoch through the graph. sources maps each source node's ID
// to the batch that Source.Read returned for this epoch; a missing entry is
// an empty batch.
//
// Nodes whose inputs are all done run at the same time, at most
// Parallelism() at once. The first error stops the epoch and is returned,
// wrapped with the failing node's label. A panic in a node (for example in a
// user function) is returned as an error.
//
// After an error the state of the graph is undefined: some nodes have
// applied the epoch and others have not. Restore a snapshot (or build a new
// graph) before trying the epoch again.
func (g *Graph) Exec(ctx context.Context, sources map[NodeID]any) (*Result, error) {
	res := &Result{outputs: make([]any, len(g.nodes)), stats: make([]NodeStats, len(g.nodes))}
	if g.parallelism <= 1 || len(g.nodes) <= 1 {
		for _, n := range g.nodes {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			out, err := g.step(ctx, n, res, sources)
			if err != nil {
				return nil, err
			}
			res.outputs[n.ID()] = out
		}
		return res, nil
	}

	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	done := make([]chan struct{}, len(g.nodes))
	for i := range done {
		done[i] = make(chan struct{})
	}
	sem := make(chan struct{}, g.parallelism)
	var wg sync.WaitGroup
	for _, n := range g.nodes {
		wg.Go(func() {
			defer close(done[n.ID()])
			for _, in := range n.Inputs() {
				select {
				case <-done[in]:
				case <-ctx.Done():
					return
				}
			}
			select {
			case sem <- struct{}{}:
			case <-ctx.Done():
				return
			}
			defer func() { <-sem }()
			if ctx.Err() != nil {
				return
			}
			out, err := g.step(ctx, n, res, sources)
			if err != nil {
				cancel(err)
				return
			}
			res.outputs[n.ID()] = out
		})
	}
	wg.Wait()
	if err := context.Cause(ctx); err != nil {
		return nil, err
	}
	return res, nil
}

// step runs one node and turns a panic into an error.
func (g *Graph) step(ctx context.Context, n Node, res *Result, sources map[NodeID]any) (out any, err error) {
	outputs := res.outputs
	defer func() {
		if p := recover(); p != nil {
			err = fmt.Errorf("dataflow: %s: panic: %v\n%s", n.Label(), p, debug.Stack())
		}
	}()
	var inputs []any
	if n.Kind() == KindSource {
		inputs = []any{sources[n.ID()]}
	} else {
		inputs = make([]any, len(n.Inputs()))
		for i, in := range n.Inputs() {
			inputs[i] = outputs[in]
		}
	}
	start := time.Now()
	out, err = n.Step(ctx, inputs)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", n.Label(), err)
	}
	st := NodeStats{RowsOut: lenOf(out), Duration: time.Since(start)}
	for _, in := range inputs {
		st.RowsIn += lenOf(in)
	}
	res.stats[n.ID()] = st
	return out, nil
}

// snapshotVersion is the version of the graph snapshot format.
const snapshotVersion = 1

type graphSnapshot struct {
	Version int
	Graph   string
	Nodes   []nodeSnapshot
}

type nodeSnapshot struct {
	ID    int
	Label string
	Data  []byte
}

// ErrSnapshotMismatch is returned by Restore when a snapshot was written by a
// different graph (for example after the pipeline definition changed).
var ErrSnapshotMismatch = errors.New("dataflow: snapshot does not match the graph")

// Snapshot writes the state of every stateful node to w with encoding/gob.
// Call it between epochs, never while Exec runs.
func (g *Graph) Snapshot(w io.Writer) error {
	snap := graphSnapshot{Version: snapshotVersion, Graph: g.name}
	for _, n := range g.nodes {
		if !n.Stateful() {
			continue
		}
		var buf bytes.Buffer
		if err := n.Snapshot(&buf); err != nil {
			return fmt.Errorf("dataflow: snapshot %s: %w", n.Label(), err)
		}
		snap.Nodes = append(snap.Nodes, nodeSnapshot{ID: int(n.ID()), Label: n.Label(), Data: buf.Bytes()})
	}
	if err := gob.NewEncoder(w).Encode(&snap); err != nil {
		return fmt.Errorf("dataflow: snapshot %s: %w", g.name, err)
	}
	return nil
}

// Restore loads a snapshot written by Snapshot into the graph's nodes. The
// graph must have the same shape as the one that wrote the snapshot;
// otherwise Restore returns an error wrapping ErrSnapshotMismatch.
func (g *Graph) Restore(r io.Reader) error {
	var snap graphSnapshot
	if err := gob.NewDecoder(r).Decode(&snap); err != nil {
		return fmt.Errorf("dataflow: restore %s: %w", g.name, err)
	}
	if snap.Version != snapshotVersion {
		return fmt.Errorf("%w: format version %d, want %d", ErrSnapshotMismatch, snap.Version, snapshotVersion)
	}
	if snap.Graph != g.name {
		return fmt.Errorf("%w: written by pipeline %q, not %q", ErrSnapshotMismatch, snap.Graph, g.name)
	}
	seen := 0
	for _, s := range snap.Nodes {
		if s.ID < 0 || s.ID >= len(g.nodes) {
			return fmt.Errorf("%w: unknown node %d (%s)", ErrSnapshotMismatch, s.ID, s.Label)
		}
		n := g.nodes[s.ID]
		if n.Label() != s.Label || !n.Stateful() {
			return fmt.Errorf("%w: node %d is %q, snapshot has %q", ErrSnapshotMismatch, s.ID, n.Label(), s.Label)
		}
		if err := n.Restore(bytes.NewReader(s.Data)); err != nil {
			return fmt.Errorf("dataflow: restore %s: %w", n.Label(), err)
		}
		seen++
	}
	want := 0
	for _, n := range g.nodes {
		if n.Stateful() {
			want++
		}
	}
	if seen != want {
		return fmt.Errorf("%w: snapshot has %d stateful nodes, graph has %d", ErrSnapshotMismatch, seen, want)
	}
	return nil
}
