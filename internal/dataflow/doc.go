// Package dataflow is the erased runtime graph of a pipeline.
//
// Users build pipelines with the typed API of package stream. Pipeline.Build
// turns that definition into a *Graph: a list of nodes in insertion order,
// which is also a topological order, because a stream can only use streams
// that already exist.
//
// Every node implements the non-generic Node interface. Each typed operator is
// a generic struct (for example *JoinNode[L, R, K, O]) that implements Node.
// Data crosses the Node interface one whole batch at a time: Step receives and
// returns zset.Batch[X] values boxed in `any`, so the cost of the type
// assertion is paid once per batch, never per row.
//
// Three kinds of nodes matter to the engine:
//
//   - Source nodes (KindSource) implement Source: they read a typed
//     stream.Source[T] and return its batches boxed in `any`.
//   - Operator nodes (KindOperator) transform batches.
//   - Table nodes (KindTable) implement Table: they apply expectations, check
//     the append-only rule, keep AUTO CDC state, and expose their delta to the
//     engine (Table.Changes) and to the extra sinks (Table.Sinks).
//
// # Running one epoch
//
// The engine (or the typedtest harness) runs an epoch like this:
//
//	batches := map[dataflow.NodeID]any{}
//	for _, src := range g.Sources() {
//		to, _ := src.Latest(ctx, from[src.Name()])
//		b, _ := src.Read(ctx, from[src.Name()], to)
//		batches[src.ID()] = b
//	}
//	res, err := g.Exec(ctx, batches) // runs independent nodes in parallel
//	for _, t := range g.Tables() {
//		delta := res.Output(t.ID())
//		for row, weight := range t.Changes(delta) { /* write row */ }
//		for _, s := range t.Sinks() { s.Commit(ctx, epoch, delta) }
//	}
//
// Result.Stats(id) measures that node over the epoch: the changes in and
// out, the time in Step, and State, the keyed state the node holds with
// what the Step added, changed and dropped (see StateSizer and
// StateChanger). A node whose output was given to ExecGiven did not run,
// so all of its numbers are zero, State included.
//
// # Rules for nodes
//
//   - Step must not modify its input batches: one batch can feed many nodes.
//   - Step must be deterministic: the same state and inputs give the same
//     output, in the same order. The engine replays epochs after a crash.
//   - A node keeps all of its state in memory. Snapshot and Restore save and
//     load that state with encoding/gob, so row, key and accumulator types
//     must be gob-encodable (exported fields).
package dataflow
