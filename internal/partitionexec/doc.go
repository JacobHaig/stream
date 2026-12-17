// Package partitionexec runs one pipeline on several partitions of one
// process. It is the first slice of phase 1 of the distributed compute plan
// (plans/development/2026-12-09-distributed-compute-plan.md). Nothing in the
// engine uses it yet.
//
// # Key groups, slots and partitions
//
// The operators are the ones every pipeline runs, from package dataflow,
// built by plan.Compile. A keyed operator (a join, an aggregate, a DISTINCT,
// an AUTO CDC table) splits its state by a key, and three steps lead from a
// key to what runs it:
//
//   - The key group of a key is a stable hash of its canonical bytes, one of
//     Groups. It is the same in every process.
//   - A slot is a fixed range of key groups. Every slot has its own instance
//     of every operator, with the state of its own keys. The number of slots
//     is fixed when a pipeline starts and recorded in its checkpoints.
//   - A partition is a goroutine that owns a set of slots. Which slots, and
//     how many partitions there are, may change between any two epochs.
//
// State is saved per operator and slot, so another number of partitions
// takes over whole state files. No state is ever split or merged.
//
// # One epoch
//
// Every partition walks the graph in the same order. An operator without
// keys works on what its slot has. Before a keyed operator, every slot sends
// each of its rows to the slot that owns the row's key (the exchange), and
// then the operator runs on what its slot was sent. The key is found with
// the operator's own functions (dataflow.RowKeys).
//
// # The same output for any layout
//
// The delta of a table is byte for byte the same for every number of slots
// and partitions, and for every number of cores:
//
//   - A source batch is cut into consecutive pieces, one for each slot. An
//     operator without keys keeps the order inside a piece, so the pieces in
//     slot order are still in the order of the source. A streaming table of
//     such rows is written in that order, which is also the order in which
//     one graph writes it.
//   - What leaves a keyed operator has no order that all layouts share. It
//     is sorted: before the next keyed operator, because the state of a
//     floating-point sum depends on the order of its additions, and before
//     it is committed. The committed order is (key group of the row, row),
//     with equal rows added together.
//
// Compared with the one graph of the engine, the contents of every table are
// the same. The order inside a delta differs, and so can the last bits of a
// floating-point sum over the output of another keyed operator.
//
// The tests compare integers only. Floating-point sums are still to be
// covered: a retraction can leave such a sum with other last bits than the
// same rows from scratch, which is a matter of the operator and not of the
// partitions.
//
// # What it refuses
//
// New returns ErrUnsupported for what this slice would get wrong: gates,
// contracts, quarantine rules and sinks, which the engine applies to a whole
// table; keys that are not a function of the row, such as GROUP BY
// current_date(); and an AUTO CDC table over the output of a keyed operator,
// because the first of two events with one sequence wins there, and such
// output has no arrival order.
package partitionexec
