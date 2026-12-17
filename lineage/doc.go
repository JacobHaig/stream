// Package lineage says where a table's data comes from.
//
// There are two halves. The static half is derived from a pipeline's bound
// plan: for every output column, the input columns it depends on and how.
// It needs no data and costs an epoch nothing, so it answers for a project
// that has never run. The runtime half says, for every committed table
// version, the epochs that produced it and the exact files each of them
// read; it is recorded beside the table as an epoch runs, and only when a
// pipeline asks for it: lineage.capture in stream.yaml, the --lineage flag,
// stream.CaptureLineage or engine.CaptureLineage.
//
// Neither half can change what a pipeline commits: the static half writes
// nothing at all, and the runtime half's one write is ordered inside the
// epoch's existing sync group, before anything commits, so it adds no
// flush and no new ordering. See ADR-0017.
//
// # The static half
//
// A [Table] is one table's lineage: its [Column] list, and for each column
// the [Edge] list saying which input columns it depends on and how
// ([Derivation]). Edges are one hop: they name the table or source
// immediately upstream, not the whole chain. A column with no edges has an
// [Origin] saying why — a constant, a generated column, or a live star —
// so [Column.Accounted] is true for every column of a compiled table.
//
// plan.Compile builds one per table; observe.TableInfo carries it; and
// [Store] writes it under the lake, one file per table and definition
// fingerprint, readable with no service running.
//
// # Composing hops
//
// A [Graph] is a set of tables, plus [Graph.Link] entries that say which
// table a source name reads, which is how a column traces across
// pipelines. On a graph:
//
//   - [Graph.Trace] walks one column back through every hop, giving a
//     [Step] per edge with its depth and, at the end of a chain, its
//     origin.
//   - [Graph.Sources] gives only the ends of those chains: the source
//     columns and origins a column rests on.
//   - [Graph.Impact] walks the other way: every column that depends on
//     this one, across pipelines. This is the question to ask before
//     changing a column.
//   - [Table.TableEdges] projects a table's column edges onto tables,
//     which is what the catalog shows as "upstream".
//
// The ordering helpers ([SortEdges], [SortRefs], [SortFiles]) are what
// make the JSON byte-identical for the same definition, whatever the core
// count or the order a map happened to iterate in.
//
// # The runtime half
//
// [Versions] reads a table's committed versions from its location and
// nothing else: no pipeline, no checkpoints and no service. Each [Version]
// carries the definition fingerprint it was written under and the [Epoch]
// list that produced it, and each epoch names, per source, the [File] list
// it read.
//
// What it reads are the [EpochRead] records the engine wrote beside the
// table while it ran, one per epoch, joined to versions through the table's
// own log. A source names its files by implementing plan.InputNamer; one
// that cannot leaves a [Read.Note] saying why, so an empty file list is
// never mistaken for "it read nothing".
//
// Only committed epochs count. An epoch that was refused, or died before
// its commit, leaves its record and normally runs again. If a later epoch
// replaces it instead, that epoch empties the record first, beside every
// table that did not commit it ([EpochRead.Empty]), and Versions passes over
// it. A version can still name files that it was not made from in two cases:
// emptying the record failed, which the engine logs as a warning, or the
// record was left by a build from before records were emptied. A full refresh
// of the table clears both.
//
// The records expire with the table's log cleanup, so their retention is
// the table's — seven days by default. A version whose records have gone
// keeps its number and loses its reads.
//
// # Stability
//
// This package is the shared vocabulary for anything built on the graph —
// contracts, freshness and quality gates all read it. Its types are JSON
// on disk, so a field may be added but an existing one does not change
// meaning, and [Derivation] values are written as text, never as numbers.
package lineage
