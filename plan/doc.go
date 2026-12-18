// Package plan is the logical plan shared by every front end of dynamic
// (schema-less) pipelines, and its compiler.
//
// The dynamic Go API and the SQL binder both build the same IR: a Pipeline
// of Table definitions whose queries are trees of logical nodes (Scan,
// Filter, Project, Aggregate, Join, Union, Distinct) over expressions (Col,
// Lit, Call, Cast, Case, Binary, Unary, In, Between, Like, UDF). Nothing in
// the IR is bound: columns are referred to by name.
//
// Compile binds every name against the input schemas (when the pipeline is
// built, before any data is read), propagates schemas, optimizes, and turns
// each node into an incremental dataflow operator over row.Row. Expressions
// compile to closures over column positions, so no tree is walked per row.
//
// # Batches and schemas
//
// Every dynamic edge of the dataflow graph carries a Batch: a zset delta of
// row.Row plus the schema the rows are read against. Schemas only grow
// (columns are appended, never moved), so a row stays valid under every
// later schema.
//
// # Live star
//
// A Project that contains * (or * EXCEPT) follows columns that its input
// gains at run time: they are appended, in input order, after the bound
// output columns, with no rebuild. Explicit column lists ignore new columns.
// Joins, aggregates and unions have a fixed output schema.
//
// # Semantics
//
// Expressions follow SQL three-valued logic. Some rules are not ANSI: a
// failed CAST and a division by zero give NULL, not an error. Int and
// double mix freely (the int is widened). Joins never match NULL keys.
// An aggregate without grouping keys over no rows has no row (SQL has one
// row with count 0).
//
// # Optimizer
//
// Constants are folded when an expression is bound. A WHERE directly over
// a join is split at its ANDs; a conjunct that reads one side only is
// applied below the join when that keeps the result (both sides of an inner
// join, the preserved side of an outer join), and so are ON conjuncts of
// one side where that is safe. Columns that no operator above a join reads
// are set to NULL before the join, so its state holds less.
//
// A WHERE over a SELECT list is split at its ANDs too, and a conjunct that
// reads only columns the list passes through unchanged is applied below the
// list, so the list is computed only for the rows that pass. Nothing is
// moved when an expression involved calls a user function, which could fail
// on a row that would no longer reach it, or when a moved conjunct is
// volatile, or when the list is folded into a join below it.
//
// Filters in a row run as one filter node, and projections in a row as one
// map node: each row meets the same conditions and expressions, in the same
// order, as in separate nodes, without a batch between them. The explain
// tree keeps every operator, pointing at the node that runs it.
package plan
