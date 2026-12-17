// Package bind turns the SQL syntax tree (package sql/ast) into the logical
// plan (package plan), the same IR that the dynamic Go API builds.
//
// The binder resolves the structure of a query: which tables and sources
// it reads, which select items are aggregates, which names are CTEs, and how
// the WHERE, GROUP BY, HAVING and DISTINCT clauses nest. It does not resolve
// column names against schemas: plan.Compile does that when the pipeline is
// built, before any data is read. Errors that the binder finds (an unknown
// function, an aggregate in WHERE, ORDER BY in a table definition) are
// *token.Error values with the file, line and column, the source line with a
// caret, and a hint where one helps.
//
// # Entry points
//
//	Files(cfg, files...)       the statements of one pipeline's .sql files
//	LoadDir(dir, cfg)          every .sql file of a folder, as one pipeline
//	Query(cfg, name, q)        one query, for p.SQL in the Go API
//	Expr(cfg, name, e)         one expression, for Where("...") in the Go API
//	SelectList(cfg, in, items) select items over an input, for SelectExpr
//
// # Normal forms
//
// Equal meaning gives equal plans, whichever front end wrote it:
//
//   - SELECT * over a single input is that input (no Project).
//   - SELECT keys..., aggregates... GROUP BY keys is one Aggregate, with no
//     Project above it, when the select list lists the keys and then the
//     aggregates in that order.
//   - A negative number literal is a literal, not a negation.
//   - A table alias equal to the table name is dropped.
//   - read_files sources are made by Config.Sources, which the Go API uses
//     too, so ReadFiles in Go and read_files in SQL give the same source.
//   - read_manual sources with the same rows describe themselves the same
//     way, however their CSV text is written (see package source/manual).
package bind
