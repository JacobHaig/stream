// Package pageviews is a test scenario: page views and users flow through
// bronze, silver and gold tables, over four days, with no Go structs. The
// e2e tests and the server's fixture test run it day by day with RunDay.
//
// The same pipeline is written twice: in Go (pipeline.go) and in SQL (the
// .sql files in sql/, loaded by sql.go). sql/_edits/silver.sql is the
// edited silver.sql of day 3. The tests check that both give the same
// tables every day.
//
// Read the files in this order: days.go (the input, day by day),
// pipeline.go (the tables), walk.go (what happens each day) and report.go
// (what is printed).
package pageviews
