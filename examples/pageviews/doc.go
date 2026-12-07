// Package pageviews is the medallion example: page views and users flow
// through bronze, silver and gold tables, over four days, with no Go structs.
//
// The same pipeline is written twice: in Go (pipeline.go) and in SQL (the
// .sql files in examples/medallion-sql, loaded by sql.go). The programs in
// examples/medallion and examples/medallion-sql run it day by day with Walk,
// and print what changed after each day.
//
// Read the files in this order: days.go (the input, day by day),
// pipeline.go (the tables), walk.go (what happens each day) and report.go
// (what is printed).
package pageviews
