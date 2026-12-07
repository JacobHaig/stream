// Package sales holds the three pipelines, the sample data and the printing
// helpers that examples/local and examples/s3 share. There are no Go structs:
// columns are named by strings and the schemas come from the data.
//
// The story is a small shop. Orders arrive as JSON Lines files, and changes to
// customers (new customer, moved to another region, deleted) arrive as CSV
// files. Three pipelines turn these files into tables:
//
//   - "ingest" reads the files and stores the raw tables: orders, customers
//     (latest version only) and customer_history (every version).
//   - "analytics" reads the tables of "ingest" and builds reports from them:
//     spend per customer, revenue per region, customers without orders and
//     orders per region.
//   - "audit" reads the order files on its own and keeps the large orders.
//     It does not depend on the other pipelines, so it runs at the same time.
//
// Read the files in this order: data.go (the sample files), pipelines.go
// (the pipelines), engine.go (running them), walkthrough.go (the steps) and
// report.go (printing).
package sales
