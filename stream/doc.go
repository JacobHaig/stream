// Package stream is the user API for declarative streaming pipelines:
// streaming tables, materialized views, AUTO CDC tables, joins, aggregates
// and expectations.
//
// A pipeline is a definition. Build turns it into a runnable graph; the
// engine (or the streamtest harness) runs that graph one epoch at a time.
//
//	p := stream.NewPipeline("sales", stream.Storage("s3://lake/sales"))
//
//	// Read a source. Nothing is stored yet.
//	rawOrders := p.Read(orderSource)
//
//	// A streaming table: every new order is appended once.
//	orders := p.StreamingTable("orders", rawOrders,
//		stream.Expect("amount_is_positive", amountIsPositive, stream.Drop))
//
//	// A materialized view: total spend per customer, kept up to date.
//	spend := orders.GroupBy(orderCustomer).Sum(orderAmount)
//	p.MaterializedView("spend_per_customer", spend)
//
// # Changes, not rows
//
// Every stream carries, for each epoch, a delta: a zset.Batch of rows with
// weights (+1 added, -1 removed). Operators turn input deltas into output
// deltas incrementally; a stored table is the sum of all its deltas.
//
// # Row types
//
// Row, key and result types must be comparable (rows are compared to merge
// and cancel changes) and must be encodable with encoding/gob (operator
// state is saved in checkpoints) and encoding/json (tables are stored as
// JSON). Plain structs with exported fields of basic types meet all three.
//
// # Generic methods and package functions
//
// Operators that keep the element type, or produce a new unrelated type, are
// methods (Filter, Map, GroupBy, ...). Operators whose result wraps the
// element type, such as Join returning Stream[Pair[L, R]], are package
// functions: a method returning such a type would be an instantiation cycle.
package stream
