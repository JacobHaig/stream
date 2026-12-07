package sales

import (
	"github.com/uhstray-io/stream/format"
	"github.com/uhstray-io/stream/source/files"
	"github.com/uhstray-io/stream/stream"
	"github.com/uhstray-io/stream/table"
)

// A pipeline is only a definition: the functions below describe tables and
// how to compute them, and nothing runs until the engine runs the pipeline
// (see engine.go).
//
// There are three kinds of tables:
//
//   - A streaming table appends each new input row once.
//   - A materialized view stores the result of a query and keeps it up to
//     date when its input changes.
//   - An AUTO CDC table applies change events (insert, update, delete) to
//     rows with a key.

// Ingest defines the pipeline "ingest". It reads the raw files and stores
// three tables:
//
//	orders            every valid order (a streaming table)
//	customers         the latest version of each customer (AUTO CDC, SCD type 1)
//	customer_history  every version of each customer (AUTO CDC, SCD type 2)
func Ingest(loc Locations) *stream.Pipeline {
	p := stream.NewPipeline("ingest", stream.Storage(loc.PipelineStorage("ingest")))

	// 1. Read the order files. Each file is read once: a file that was read
	//    in an earlier run is not read again. The name "order_files" is how
	//    the checkpoints remember which files this source has read.
	orderFiles := files.Source("order_files", loc.OrderFiles(), format.JSONLines[Order]())
	rawOrders := p.Read(orderFiles)

	// 2. Store the orders in a streaming table. The expectation is a rule
	//    that every order must follow. With stream.Drop, an order that
	//    breaks the rule is left out of the table (and counted).
	p.StreamingTable("orders", rawOrders,
		stream.Expect("amount_is_positive", amountIsPositive, stream.Drop))

	// 3. Read the customer change files (CSV).
	changeFiles := files.Source("customer_files", loc.CustomerFiles(), format.CSV[CustomerChange]())
	changes := p.Read(changeFiles)

	// 4. customers: one row per customer, the newest version only
	//    (SCD type 1). Key says which events are about the same customer.
	//    SequenceBy says which event is newer. DeleteWhen says which events
	//    delete the customer. customerDetails says what to store: the
	//    customer without the Seq and Op columns.
	p.AutoCDCAs("customers", changes, customerDetails,
		stream.Key(eventCustomer),
		stream.SequenceBy(customerSeq),
		stream.DeleteWhen(isDelete))

	// 5. customer_history: every version of every customer (SCD type 2).
	//    It reads the same events as step 4 and stores the same columns.
	p.AutoCDCHistoryAs("customer_history", changes, customerDetails,
		stream.Key(eventCustomer),
		stream.SequenceBy(customerSeq),
		stream.DeleteWhen(isDelete))

	return p
}

// Analytics defines the pipeline "analytics". It reads two tables of
// "ingest" and stores four materialized views:
//
//	spend_per_customer        total amount per customer
//	revenue_per_region        total amount per region (orders joined with customers)
//	customers_without_orders  customers that have no order yet
//	orders_per_region         number of orders per region, "unknown" for orders
//	                          whose customer does not exist
//
// Because it reads tables of "ingest", the engine runs it after "ingest".
func Analytics(loc Locations) *stream.Pipeline {
	p := stream.NewPipeline("analytics", stream.Storage(loc.PipelineStorage("analytics")))

	// 1. Read the orders table of "ingest". table.Source reads the table's
	//    changes, so each run only reads what is new. The name
	//    "ingest_orders" is how the checkpoints remember how far this
	//    pipeline has read. AppendOnly says that the table only ever grows
	//    (it is a streaming table).
	ordersTable := table.Source[Order]("ingest_orders", loc.Table("ingest", "orders"), table.AppendOnly())
	orders := p.Read(ordersTable)

	// 2. Read the customers table of "ingest". This table can change and
	//    lose rows (updates and deletes), so it is not AppendOnly.
	customersTable := table.Source[Customer]("ingest_customers", loc.Table("ingest", "customers"))
	customers := p.Read(customersTable)

	// 3. Spend per customer: group the orders by customer, then sum the
	//    amounts of each group.
	ordersByCustomer := orders.GroupBy(orderCustomer)
	spendPerCustomer := ordersByCustomer.Sum(orderAmount)
	p.MaterializedView("spend_per_customer", spendPerCustomer)

	// 4. Revenue per region: join each order with its customer, group the
	//    joined rows by the customer's region, then sum the amounts.
	//    An order whose customer does not exist has no match, so it is not
	//    counted here.
	ordersWithCustomer := stream.Join(orders, customers, orderCustomer, customerID)
	ordersByRegion := ordersWithCustomer.GroupBy(regionOfOrder)
	revenuePerRegion := ordersByRegion.Sum(amountOfOrder)
	p.MaterializedView("revenue_per_region", revenuePerRegion)

	// 5. Customers without orders: keep the customers whose ID matches no
	//    order's customer ID (an anti-join).
	customersWithoutOrders := customers.AntiJoin(orders, customerID, orderCustomer)
	p.MaterializedView("customers_without_orders", customersWithoutOrders)

	// 6. Orders per region: a left join keeps every order, also the ones
	//    whose customer does not exist. Group by region ("unknown" when
	//    there is no customer), then count.
	ordersWithMaybeCustomer := stream.LeftJoin(orders, customers, orderCustomer, customerID)
	ordersByMaybeRegion := ordersWithMaybeCustomer.GroupBy(regionOrUnknown)
	ordersPerRegion := ordersByMaybeRegion.Count()
	p.MaterializedView("orders_per_region", ordersPerRegion)

	return p
}

// Audit defines the pipeline "audit". It reads the order files itself (not
// the tables of "ingest"), so it does not depend on another pipeline, and the
// engine runs it at the same time as "ingest". It stores two tables:
//
//	large_orders               every order with an amount of 100 or more
//	large_orders_per_customer  how many large orders each customer has
func Audit(loc Locations) *stream.Pipeline {
	p := stream.NewPipeline("audit", stream.Storage(loc.PipelineStorage("audit")))

	// 1. Read the order files. This source is separate from the one in
	//    "ingest": each pipeline keeps track of its own progress.
	orderFiles := files.Source("order_files", loc.OrderFiles(), format.JSONLines[Order]())
	rawOrders := p.Read(orderFiles)

	// 2. Keep only the large orders, and append them to a streaming table.
	largeOrders := rawOrders.Filter(isLargeOrder)
	storedLargeOrders := p.StreamingTable("large_orders", largeOrders)

	// 3. Count the large orders of each customer.
	largeOrdersByCustomer := storedLargeOrders.GroupBy(orderCustomer)
	largeOrdersPerCustomer := largeOrdersByCustomer.Count()
	p.MaterializedView("large_orders_per_customer", largeOrdersPerCustomer)

	return p
}
