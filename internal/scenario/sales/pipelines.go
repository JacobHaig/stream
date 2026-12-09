package sales

import "github.com/uhstray-io/stream"

// A pipeline is only a definition: the functions below describe tables and
// how to compute them. Nothing runs until the engine runs the pipeline (see
// engine.go). There are no Go structs: columns are named by strings, and the
// schema of every table comes from the data.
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

	// 1. Read the order files. Each file is read once. The name
	//    "order_files" is how the checkpoints remember which files were read.
	orderFiles := p.ReadFiles("order_files", loc.OrderFiles(), stream.JSON)

	// 2. Store the orders in a streaming table. The expectation is a rule:
	//    an order whose amount is not above zero is dropped (and counted).
	amountIsPositive := stream.Expect("amount_is_positive", "amount > 0", stream.Drop)
	p.StreamingTable("orders", orderFiles, amountIsPositive)

	// 3. Read the customer change files (CSV).
	customerChanges := p.ReadFiles("customer_files", loc.CustomerFiles(), stream.CSV)

	// 4. customers: one row per customer, the newest version only
	//    (SCD type 1). Keys says which changes are about the same customer.
	//    SequenceBy says which change is newer. DeleteWhen says which
	//    changes delete the customer. Except leaves the seq and op columns
	//    out of the table.
	p.AutoCDC("customers", customerChanges,
		stream.Keys("id"),
		stream.SequenceBy("seq"),
		stream.DeleteWhen("op = 'delete'"),
		stream.Except("op", "seq"))

	// 5. customer_history: every version of every customer (SCD type 2).
	//    It reads the same changes as step 4. Each version has the columns
	//    __START_AT and __END_AT: the seq values it is valid between.
	p.AutoCDC("customer_history", customerChanges,
		stream.Keys("id"),
		stream.SequenceBy("seq"),
		stream.DeleteWhen("op = 'delete'"),
		stream.Except("op", "seq"),
		stream.SCD2())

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

	// 1. Read the orders and customers tables of "ingest". ReadTable with a
	//    location reads the table's changes, so each run only reads what
	//    is new.
	orders := p.ReadTable(loc.Table("ingest", "orders"))
	customers := p.ReadTable(loc.Table("ingest", "customers"))

	// 2. Spend per customer: group the orders by customer, then add up the
	//    amounts of each group.
	spend := orders.GroupBy("customer_id").Agg(stream.Sum("amount").As("spent"))
	p.MaterializedView("spend_per_customer", spend)

	// 3. Revenue per region: join each order with its customer, group by the
	//    customer's region, then add up the amounts. An order whose customer
	//    does not exist has no match, so it is not counted.
	ordersWithCustomer := orders.Join(customers, "customer_id = id")
	revenue := ordersWithCustomer.GroupBy("region").Agg(stream.Sum("amount").As("revenue"))
	p.MaterializedView("revenue_per_region", revenue)

	// 4. Customers without orders: keep the customers that match no order
	//    (an anti-join).
	withoutOrders := customers.Join(orders, "id = customer_id", stream.Anti)
	p.MaterializedView("customers_without_orders", withoutOrders)

	// 5. Orders per region: a left join keeps every order, also the ones
	//    whose customer does not exist; their region is NULL, which we turn
	//    into "unknown". Then count the orders of each region.
	allOrders := orders.Join(customers, "customer_id = id", stream.Left)
	withRegion := allOrders.WithColumn("region", "coalesce(region, 'unknown')")
	perRegion := withRegion.GroupBy("region").Agg(stream.Count().As("orders"))
	p.MaterializedView("orders_per_region", perRegion)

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
	orderFiles := p.ReadFiles("order_files", loc.OrderFiles(), stream.JSON)

	// 2. Keep only the large orders, and append them to a streaming table.
	largeOrders := p.StreamingTable("large_orders", orderFiles.Where("amount >= 100"))

	// 3. Count the large orders of each customer.
	perCustomer := largeOrders.GroupBy("customer_id").Agg(stream.Count().As("large_orders"))
	p.MaterializedView("large_orders_per_customer", perCustomer)

	return p
}
