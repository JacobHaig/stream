package e2e

// The expected contents of the nine tables of internal/scenario/sales,
// worked out by hand from the sample files in internal/scenario/sales/data.go.
// They do not come from the engine, so they check it. Each string is one
// row, as tableRows prints it.

// salesTables is the expected contents of every table, keyed by
// "pipeline.table".
type salesTables map[string][]string

// salesAfterFirstBatch is every table after the first batch of files.
var salesAfterFirstBatch = salesTables{
	// Order 105 (amount -10) is dropped by the rule amount_is_positive.
	"ingest.orders": lines(
		"order_id=101 customer_id=1 amount=120",
		"order_id=102 customer_id=2 amount=80",
		"order_id=103 customer_id=1 amount=30",
		"order_id=104 customer_id=9 amount=50",
	),
	// Bo's seq 2 change arrived after seq 3, so it is ignored. Di was
	// deleted. The op and seq columns are not stored.
	"ingest.customers": lines(
		"id=1 name=Ada region=eu",
		"id=2 name=Bo region=us",
		"id=3 name=Cy region=apac",
	),
	// Bo's seq 2 version sits between seq 1 and seq 3. Di's version is
	// closed by the delete at seq 2.
	"ingest.customer_history": lines(
		"id=1 name=Ada region=eu __START_AT=2 __END_AT=NULL",
		"id=2 name=Bo region=us __START_AT=1 __END_AT=2",
		"id=2 name=Bo region=apac __START_AT=2 __END_AT=3",
		"id=2 name=Bo region=us __START_AT=3 __END_AT=NULL",
		"id=3 name=Cy region=apac __START_AT=1 __END_AT=NULL",
		"id=4 name=Di region=eu __START_AT=1 __END_AT=2",
	),
	// Customer 1: 120 + 30. Customer 2: 80. Customer 9: 50.
	"analytics.spend_per_customer": lines(
		"customer_id=1 spent=150",
		"customer_id=2 spent=80",
		"customer_id=9 spent=50",
	),
	// Ada is in eu (150), Bo in us (80). Order 104 has no customer.
	"analytics.revenue_per_region": lines(
		"region=eu revenue=150",
		"region=us revenue=80",
	),
	// Cy has no order yet.
	"analytics.customers_without_orders": lines(
		"id=3 name=Cy region=apac",
	),
	// eu: 101 and 103. us: 102. unknown: 104.
	"analytics.orders_per_region": lines(
		"region=eu orders=2",
		"region=us orders=1",
		"region=unknown orders=1",
	),
	// Only order 101 has an amount of 100 or more.
	"audit.large_orders": lines(
		"order_id=101 customer_id=1 amount=120",
	),
	"audit.large_orders_per_customer": lines(
		"customer_id=1 large_orders=1",
	),
}

// salesAfterBothBatches is every table after both batches of files.
var salesAfterBothBatches = salesTables{
	// Order 107 (amount 0) is dropped by the rule.
	"ingest.orders": lines(
		"order_id=101 customer_id=1 amount=120",
		"order_id=102 customer_id=2 amount=80",
		"order_id=103 customer_id=1 amount=30",
		"order_id=104 customer_id=9 amount=50",
		"order_id=106 customer_id=3 amount=150",
	),
	// Ada's late seq 1 change is ignored (she has seq 2). Cy moved to us.
	// Eve is new.
	"ingest.customers": lines(
		"id=1 name=Ada region=eu",
		"id=2 name=Bo region=us",
		"id=3 name=Cy region=us",
		"id=5 name=Eve region=apac",
	),
	// Ada's late change becomes her first version. Cy's apac version is
	// closed at seq 2.
	"ingest.customer_history": lines(
		"id=1 name=Ada region=us __START_AT=1 __END_AT=2",
		"id=1 name=Ada region=eu __START_AT=2 __END_AT=NULL",
		"id=2 name=Bo region=us __START_AT=1 __END_AT=2",
		"id=2 name=Bo region=apac __START_AT=2 __END_AT=3",
		"id=2 name=Bo region=us __START_AT=3 __END_AT=NULL",
		"id=3 name=Cy region=apac __START_AT=1 __END_AT=2",
		"id=3 name=Cy region=us __START_AT=2 __END_AT=NULL",
		"id=4 name=Di region=eu __START_AT=1 __END_AT=2",
		"id=5 name=Eve region=apac __START_AT=1 __END_AT=NULL",
	),
	"analytics.spend_per_customer": lines(
		"customer_id=1 spent=150",
		"customer_id=2 spent=80",
		"customer_id=3 spent=150",
		"customer_id=9 spent=50",
	),
	// us: Bo 80 + Cy 150.
	"analytics.revenue_per_region": lines(
		"region=eu revenue=150",
		"region=us revenue=230",
	),
	// Cy has an order now; Eve has none.
	"analytics.customers_without_orders": lines(
		"id=5 name=Eve region=apac",
	),
	"analytics.orders_per_region": lines(
		"region=eu orders=2",
		"region=us orders=2",
		"region=unknown orders=1",
	),
	"audit.large_orders": lines(
		"order_id=101 customer_id=1 amount=120",
		"order_id=106 customer_id=3 amount=150",
	),
	"audit.large_orders_per_customer": lines(
		"customer_id=1 large_orders=1",
		"customer_id=3 large_orders=1",
	),
}
