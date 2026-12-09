package sales

// TableName names one table of one pipeline.
type TableName struct {
	Pipeline string
	Table    string
}

// String returns "pipeline.table".
func (t TableName) String() string { return t.Pipeline + "." + t.Table }

// Tables lists every table that the three pipelines store.
var Tables = []TableName{
	{"ingest", "orders"},
	{"ingest", "customers"},
	{"ingest", "customer_history"},
	{"analytics", "spend_per_customer"},
	{"analytics", "revenue_per_region"},
	{"analytics", "customers_without_orders"},
	{"analytics", "orders_per_region"},
	{"audit", "large_orders"},
	{"audit", "large_orders_per_customer"},
}
