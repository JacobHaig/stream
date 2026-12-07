package sales

import "github.com/uhstray-io/stream/stream"

// Order is one line of an orders file. The files are JSON Lines, so the
// field names come from the `json` tags:
//
//	{"id":101,"customer_id":1,"amount":120}
type Order struct {
	ID         int64 `json:"id"`
	CustomerID int64 `json:"customer_id"`
	Amount     int64 `json:"amount"`
}

// CustomerChange is one line of a customer change file. The files are CSV,
// so the column names come from the `csv` tags:
//
//	id,name,region,seq,op
//	1,Ada,eu,2,upsert
//
// Each line is one event about one customer:
//
//   - Op "upsert" means "the customer now looks like this" (new or changed).
//   - Op "delete" means "the customer is gone".
//
// Seq orders the events of one customer: a higher Seq is newer. Events can
// arrive in any order; the AUTO CDC tables use Seq, not the arrival order.
type CustomerChange struct {
	ID     int64  `json:"id" csv:"id"`
	Name   string `json:"name" csv:"name"`
	Region string `json:"region" csv:"region"`
	Seq    int64  `json:"seq" csv:"seq"`
	Op     string `json:"op" csv:"op"`
}

// Customer is what the customers tables store about a customer: the event
// without its Seq and Op columns, which only matter while applying events.
type Customer struct {
	ID     int64  `json:"id"`
	Name   string `json:"name"`
	Region string `json:"region"`
}

// The types below are short names for the rows that the pipelines produce.
// They are aliases (with "="), so they are exactly the stream types.

// CustomerVersion is one row of the customer_history table: one version of a
// customer, valid from one Seq to the next.
type CustomerVersion = stream.Versioned[Customer]

// OrderWithCustomer is an order joined with its customer (inner join).
type OrderWithCustomer = stream.Pair[Order, Customer]

// OrderWithMaybeCustomer is an order joined with its customer, if the
// customer exists (left join). Right.Valid is false when there is no customer.
type OrderWithMaybeCustomer = stream.Pair[Order, stream.Opt[Customer]]

// CustomerTotal is a customer ID with a number (a sum or a count).
type CustomerTotal = stream.KV[int64, int64]

// RegionTotal is a region with a number (a sum or a count).
type RegionTotal = stream.KV[string, int64]
