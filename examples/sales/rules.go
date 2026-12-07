package sales

// This file has the small functions that the pipelines use. Each one does one
// thing, and its name says what. Giving them names (instead of writing them
// inline) keeps pipelines.go short and easy to read.

// LargeOrderAmount is the smallest amount that counts as a large order.
const LargeOrderAmount = 100

// --- Orders ---

// amountIsPositive is the rule for the orders table: an order must have an
// amount above zero.
func amountIsPositive(o Order) bool { return o.Amount > 0 }

// isLargeOrder reports whether an order is large.
func isLargeOrder(o Order) bool { return o.Amount >= LargeOrderAmount }

// orderCustomer returns the customer of an order. It is the key used to group
// orders by customer and to join orders with customers.
func orderCustomer(o Order) int64 { return o.CustomerID }

// orderAmount returns the amount of an order. It is the value that is summed.
func orderAmount(o Order) int64 { return o.Amount }

// --- Customer change events ---

// eventCustomer returns the customer an event is about. It is the key of
// the AUTO CDC tables.
func eventCustomer(c CustomerChange) int64 { return c.ID }

// customerSeq returns the sequence number of an event. A higher number is a
// newer event.
func customerSeq(c CustomerChange) int64 { return c.Seq }

// isDelete reports whether an event deletes its customer.
func isDelete(c CustomerChange) bool { return c.Op == "delete" }

// customerDetails is what the customers tables store from an event: the
// customer, without the Seq and Op columns.
func customerDetails(c CustomerChange) Customer {
	return Customer{ID: c.ID, Name: c.Name, Region: c.Region}
}

// --- Customers ---

// customerID returns a customer's ID. It is the key used to join customers
// with orders.
func customerID(c Customer) int64 { return c.ID }

// --- Joined rows ---

// regionOfOrder returns the region of the customer of a joined order.
func regionOfOrder(p OrderWithCustomer) string { return p.Right.Region }

// amountOfOrder returns the amount of a joined order.
func amountOfOrder(p OrderWithCustomer) int64 { return p.Left.Amount }

// regionOrUnknown returns the region of the customer of an order, or
// "unknown" when the order's customer does not exist (left join, no match).
func regionOrUnknown(p OrderWithMaybeCustomer) string {
	customer, found := p.Right.Get()
	if !found {
		return "unknown"
	}
	return customer.Region
}
