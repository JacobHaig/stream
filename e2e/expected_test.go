package e2e

import "github.com/uhstray-io/stream/examples/sales"

// This file has the expected contents of every table, worked out by hand
// from the sample files in examples/sales/data.go. They do not come from the
// engine, so they check it.

// tables is the expected contents of the nine tables. Row order does not
// matter.
type tables struct {
	// pipeline "ingest"
	orders          []sales.Order
	customers       []sales.Customer
	customerHistory []sales.CustomerVersion
	// pipeline "analytics"
	spendPerCustomer       []sales.CustomerTotal
	revenuePerRegion       []sales.RegionTotal
	customersWithoutOrders []sales.Customer
	ordersPerRegion        []sales.RegionTotal
	// pipeline "audit"
	largeOrders            []sales.Order
	largeOrdersPerCustomer []sales.CustomerTotal
}

// The customers, as the customers tables store them: the change events
// without their Seq and Op columns.
var (
	adaUS  = sales.Customer{ID: 1, Name: "Ada", Region: "us"}   // seq 1, arrives late in batch 2
	adaEU  = sales.Customer{ID: 1, Name: "Ada", Region: "eu"}   // seq 2
	boUS   = sales.Customer{ID: 2, Name: "Bo", Region: "us"}    // seq 1 and seq 3
	boAPAC = sales.Customer{ID: 2, Name: "Bo", Region: "apac"}  // seq 2, out of order
	cyAPAC = sales.Customer{ID: 3, Name: "Cy", Region: "apac"}  // seq 1
	cyUS   = sales.Customer{ID: 3, Name: "Cy", Region: "us"}    // seq 2, batch 2
	diEU   = sales.Customer{ID: 4, Name: "Di", Region: "eu"}    // seq 1, deleted at seq 2
	eve    = sales.Customer{ID: 5, Name: "Eve", Region: "apac"} // seq 1, batch 2
)

// The orders that pass the amount_is_positive rule.
var (
	order101 = sales.Order{ID: 101, CustomerID: 1, Amount: 120}
	order102 = sales.Order{ID: 102, CustomerID: 2, Amount: 80}
	order103 = sales.Order{ID: 103, CustomerID: 1, Amount: 30}
	order104 = sales.Order{ID: 104, CustomerID: 9, Amount: 50}  // customer 9 does not exist
	order106 = sales.Order{ID: 106, CustomerID: 3, Amount: 150} // batch 2
)

// version is a short way to write one row of customer_history. validTo 0
// means the version is current.
func version(c sales.Customer, validFrom, validTo int64) sales.CustomerVersion {
	return sales.CustomerVersion{Row: c, ValidFrom: validFrom, ValidTo: validTo, Current: validTo == 0}
}

// afterFirstBatch is every table after the first batch of files.
func afterFirstBatch() tables {
	return tables{
		// Order 105 (amount -10) is dropped by the expectation.
		orders: []sales.Order{order101, order102, order103, order104},

		// Bo's seq 2 event arrived after seq 3, so it is ignored.
		// Di was deleted.
		customers: []sales.Customer{adaEU, boUS, cyAPAC},

		// Bo's seq 2 version sits between seq 1 and seq 3. Di's version is
		// closed by the delete at seq 2.
		customerHistory: []sales.CustomerVersion{
			version(adaEU, 2, 0),
			version(boUS, 1, 2),
			version(boAPAC, 2, 3),
			version(boUS, 3, 0),
			version(cyAPAC, 1, 0),
			version(diEU, 1, 2),
		},

		// Customer 1: 120 + 30. Customer 2: 80. Customer 9: 50.
		spendPerCustomer: []sales.CustomerTotal{{Key: 1, Value: 150}, {Key: 2, Value: 80}, {Key: 9, Value: 50}},

		// Ada is in eu (150), Bo in us (80). Order 104 has no customer.
		revenuePerRegion: []sales.RegionTotal{{Key: "eu", Value: 150}, {Key: "us", Value: 80}},

		// Cy has no order yet.
		customersWithoutOrders: []sales.Customer{cyAPAC},

		// eu: 101, 103. us: 102. unknown: 104.
		ordersPerRegion: []sales.RegionTotal{{Key: "eu", Value: 2}, {Key: "us", Value: 1}, {Key: "unknown", Value: 1}},

		// Only order 101 has an amount of 100 or more.
		largeOrders:            []sales.Order{order101},
		largeOrdersPerCustomer: []sales.CustomerTotal{{Key: 1, Value: 1}},
	}
}

// afterBothBatches is every table after both batches of files.
func afterBothBatches() tables {
	return tables{
		// Order 107 (amount 0) is dropped by the expectation.
		orders: []sales.Order{order101, order102, order103, order104, order106},

		// Ada's late seq 1 event is ignored (she has seq 2). Cy moved to
		// us. Eve is new.
		customers: []sales.Customer{adaEU, boUS, cyUS, eve},

		// Ada's late event becomes her first version. Cy's apac version is
		// closed at seq 2.
		customerHistory: []sales.CustomerVersion{
			version(adaUS, 1, 2),
			version(adaEU, 2, 0),
			version(boUS, 1, 2),
			version(boAPAC, 2, 3),
			version(boUS, 3, 0),
			version(cyAPAC, 1, 2),
			version(cyUS, 2, 0),
			version(diEU, 1, 2),
			version(eve, 1, 0),
		},

		spendPerCustomer: []sales.CustomerTotal{{Key: 1, Value: 150}, {Key: 2, Value: 80}, {Key: 3, Value: 150}, {Key: 9, Value: 50}},

		// us: Bo 80 + Cy 150.
		revenuePerRegion: []sales.RegionTotal{{Key: "eu", Value: 150}, {Key: "us", Value: 230}},

		// Cy has an order now; Eve has none.
		customersWithoutOrders: []sales.Customer{eve},

		ordersPerRegion: []sales.RegionTotal{{Key: "eu", Value: 2}, {Key: "us", Value: 2}, {Key: "unknown", Value: 1}},

		largeOrders:            []sales.Order{order101, order106},
		largeOrdersPerCustomer: []sales.CustomerTotal{{Key: 1, Value: 1}, {Key: 3, Value: 1}},
	}
}
