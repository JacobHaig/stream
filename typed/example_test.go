package typed_test

import (
	"context"
	"fmt"
	"slices"

	"github.com/uhstray-io/stream/typed"
	"github.com/uhstray-io/stream/typed/typedtest"
)

// Order is a row of the orders source.
type Order struct {
	ID         int64 `json:"id"`
	CustomerID int64 `json:"customer_id"`
	Amount     int64 `json:"amount"`
}

// CustomerChange is a change event for a customer.
type CustomerChange struct {
	ID     int64  `json:"id"`
	Region string `json:"region"`
	LSN    int64  `json:"lsn"`
	Op     string `json:"op"` // "upsert" or "delete"
}

// OrderWithCustomer is an order joined with its customer.
type OrderWithCustomer = typed.Pair[Order, CustomerChange]

func amountIsPositive(o Order) bool       { return o.Amount > 0 }
func orderCustomer(o Order) int64         { return o.CustomerID }
func orderAmount(o Order) int64           { return o.Amount }
func customerID(c CustomerChange) int64   { return c.ID }
func customerLSN(c CustomerChange) int64  { return c.LSN }
func isDelete(c CustomerChange) bool      { return c.Op == "delete" }
func regionOf(p OrderWithCustomer) string { return p.Right.Region }
func amountOf(p OrderWithCustomer) int64  { return p.Left.Amount }

// salesTables are the tables of the sales pipeline that the example prints.
type salesTables struct {
	spendPerCustomer typed.Stream[typed.KV[int64, int64]]
	revenuePerRegion typed.Stream[typed.KV[string, int64]]
}

// defineSales defines the pipeline of the plan, step by step.
func defineSales(orderFiles typed.Source[Order], customerChanges typed.Source[CustomerChange]) (*typed.Pipeline, salesTables) {
	p := typed.NewPipeline("sales", typed.Storage("mem://lake/sales"))

	// 1. Read a source. Nothing is stored yet.
	rawOrders := p.Read(orderFiles)

	// 2. Streaming table with an expectation.
	orders := p.StreamingTable("orders", rawOrders,
		typed.Expect("amount_is_positive", amountIsPositive, typed.Drop))

	// 3. Materialized view: total spend per customer.
	spendPerCustomer := orders.GroupBy(orderCustomer).Sum(orderAmount)
	spend := p.MaterializedView("spend_per_customer", spendPerCustomer)

	// 4. AUTO CDC, SCD type 1: one current row per customer.
	customers := p.AutoCDC("customers", p.Read(customerChanges),
		typed.Key(customerID),
		typed.SequenceBy(customerLSN),
		typed.DeleteWhen(isDelete))

	// 5. Join (a package function) then aggregate.
	ordersWithCustomer := typed.Join(orders, customers, orderCustomer, customerID)
	revenuePerRegion := ordersWithCustomer.GroupBy(regionOf).Sum(amountOf)
	revenue := p.MaterializedView("revenue_per_region", revenuePerRegion)

	return p, salesTables{spendPerCustomer: spend, revenuePerRegion: revenue}
}

// printRows prints a table's rows in a stable order.
func printRows[T comparable](name string, rows []T) {
	lines := make([]string, len(rows))
	for i, r := range rows {
		lines[i] = fmt.Sprint(r)
	}
	slices.Sort(lines)
	fmt.Println(name, lines)
}

// Example runs the sales pipeline of the plan in memory, two epochs long.
func Example() {
	orderFiles := typedtest.NewSource[Order]("orders")
	customerChanges := typedtest.NewSource[CustomerChange]("customer_changes")
	p, tables := defineSales(orderFiles, customerChanges)

	h, err := typedtest.New(p)
	if err != nil {
		fmt.Println(err)
		return
	}
	ctx := context.Background()

	// Epoch 1: two customers and three orders; one order fails the
	// expectation and is dropped.
	customerChanges.Insert(
		CustomerChange{ID: 1, Region: "eu", LSN: 1, Op: "upsert"},
		CustomerChange{ID: 2, Region: "us", LSN: 1, Op: "upsert"})
	orderFiles.Insert(
		Order{ID: 10, CustomerID: 1, Amount: 30},
		Order{ID: 11, CustomerID: 2, Amount: 20},
		Order{ID: 12, CustomerID: 1, Amount: -5})
	if err := h.Step(ctx); err != nil {
		fmt.Println(err)
		return
	}
	printRows("spend:", typedtest.Rows(h, tables.spendPerCustomer))
	printRows("revenue:", typedtest.Rows(h, tables.revenuePerRegion))

	// Epoch 2: customer 2 moves to the eu region. The revenue view is
	// updated without recomputing it.
	customerChanges.Insert(CustomerChange{ID: 2, Region: "eu", LSN: 2, Op: "upsert"})
	if err := h.Step(ctx); err != nil {
		fmt.Println(err)
		return
	}
	printRows("revenue:", typedtest.Rows(h, tables.revenuePerRegion))

	// Output:
	// spend: [{1 30} {2 20}]
	// revenue: [{eu 30} {us 20}]
	// revenue: [{eu 50}]
}

// ExamplePipeline_AutoCDCHistory shows a late event being placed into the
// history of a key.
func ExamplePipeline_AutoCDCHistory() {
	changes := typedtest.NewSource[CustomerChange]("customer_changes")
	p := typed.NewPipeline("customers")
	history := p.AutoCDCHistory("customer_history", p.Read(changes),
		typed.Key(customerID),
		typed.SequenceBy(customerLSN),
		typed.DeleteWhen(isDelete))
	h, err := typedtest.New(p)
	if err != nil {
		fmt.Println(err)
		return
	}

	// Epoch 1: LSN 1 and LSN 3 arrive.
	changes.Insert(
		CustomerChange{ID: 1, Region: "eu", LSN: 1, Op: "upsert"},
		CustomerChange{ID: 1, Region: "apac", LSN: 3, Op: "upsert"})
	if err := h.Step(context.Background()); err != nil {
		fmt.Println(err)
		return
	}

	// Epoch 2: LSN 2 arrives late and goes between them.
	changes.Insert(CustomerChange{ID: 1, Region: "us", LSN: 2, Op: "upsert"})
	if err := h.Step(context.Background()); err != nil {
		fmt.Println(err)
		return
	}

	rows := typedtest.Rows(h, history)
	slices.SortFunc(rows, func(a, b typed.Versioned[CustomerChange]) int { return int(a.ValidFrom - b.ValidFrom) })
	for _, v := range rows {
		fmt.Printf("%s from %d to %d current=%v\n", v.Row.Region, v.ValidFrom, v.ValidTo, v.Current)
	}

	// Output:
	// eu from 1 to 2 current=false
	// us from 2 to 3 current=false
	// apac from 3 to 0 current=true
}
