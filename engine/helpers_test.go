package engine

import (
	"context"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/uhstray-io/stream/stream"
	"github.com/uhstray-io/stream/stream/streamtest"
	"github.com/uhstray-io/stream/table"
	"github.com/uhstray-io/stream/zset"
)

// Row types of the test pipelines. Fields are exported for gob and JSON.
type Order struct {
	ID       int64 `json:"id"`
	Customer int64 `json:"customer"`
	Amount   int64 `json:"amount"`
}

type Customer struct {
	ID     int64  `json:"id"`
	Region string `json:"region"`
}

type Item struct {
	SKU string `json:"sku"`
	Qty int64  `json:"qty"`
}

var memSeq atomic.Int64

// memURL returns a mem:// URL that no other test uses.
func memURL(what string) string {
	return fmt.Sprintf("mem://engine-test-%d/%s", memSeq.Add(1), what)
}

// quiet is a logger that drops everything.
var quiet = slog.New(slog.DiscardHandler)

// testOpts are the engine options of most tests: quiet and fast retries.
func testOpts(ckpt string, more ...Option) []Option {
	return append([]Option{Checkpoints(ckpt), Logger(quiet), Backoff(time.Millisecond, 10*time.Millisecond)}, more...)
}

// contents reads a table and returns each row with its multiplicity.
func contents[T comparable](t testing.TB, loc string) map[T]int64 {
	t.Helper()
	b, err := table.SnapshotBatch[T](context.Background(), loc)
	if err != nil {
		t.Fatalf("snapshot %s: %v", loc, err)
	}
	return zset.ToMap(b)
}

// equalMaps fails the test if two multisets differ.
func equalMaps[T comparable](t testing.TB, what string, got, want map[T]int64) {
	t.Helper()
	for k, v := range want {
		if v == 0 {
			delete(want, k)
		}
	}
	if !maps.Equal(got, want) {
		t.Errorf("%s:\n got  %v\n want %v", what, sorted(got), sorted(want))
	}
}

func sorted[T comparable](m map[T]int64) []string {
	var out []string
	for k, v := range m {
		out = append(out, fmt.Sprintf("%+v x%d", k, v))
	}
	slices.Sort(out)
	return out
}

func statusOf(t testing.TB, e *Engine, name string) Status {
	t.Helper()
	for _, s := range e.Status() {
		if s.Pipeline == name {
			return s
		}
	}
	t.Fatalf("no status for pipeline %s", name)
	return Status{}
}

// salesInputs holds the sources of the sales pipeline.
type salesInputs struct {
	orders    *streamtest.Source[Order]
	customers *streamtest.Source[Customer]
}

func newSalesInputs() salesInputs {
	return salesInputs{
		orders:    streamtest.NewSource[Order]("orders"),
		customers: streamtest.NewSource[Customer]("customers"),
	}
}

func positive(o Order) bool                              { return o.Amount > 0 }
func orderCustomer(o Order) int64                        { return o.Customer }
func orderAmount(o Order) int64                          { return o.Amount }
func customerID(c Customer) int64                        { return c.ID }
func bigSpender(kv stream.KV[int64, int64]) bool         { return kv.Value >= 100 }
func joinedRegion(p stream.Pair[Order, Customer]) string { return p.Right.Region }
func joinedAmount(p stream.Pair[Order, Customer]) int64  { return p.Left.Amount }

// salesPipeline is a multi-table DAG:
//
//	orders (streaming table, drops amount <= 0)
//	  -> spend (MV: sum per customer) -> big_spenders (MV over an MV)
//	customers (streaming table)
//	orders ⋈ customers -> revenue_by_region (MV)
//
// joinHook, if set, runs inside a Map after the join, on every joined order.
// The join has stateful inputs, so a panic there fails an epoch after some
// operators have applied it (mid-Exec).
func salesPipeline(storage string, in salesInputs, joinHook func(Order)) *stream.Pipeline {
	p := stream.NewPipeline("sales", stream.Storage(storage), stream.Parallelism(4))
	orders := p.StreamingTable("orders", p.Read(in.orders), stream.Expect("positive", positive, stream.Drop))
	spend := p.MaterializedView("spend", orders.GroupBy(orderCustomer).Sum(orderAmount))
	p.MaterializedView("big_spenders", spend.Filter(bigSpender))
	customers := p.StreamingTable("customers", p.Read(in.customers))
	joined := stream.Join(orders, customers, orderCustomer, customerID)
	if joinHook != nil {
		joined = joined.Map[stream.Pair[Order, Customer]](func(p stream.Pair[Order, Customer]) stream.Pair[Order, Customer] {
			joinHook(p.Left)
			return p
		})
	}
	p.MaterializedView("revenue_by_region", joined.GroupBy(joinedRegion).Sum(joinedAmount))
	return p
}

// loc returns the location of a table under a pipeline storage URL, like
// stream.Storage does: the name goes before the query.
func loc(storage, name string) string {
	path, query, ok := strings.Cut(storage, "?")
	path = strings.TrimRight(path, "/") + "/" + name
	if ok {
		path += "?" + query
	}
	return path
}

// withHook installs a test hook.
func withHook(h hookFunc) Option { return func(c *config) { c.hook = h } }

// salesRef computes the sales tables from scratch.
type salesRef struct {
	orders    map[Order]int64
	customers map[Customer]int64
	spend     map[stream.KV[int64, int64]]int64
	big       map[stream.KV[int64, int64]]int64
	revenue   map[stream.KV[string, int64]]int64
}

func refSales(orders []Order, customers []Customer) salesRef {
	r := salesRef{
		orders:    map[Order]int64{},
		customers: map[Customer]int64{},
		spend:     map[stream.KV[int64, int64]]int64{},
		big:       map[stream.KV[int64, int64]]int64{},
		revenue:   map[stream.KV[string, int64]]int64{},
	}
	sums := map[int64]int64{}
	for _, o := range orders {
		if positive(o) {
			r.orders[o]++
			sums[o.Customer] += o.Amount
		}
	}
	for k, v := range sums {
		kv := stream.KV[int64, int64]{Key: k, Value: v}
		r.spend[kv] = 1
		if bigSpender(kv) {
			r.big[kv] = 1
		}
	}
	regions := map[string]int64{}
	seen := map[string]bool{}
	for _, c := range customers {
		r.customers[c]++
		for o, n := range r.orders {
			if o.Customer == c.ID {
				regions[c.Region] += o.Amount * n
				seen[c.Region] = true
			}
		}
	}
	for k, v := range regions {
		if seen[k] {
			r.revenue[stream.KV[string, int64]{Key: k, Value: v}] = 1
		}
	}
	return r
}

// checkSales compares the stored sales tables with the reference.
func checkSales(t testing.TB, storage string, orders []Order, customers []Customer) {
	t.Helper()
	want := refSales(orders, customers)
	equalMaps(t, "orders", contents[Order](t, loc(storage, "orders")), want.orders)
	equalMaps(t, "customers", contents[Customer](t, loc(storage, "customers")), want.customers)
	equalMaps(t, "spend", contents[stream.KV[int64, int64]](t, loc(storage, "spend")), want.spend)
	equalMaps(t, "big_spenders", contents[stream.KV[int64, int64]](t, loc(storage, "big_spenders")), want.big)
	equalMaps(t, "revenue_by_region", contents[stream.KV[string, int64]](t, loc(storage, "revenue_by_region")), want.revenue)
}

// orderBatch returns n orders with IDs from first, some with a non-positive
// amount (dropped by the expectation).
func orderBatch(first, n int64) []Order {
	var out []Order
	for i := first; i < first+n; i++ {
		amt := (i*37)%90 - 10 // some <= 0
		out = append(out, Order{ID: i, Customer: i % 7, Amount: amt})
	}
	return out
}

func customerBatch() []Customer {
	var out []Customer
	for i := range int64(7) {
		out = append(out, Customer{ID: i, Region: []string{"north", "south", "east"}[i%3]})
	}
	return out
}
