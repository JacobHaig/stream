package engine

import (
	"context"
	"errors"
	"maps"
	"net/url"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/uhstray-io/stream/storage"
	"github.com/uhstray-io/stream/storage/s3/s3test"
	"github.com/uhstray-io/stream/table"
	"github.com/uhstray-io/stream/typed"
	"github.com/uhstray-io/stream/typed/typedtest"
	"github.com/uhstray-io/stream/zset"
)

// reportPipeline reads the spend table of the sales pipeline (a change feed
// with retractions) and keeps the total spend.
func reportPipeline(storage, salesStorage string, opts ...typed.Option) *typed.Pipeline {
	p := typed.NewPipeline("report", typed.Storage(storage))
	spend := p.Read(table.Source[typed.KV[int64, int64]]("sales_spend", loc(salesStorage, "spend")))
	total := spend.GroupBy(func(typed.KV[int64, int64]) int64 { return 0 }).
		Sum(func(kv typed.KV[int64, int64]) int64 { return kv.Value })
	p.MaterializedView("total_spend", total, opts...)
	return p
}

// inventoryPipeline is independent of the others.
func inventoryPipeline(storage string, items *typedtest.Source[Item]) *typed.Pipeline {
	p := typed.NewPipeline("inventory", typed.Storage(storage))
	all := p.StreamingTable("items", p.Read(items))
	p.MaterializedView("stock", all.GroupBy(func(i Item) string { return i.SKU }).Sum(func(i Item) int64 { return i.Qty }))
	return p
}

func checkReport(t *testing.T, storage string, orders []Order) {
	t.Helper()
	var total int64
	for _, o := range orders {
		if positive(o) {
			total += o.Amount
		}
	}
	want := map[typed.KV[int64, int64]]int64{{Key: 0, Value: total}: 1}
	equalMaps(t, "total_spend", contents[typed.KV[int64, int64]](t, loc(storage, "total_spend")), want)
}

func checkInventory(t *testing.T, storage string, items []Item) {
	t.Helper()
	wantItems := map[Item]int64{}
	sums := map[string]int64{}
	for _, it := range items {
		wantItems[it]++
		sums[it.SKU] += it.Qty
	}
	wantStock := map[typed.KV[string, int64]]int64{}
	for k, v := range sums {
		wantStock[typed.KV[string, int64]{Key: k, Value: v}] = 1
	}
	equalMaps(t, "items", contents[Item](t, loc(storage, "items")), wantItems)
	equalMaps(t, "stock", contents[typed.KV[string, int64]](t, loc(storage, "stock")), wantStock)
}

// TestThreePipelines runs three pipelines at once: sales (a table DAG with
// an MV over an MV and a join), report (reads sales' spend table, so it
// depends on sales without DependsOn) and inventory (independent). It runs
// three rounds of new data and compares every table with a reference.
func TestThreePipelines(t *testing.T) {
	salesStorage, reportStorage, invStorage, ckpt := memURL("sales"), memURL("report"), memURL("inv"), memURL("ckpt")
	in := newSalesInputs()
	items := typedtest.NewSource[Item]("items")

	e := New(testOpts(ckpt)...)
	for _, err := range []error{
		e.Add(salesPipeline(salesStorage, in, nil), Triggered()),
		e.Add(reportPipeline(reportStorage, salesStorage), Triggered()),
		e.Add(inventoryPipeline(invStorage, items), Triggered()),
	} {
		if err != nil {
			t.Fatal(err)
		}
	}

	var orders []Order
	var allItems []Item
	customers := customerBatch()
	in.customers.Insert(customers[:4]...)
	for round := range int64(3) {
		batch := orderBatch(round*25, 25)
		orders = append(orders, batch...)
		in.orders.Insert(batch...)
		if round == 1 {
			in.customers.Insert(customers[4:]...)
		}
		its := []Item{{SKU: "a", Qty: round + 1}, {SKU: "b", Qty: 2}, {SKU: "c", Qty: round}}
		allItems = append(allItems, its...)
		items.Insert(its...)

		if err := e.Run(t.Context()); err != nil {
			t.Fatalf("round %d: %v", round, err)
		}
		checkSales(t, salesStorage, orders, customers[:min(len(customers), 4+3*int(round))])
		checkReport(t, reportStorage, orders)
		checkInventory(t, invStorage, allItems)
	}

	// Per-table totals: every order was checked once by the expectation.
	var dropped, kept int64
	for _, o := range orders {
		if positive(o) {
			kept++
		} else {
			dropped++
		}
	}
	st := statusOf(t, e, "sales")
	i := slices.IndexFunc(st.Tables, func(ts TableStatus) bool { return ts.Name == "orders" })
	if i < 0 {
		t.Fatalf("no orders table in status %+v", st.Tables)
	}
	ord := st.Tables[i]
	if ord.Location != loc(salesStorage, "orders") || ord.Rows != kept || len(ord.Expectations) != 1 ||
		ord.Expectations[0] != (ExpectationStatus{Name: "positive", Policy: "drop", Passed: kept, Failed: dropped, Dropped: dropped}) {
		t.Errorf("orders status %+v, want %d rows, %d passed, %d dropped", ord, kept, kept, dropped)
	}
	if len(st.Tables) != 5 {
		t.Errorf("%d tables in status, want 5", len(st.Tables))
	}

	if got := statusOf(t, e, "report").Upstreams; !slices.Equal(got, []string{"sales"}) {
		t.Errorf("report upstreams = %v, want [sales] (found from its table source)", got)
	}
	for _, s := range e.Status() {
		if s.State != StateCompleted || s.LastEpoch != 3 || s.Epochs != 3 || s.LastError != nil {
			t.Errorf("status %+v, want completed at epoch 3", s)
		}
	}

	// The event log has the epochs, with rows and expectation counts.
	evs, err := ReadEvents(t.Context(), ckpt, "sales")
	if err != nil {
		t.Fatal(err)
	}
	var committed []uint64
	for _, ev := range evs {
		if ev.Type != EventEpochCommitted {
			continue
		}
		committed = append(committed, ev.Epoch)
		if len(ev.Nodes) == 0 {
			t.Errorf("epoch %d: no node rows", ev.Epoch)
		}
		i := slices.IndexFunc(ev.Tables, func(te TableEvent) bool { return te.Name == "orders" })
		if i < 0 || len(ev.Tables[i].Expectations) != 1 || ev.Tables[i].Expectations[0].Passed+ev.Tables[i].Expectations[0].Failed != 25 {
			t.Errorf("epoch %d: orders table event %+v, want expectation counts over 25 rows", ev.Epoch, ev.Tables)
		}
	}
	if !slices.Equal(committed, []uint64{1, 2, 3}) {
		t.Errorf("committed events %v, want [1 2 3]", committed)
	}
}

var errCrash = errors.New("simulated crash")

// TestCrashRecovery crashes the sales pipeline at each step of epoch 2,
// restarts it with a fresh engine and checks that the tables equal a
// single clean run (exactly-once).
func TestCrashRecovery(t *testing.T) {
	for _, point := range []hookPoint{hookAfterOffsets, hookAfterExec, hookAfterTables, hookAfterNodes, hookAfterState} {
		t.Run(string(point), func(t *testing.T) {
			crash := withHook(func(_ string, p hookPoint, epoch uint64) error {
				if p == point && epoch == 2 {
					return permanent(errCrash)
				}
				return nil
			})
			testCrash(t, crash, nil)
		})
	}

	// A panic in an operator after the join (whose state already has the
	// epoch) with no retries: the pipeline fails; the restart replays.
	t.Run("mid_exec", func(t *testing.T) {
		var armed atomic.Bool
		armed.Store(true)
		hook := func(o Order) {
			if o.ID >= 25 && armed.Load() {
				panic("simulated crash in an operator")
			}
		}
		testCrash(t, Retries(0), func() { armed.Store(false) }, hook)
	})
}

// testCrash runs epoch 1 cleanly, epoch 2 with crashOpt (it must fail),
// then epochs 2 and 3 with a fresh engine. disarm runs before the restart;
// joinHook goes into every sales pipeline.
func testCrash(t *testing.T, crashOpt Option, disarm func(), joinHook ...func(Order)) {
	storage, ckpt := memURL("sales"), memURL("ckpt")
	in := newSalesInputs()
	var hook func(Order)
	if len(joinHook) > 0 {
		hook = joinHook[0]
	}
	customers := customerBatch()
	in.customers.Insert(customers...)
	var orders []Order
	push := func(first int64) {
		b := orderBatch(first, 25)
		orders = append(orders, b...)
		in.orders.Insert(b...)
	}
	run := func(opts ...Option) (*Engine, error) {
		e := New(testOpts(ckpt, opts...)...)
		if err := e.Add(salesPipeline(storage, in, hook), Triggered()); err != nil {
			t.Fatal(err)
		}
		return e, e.Run(t.Context())
	}

	push(0)
	if _, err := run(); err != nil {
		t.Fatal(err)
	}
	push(25)
	e, err := run(crashOpt)
	if err == nil {
		t.Fatal("crash run succeeded")
	}
	if st := statusOf(t, e, "sales"); st.State != StateFailed || st.LastEpoch != 1 {
		t.Fatalf("after crash: %+v", st)
	}
	if disarm != nil {
		disarm()
	}
	push(50)
	e, err = run()
	if err != nil {
		t.Fatal(err)
	}
	checkSales(t, storage, orders, customers)
	if st := statusOf(t, e, "sales"); st.LastEpoch != 3 {
		t.Errorf("last epoch %d, want 3 (epoch 2 replayed with its logged offsets, then 3)", st.LastEpoch)
	}
	evs, err := ReadEvents(t.Context(), ckpt, "sales")
	if err != nil {
		t.Fatal(err)
	}
	if !slices.ContainsFunc(evs, func(ev Event) bool {
		return ev.Type == EventRecovered && ev.Epoch == 1 && strings.Contains(ev.Message, "replaying")
	}) {
		t.Errorf("no recovered event that replays epoch 2")
	}
}

// TestRetryAfterMidExecFailure fails the join branch once: the engine must
// restore the state of the last epoch before it retries, or the join state
// would hold epoch 2 twice.
func TestRetryAfterMidExecFailure(t *testing.T) {
	storage, ckpt := memURL("sales"), memURL("ckpt")
	in := newSalesInputs()
	customers := customerBatch()
	in.customers.Insert(customers...)
	var fails atomic.Int32
	hook := func(o Order) {
		if o.ID >= 25 && fails.Add(1) == 1 {
			panic("transient operator failure")
		}
	}
	e := New(testOpts(ckpt)...)
	if err := e.Add(salesPipeline(storage, in, hook), Triggered()); err != nil {
		t.Fatal(err)
	}
	orders := orderBatch(0, 25)
	in.orders.Insert(orders...)
	if err := e.Run(t.Context()); err != nil {
		t.Fatal(err)
	}
	b := orderBatch(25, 25)
	orders = append(orders, b...)
	in.orders.Insert(b...)
	if err := e.Run(t.Context()); err != nil {
		t.Fatal(err)
	}
	// Add a third round so a corrupted join state would show.
	b = orderBatch(50, 25)
	orders = append(orders, b...)
	in.orders.Insert(b...)
	if err := e.Run(t.Context()); err != nil {
		t.Fatal(err)
	}
	checkSales(t, storage, orders, customers)
	if st := statusOf(t, e, "sales"); st.Retries != 1 || st.LastEpoch != 3 {
		t.Errorf("status %+v, want 1 retry and epoch 3", st)
	}
}

// TestContinuous checks that a Continuous pipeline picks up new data and
// that canceling the context stops everything (synctest fails the test if a
// goroutine is left behind).
func TestContinuous(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		storage, reportStorage, ckpt := memURL("sales"), memURL("report"), memURL("ckpt")
		in := newSalesInputs()
		customers := customerBatch()
		in.customers.Insert(customers...)
		orders := orderBatch(0, 10)
		in.orders.Insert(orders...)

		e := New(testOpts(ckpt)...)
		e.Add(salesPipeline(storage, in, nil), Continuous(time.Second))
		e.Add(reportPipeline(reportStorage, storage), Continuous(time.Second))
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan error, 1)
		go func() { done <- e.Run(ctx) }()

		time.Sleep(3 * time.Second)
		synctest.Wait()
		checkSales(t, storage, orders, customers)
		checkReport(t, reportStorage, orders)
		if st := statusOf(t, e, "sales"); st.State != StateIdle {
			t.Errorf("sales state %s, want idle", st.State)
		}

		for round := int64(1); round <= 3; round++ {
			b := orderBatch(round*10, 10)
			orders = append(orders, b...)
			in.orders.Insert(b...)
			time.Sleep(3 * time.Second)
			synctest.Wait()
		}
		checkSales(t, storage, orders, customers)
		checkReport(t, reportStorage, orders)

		cancel()
		if err := <-done; err != nil {
			t.Fatalf("Run after cancel: %v", err)
		}
		for _, s := range e.Status() {
			if s.State != StateStopped {
				t.Errorf("%s: state %s, want stopped", s.Pipeline, s.State)
			}
		}
	})
}

// TestTriggeredCanceled checks that canceling a Triggered run is reported.
func TestTriggeredCanceled(t *testing.T) {
	storage, ckpt := memURL("sales"), memURL("ckpt")
	in := newSalesInputs()
	in.orders.Insert(orderBatch(0, 5)...)
	e := New(testOpts(ckpt)...)
	e.Add(salesPipeline(storage, in, nil), Triggered())
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	err := e.Run(ctx)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want context.Canceled", err)
	}
	if st := statusOf(t, e, "sales"); st.State != StateStopped {
		t.Errorf("state %s, want stopped", st.State)
	}
}

// TestS3Checkpoints keeps checkpoints and tables in the fake S3 server and
// loses the response to the commit-log write (the write is applied), and
// then fails the next commit-log write more often than the S3 client
// retries, so that the engine retries the epoch.
func TestS3Checkpoints(t *testing.T) {
	srv := s3test.NewServer(t)
	srv.SetEnv(t)
	ckpt, storage := srv.URL("lake", "ckpt"), srv.URL("lake", "tables")
	srv.InjectFault(s3test.Fault{Method: "PUT", Key: "ckpt/sales/" + epochKey(commitsDir, 1, ".json"), Status: 500, AfterApply: true})
	srv.InjectFault(s3test.Fault{Method: "PUT", Key: "ckpt/sales/" + epochKey(commitsDir, 2, ".json"), Status: 503, Times: 6})

	in := newSalesInputs()
	customers := customerBatch()
	in.customers.Insert(customers...)
	e := New(testOpts(ckpt)...)
	if err := e.Add(salesPipeline(storage, in, nil), Triggered()); err != nil {
		t.Fatal(err)
	}
	var orders []Order
	for round := range int64(2) {
		b := orderBatch(round*20, 20)
		orders = append(orders, b...)
		in.orders.Insert(b...)
		if err := e.Run(t.Context()); err != nil {
			t.Fatalf("round %d: %v", round, err)
		}
	}
	checkSales(t, storage, orders, customers)
	st := statusOf(t, e, "sales")
	if st.LastEpoch != 2 || st.Retries != 1 {
		t.Errorf("status %+v, want epoch 2 with 1 retry", st)
	}
	if _, ok := srv.Object("lake", "ckpt/sales/"+epochKey(commitsDir, 2, ".json")); !ok {
		t.Error("commit record of epoch 2 is missing")
	}

	// A fresh engine finds nothing to do and changes nothing.
	e = New(testOpts(ckpt)...)
	e.Add(salesPipeline(storage, in, nil), Triggered())
	if err := e.Run(t.Context()); err != nil {
		t.Fatal(err)
	}
	checkSales(t, storage, orders, customers)
	if st := statusOf(t, e, "sales"); st.LastEpoch != 2 || st.Epochs != 0 {
		t.Errorf("status %+v, want epoch 2 and no new epochs", st)
	}
}

// TestFullRefresh reprocesses everything from the beginning.
func TestFullRefresh(t *testing.T) {
	storage, ckpt := memURL("sales"), memURL("ckpt")
	in := newSalesInputs()
	customers := customerBatch()
	in.customers.Insert(customers...)
	orders := orderBatch(0, 20)
	in.orders.Insert(orders...)
	runOnce := func(opts ...PipelineOption) *Engine {
		e := New(testOpts(ckpt)...)
		e.Add(salesPipeline(storage, in, nil), Triggered(), opts...)
		if err := e.Run(t.Context()); err != nil {
			t.Fatal(err)
		}
		return e
	}
	runOnce()
	b := orderBatch(20, 20)
	orders = append(orders, b...)
	in.orders.Insert(b...)
	runOnce()
	checkSales(t, storage, orders, customers)

	e := runOnce(FullRefresh())
	checkSales(t, storage, orders, customers)
	// Epoch numbers are never reused: all data in one new epoch, 3.
	if st := statusOf(t, e, "sales"); st.LastEpoch != 3 || st.Epochs != 1 {
		t.Errorf("status %+v after full refresh, want one new epoch, 3", st)
	}
	// A second Run of the same engine does not refresh again.
	if err := e.Run(t.Context()); err != nil {
		t.Fatal(err)
	}
	if st := statusOf(t, e, "sales"); st.LastEpoch != 3 {
		t.Errorf("last epoch %d, want 3", st.LastEpoch)
	}
	evs, err := ReadEvents(t.Context(), ckpt, "sales")
	if err != nil {
		t.Fatal(err)
	}
	n := 0
	for _, ev := range evs {
		if ev.Type == EventFullRefresh {
			n++
		}
	}
	if n != 1 {
		t.Errorf("%d full_refresh events, want 1 (the event log survives the refresh)", n)
	}
}

// TestFullRefreshResetsSinks: a full refresh resets ExportTo sinks, so a
// table.Sink export equals a first run (no duplicates), and epoch numbers
// continue above the old ones, so the export sees the new epochs.
func TestFullRefreshResetsSinks(t *testing.T) {
	storage, ckpt, exp := memURL("s"), memURL("ckpt"), memURL("export")
	src := typedtest.NewSource[Item]("items")
	build := func() *typed.Pipeline {
		p := typed.NewPipeline("p", typed.Storage(storage))
		p.StreamingTable("t", p.Read[Item](src),
			typed.ExportTo[Item](table.Sink[Item](exp, table.WriterID{Pipeline: "p", Table: "export"})))
		return p
	}
	run := func(opts ...PipelineOption) *Engine {
		e := New(testOpts(ckpt)...)
		e.Add(build(), Triggered(), opts...)
		if err := e.Run(t.Context()); err != nil {
			t.Fatal(err)
		}
		return e
	}
	want := map[Item]int64{}
	for i := range int64(3) {
		it := Item{SKU: "a", Qty: i}
		want[it]++
		src.Insert(it)
		run() // epochs 1, 2, 3
	}
	e := run(FullRefresh()) // epoch 4, with all 3 rows
	if st := statusOf(t, e, "p"); st.LastEpoch != 4 {
		t.Errorf("last epoch %d after full refresh, want 4", st.LastEpoch)
	}
	equalMaps(t, "export after refresh", contents[Item](t, exp), maps.Clone(want))
	src.Insert(Item{SKU: "b", Qty: 9})
	want[Item{SKU: "b", Qty: 9}]++
	run() // epoch 5
	equalMaps(t, "export", contents[Item](t, exp), maps.Clone(want))
	equalMaps(t, "t", contents[Item](t, loc(storage, "t")), maps.Clone(want))

	// A second refresh counts on from the highest epoch again.
	e = run(FullRefresh())
	if st := statusOf(t, e, "p"); st.LastEpoch != 6 {
		t.Errorf("last epoch %d after second full refresh, want 6", st.LastEpoch)
	}
	equalMaps(t, "export after second refresh", contents[Item](t, exp), want)
}

// TestFullRefreshNeedsResettableSinks: a sink that cannot reset fails the
// refresh before anything is changed.
func TestFullRefreshNeedsResettableSinks(t *testing.T) {
	lake, ckpt := memURL("s"), memURL("ckpt")
	src := typedtest.NewSource[Item]("items")
	build := func() *typed.Pipeline {
		p := typed.NewPipeline("p", typed.Storage(lake))
		p.StreamingTable("t", p.Read[Item](src), typed.ExportTo[Item](recordingSink[Item]{name: "plain", log: &orderLog{}}))
		return p
	}
	src.Insert(Item{SKU: "a", Qty: 1})
	e := New(testOpts(ckpt)...)
	e.Add(build(), Triggered())
	if err := e.Run(t.Context()); err != nil {
		t.Fatal(err)
	}
	keys := func() []string {
		b, err := storage.Open(t.Context(), ckpt+"/p")
		if err != nil {
			t.Fatal(err)
		}
		var out []string
		for info, err := range b.List(t.Context(), "") {
			if err != nil {
				t.Fatal(err)
			}
			if !strings.HasPrefix(info.Key, eventsDir) {
				out = append(out, info.Key)
			}
		}
		return out
	}
	before := keys()

	e = New(testOpts(ckpt)...)
	e.Add(build(), Triggered(), FullRefresh())
	err := e.Run(t.Context())
	for _, w := range []string{"pipeline p", "table t", "sink plain", "implement stream.ResettableSink"} {
		if err == nil || !strings.Contains(err.Error(), w) {
			t.Fatalf("err = %v, want it to mention %q", err, w)
		}
	}
	if after := keys(); !slices.Equal(before, after) {
		t.Errorf("checkpoints changed: before %v after %v", before, after)
	}
	equalMaps(t, "t", contents[Item](t, loc(lake, "t")), map[Item]int64{{SKU: "a", Qty: 1}: 1})
}

// refreshSetup is the cascade fixture: sales, report (reads sales' spend
// table and exports its total to a table.Sink) and inventory (unrelated).
type refreshSetup struct {
	t                             *testing.T
	sales, report, inv, exp, ckpt string
	in                            salesInputs
	items                         *typedtest.Source[Item]
	orders                        []Order
	allItems                      []Item
	customers                     []Customer
}

func newRefreshSetup(t *testing.T) *refreshSetup {
	s := &refreshSetup{t: t, sales: memURL("sales"), report: memURL("report"), inv: memURL("inv"),
		exp: memURL("export"), ckpt: memURL("ckpt"), in: newSalesInputs(),
		items: typedtest.NewSource[Item]("items"), customers: customerBatch()}
	s.in.customers.Insert(s.customers...)
	return s
}

func (s *refreshSetup) push(round int64) {
	b := orderBatch(round*20, 20)
	s.orders = append(s.orders, b...)
	s.in.orders.Insert(b...)
	it := Item{SKU: "k", Qty: round + 1}
	s.allItems = append(s.allItems, it)
	s.items.Insert(it)
}

// engine returns an engine with the three pipelines; refresh lists the
// pipelines that get FullRefresh.
func (s *refreshSetup) engine(opts []Option, refresh ...string) *Engine {
	e := New(testOpts(s.ckpt, opts...)...)
	with := func(name string) []PipelineOption {
		if slices.Contains(refresh, name) {
			return []PipelineOption{FullRefresh()}
		}
		return nil
	}
	report := reportPipeline(s.report, s.sales,
		typed.ExportTo[typed.KV[int64, int64]](table.Sink[typed.KV[int64, int64]](s.exp, table.WriterID{Pipeline: "report", Table: "export"})))
	for _, err := range []error{
		e.Add(salesPipeline(s.sales, s.in, nil), Triggered(), with("sales")...),
		e.Add(report, Triggered(), with("report")...),
		e.Add(inventoryPipeline(s.inv, s.items), Triggered(), with("inventory")...),
	} {
		if err != nil {
			s.t.Fatal(err)
		}
	}
	return e
}

// check compares every table and the export with a from-scratch reference.
func (s *refreshSetup) check() {
	t := s.t
	t.Helper()
	checkSales(t, s.sales, s.orders, s.customers)
	checkReport(t, s.report, s.orders)
	equalMaps(t, "export", contents[typed.KV[int64, int64]](t, s.exp), contents[typed.KV[int64, int64]](t, loc(s.report, "total_spend")))
	checkInventory(t, s.inv, s.allItems)
	for _, p := range []string{"sales", "report", "inventory"} {
		if _, ok, err := (checkpoints{mustSub(t, s.ckpt, p)}).readMarker(t.Context()); err != nil || ok {
			t.Errorf("%s: refresh marker left behind (err %v)", p, err)
		}
	}
}

// refreshCauses returns the causes of the full_refresh events of a pipeline.
func (s *refreshSetup) refreshCauses(p string) []string {
	evs, err := ReadEvents(s.t.Context(), s.ckpt, p)
	if err != nil {
		s.t.Fatal(err)
	}
	var out []string
	for _, ev := range evs {
		if ev.Type == EventFullRefresh {
			out = append(out, ev.Cause)
		}
	}
	return out
}

func mustSub(t *testing.T, url, p string) storage.Bucket {
	t.Helper()
	b, err := storage.Open(t.Context(), url+"/"+p)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// TestFullRefreshCascade: refreshing sales also refreshes report, which
// reads sales' table; inventory is left alone.
func TestFullRefreshCascade(t *testing.T) {
	s := newRefreshSetup(t)
	for round := range int64(2) {
		s.push(round)
		if err := s.engine(nil).Run(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	s.push(2)
	e := s.engine(nil, "sales")
	if err := e.Run(t.Context()); err != nil {
		t.Fatal(err)
	}
	s.check()
	if got := s.refreshCauses("sales"); !slices.Equal(got, []string{"requested"}) {
		t.Errorf("sales refresh causes %v", got)
	}
	if got := s.refreshCauses("report"); !slices.Equal(got, []string{"upstream sales"}) {
		t.Errorf("report refresh causes %v", got)
	}
	if got := s.refreshCauses("inventory"); len(got) != 0 {
		t.Errorf("inventory refreshed: %v", got)
	}
	if st := statusOf(t, e, "inventory"); st.LastEpoch != 3 {
		t.Errorf("inventory last epoch %d, want 3 (not refreshed)", st.LastEpoch)
	}
	// Later runs are normal again.
	s.push(3)
	if err := s.engine(nil).Run(t.Context()); err != nil {
		t.Fatal(err)
	}
	s.check()
}

// TestFullRefreshCrash crashes a cascading refresh at each step; a restart
// without FullRefresh finishes it.
func TestFullRefreshCrash(t *testing.T) {
	for _, c := range []struct {
		pipeline string
		point    hookPoint
	}{
		{"sales", hookRefreshAfterSinks},
		{"sales", hookRefreshAfterDrop},
		{"report", hookRefreshAfterSinks},
		{"report", hookRefreshAfterDrop},
	} {
		t.Run(c.pipeline+"_"+string(c.point), func(t *testing.T) {
			s := newRefreshSetup(t)
			for round := range int64(2) {
				s.push(round)
				if err := s.engine(nil).Run(t.Context()); err != nil {
					t.Fatal(err)
				}
			}
			crash := withHook(func(p string, point hookPoint, _ uint64) error {
				if p == c.pipeline && point == c.point {
					return permanent(errCrash)
				}
				return nil
			})
			if err := s.engine([]Option{crash}, "sales").Run(t.Context()); !errors.Is(err, errCrash) {
				t.Fatalf("crash run: err = %v", err)
			}
			s.push(2)
			if err := s.engine(nil).Run(t.Context()); err != nil {
				t.Fatal(err)
			}
			s.check()
			if got := s.refreshCauses("report"); !slices.Equal(got, []string{"upstream sales"}) {
				t.Errorf("report refresh causes %v, want one", got)
			}
			if got := s.refreshCauses("sales"); !slices.Equal(got, []string{"requested"}) {
				t.Errorf("sales refresh causes %v, want one", got)
			}
		})
	}
}

// panicky wraps a source and panics in Latest or Read when asked.
type panicky struct {
	*typedtest.Source[Boom]
	inLatest, inRead bool
}

func (p panicky) Latest(ctx context.Context, from typed.Offset) (typed.Offset, error) {
	if p.inLatest {
		panic("boom in Latest")
	}
	return p.Source.Latest(ctx, from)
}

func (p panicky) Read(ctx context.Context, from, to typed.Offset) (zset.Batch[Boom], error) {
	if p.inRead {
		panic("boom in Read")
	}
	return p.Source.Read(ctx, from, to)
}

// Boom panics when it is encoded to JSON with N < 0.
type Boom struct{ N int64 }

func (b Boom) MarshalJSON() ([]byte, error) {
	if b.N < 0 {
		panic("boom in MarshalJSON")
	}
	return []byte(`{"N":` + strconv.FormatInt(b.N, 10) + `}`), nil
}

// panicSink panics in Commit.
type panicSink struct{}

func (panicSink) Name() string { return "panic_sink" }
func (panicSink) Commit(context.Context, uint64, zset.Batch[Boom]) error {
	panic("boom in Sink.Commit")
}

// TestPanicsOutsideExec checks that a panic in user code that runs outside
// Graph.Exec (sources, sinks, the row encoding of a table commit) fails
// only its pipeline, is not retried, and leaves the stack in the event log.
func TestPanicsOutsideExec(t *testing.T) {
	tests := []struct {
		name  string
		build func(storage string, src *typedtest.Source[Boom]) *typed.Pipeline
		row   Boom
		want  string
	}{
		{"source latest", func(storage string, src *typedtest.Source[Boom]) *typed.Pipeline {
			p := typed.NewPipeline("bad", typed.Storage(storage))
			p.StreamingTable("t", p.Read[Boom](panicky{Source: src, inLatest: true}))
			return p
		}, Boom{1}, "boom in Latest"},
		{"source read", func(storage string, src *typedtest.Source[Boom]) *typed.Pipeline {
			p := typed.NewPipeline("bad", typed.Storage(storage))
			p.StreamingTable("t", p.Read[Boom](panicky{Source: src, inRead: true}))
			return p
		}, Boom{1}, "boom in Read"},
		{"sink commit", func(storage string, src *typedtest.Source[Boom]) *typed.Pipeline {
			p := typed.NewPipeline("bad", typed.Storage(storage))
			p.StreamingTable("t", p.Read(src), typed.ExportTo[Boom](panicSink{}))
			return p
		}, Boom{1}, "boom in Sink.Commit"},
		{"row encoding", func(storage string, src *typedtest.Source[Boom]) *typed.Pipeline {
			p := typed.NewPipeline("bad", typed.Storage(storage))
			p.StreamingTable("t", p.Read(src))
			return p
		}, Boom{-1}, "boom in MarshalJSON"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ckpt := memURL("ckpt")
			src := typedtest.NewSource[Boom]("in")
			src.Insert(tt.row)
			var log orderLog
			good, goodSrc := chainPipeline("good", memURL("good"), &log)
			goodSrc.Insert(Item{SKU: "x", Qty: 1})

			e := New(testOpts(ckpt)...)
			e.Add(tt.build(memURL("bad"), src), Triggered())
			e.Add(good, Triggered())
			err := e.Run(t.Context())
			if err == nil || !strings.Contains(err.Error(), tt.want) || !strings.Contains(err.Error(), "panic") {
				t.Fatalf("err = %v, want a panic error with %q", err, tt.want)
			}
			if st := statusOf(t, e, "bad"); st.State != StateFailed || st.Retries != 0 {
				t.Errorf("bad: %+v, want failed without retries", st)
			}
			if st := statusOf(t, e, "good"); st.State != StateCompleted || st.LastEpoch != 1 {
				t.Errorf("good: %+v, want completed", st)
			}
			evs, err := ReadEvents(t.Context(), ckpt, "bad")
			if err != nil {
				t.Fatal(err)
			}
			if !slices.ContainsFunc(evs, func(ev Event) bool {
				return ev.Type == EventEpochFailed && strings.Contains(ev.Error, tt.want) && strings.Contains(ev.Error, "goroutine")
			}) {
				t.Errorf("no epoch_failed event with the panic and its stack in %+v", evs)
			}
		})
	}
}

// TestInferSpellings checks that a table source finds the pipeline that
// writes the table when the two spell the location differently.
func TestInferSpellings(t *testing.T) {
	dir := t.TempDir()
	cases := []struct{ name, writer, reader string }{
		{"bare path and file URL", dir + "/a", fileURL(dir + "/a/t")},
		{"file URL and bare path", fileURL(dir + "/b"), dir + "/b/t"},
		{"trailing slash", dir + "/c", dir + "/c/t/"},
		{"mem double slash", "mem://infer/d", "mem://infer//d/t"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			pa := typed.NewPipeline("writer", typed.Storage(c.writer))
			pa.StreamingTable("t", pa.Read(typedtest.NewSource[Item]("in")))
			pb := typed.NewPipeline("reader", typed.Storage(memURL("reader")))
			pb.MaterializedView("copy", pb.Read(table.Source[Item]("writer_t", c.reader)))
			e := New(testOpts(memURL("ckpt"))...)
			e.Add(pa, Triggered())
			e.Add(pb, Triggered())
			ups, err := planDAG(e.defs)
			if err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(ups["reader"], []string{"writer"}) {
				t.Errorf("reader upstreams %v, want [writer]", ups["reader"])
			}
		})
	}
}

// recordingSource records each Latest call in a shared log.
type recordingSource[T any] struct {
	*typedtest.Source[T]
	log *orderLog
}

func (s recordingSource[T]) Latest(ctx context.Context, from typed.Offset) (typed.Offset, error) {
	s.log.add("latest " + s.Name())
	return s.Source.Latest(ctx, from)
}

// recordingSink records each commit in a shared log.
type recordingSink[T comparable] struct {
	name string
	log  *orderLog
}

func (s recordingSink[T]) Name() string { return s.name }
func (s recordingSink[T]) Commit(_ context.Context, epoch uint64, _ zset.Batch[T]) error {
	s.log.add("commit " + s.name)
	return nil
}

type orderLog struct {
	mu  sync.Mutex
	evs []string
}

func (l *orderLog) add(s string) {
	l.mu.Lock()
	l.evs = append(l.evs, s)
	l.mu.Unlock()
}

// chainPipeline is a one-table pipeline that logs its source reads and
// table commits.
func chainPipeline(name, storage string, log *orderLog) (*typed.Pipeline, *typedtest.Source[Item]) {
	src := typedtest.NewSource[Item](name + "_in")
	p := typed.NewPipeline(name, typed.Storage(storage))
	p.StreamingTable("t", p.Read[Item](recordingSource[Item]{src, log}),
		typed.ExportTo[Item](recordingSink[Item]{name: name, log: log}))
	return p, src
}

// TestDependsOn checks that a Triggered pipeline runs after its upstreams,
// even with a slot limit, and that an upstream's failure skips it.
func TestDependsOn(t *testing.T) {
	ckpt := memURL("ckpt")
	var log orderLog
	a, srcA := chainPipeline("a", memURL("a"), &log)
	b, srcB := chainPipeline("b", memURL("b"), &log)
	c, srcC := chainPipeline("c", memURL("c"), &log)
	for _, s := range []*typedtest.Source[Item]{srcA, srcB, srcC} {
		s.Insert(Item{SKU: "x", Qty: 1})
	}
	e := New(testOpts(ckpt, MaxConcurrentPipelines(2))...)
	// Added downstream first, so that Add order does not explain the result.
	e.Add(c, Triggered(), DependsOn("b"))
	e.Add(b, Triggered(), DependsOn("a"))
	e.Add(a, Triggered())
	if err := e.Run(t.Context()); err != nil {
		t.Fatal(err)
	}
	last := func(s string) int { return slices.Index(log.evs, s) }
	if !(last("commit a") < last("latest b_in") && last("commit b") < last("latest c_in")) || last("commit c") < 0 {
		t.Errorf("order %v: want a before b before c", log.evs)
	}
	if got := statusOf(t, e, "c").Upstreams; !slices.Equal(got, []string{"b"}) {
		t.Errorf("c upstreams %v", got)
	}
}

// TestFailExpectation checks that a Fail expectation fails only its own
// pipeline, is not retried, and skips pipelines that depend on it.
func TestFailExpectation(t *testing.T) {
	ckpt := memURL("ckpt")
	strictSrc := typedtest.NewSource[Item]("in")
	strict := typed.NewPipeline("strict", typed.Storage(memURL("strict")))
	strict.StreamingTable("t", strict.Read(strictSrc),
		typed.Expect("qty_positive", func(i Item) bool { return i.Qty > 0 }, typed.Fail))
	strictSrc.Insert(Item{SKU: "ok", Qty: 1}, Item{SKU: "bad", Qty: -1})

	var log orderLog
	okP, okSrc := chainPipeline("fine", memURL("fine"), &log)
	okSrc.Insert(Item{SKU: "x", Qty: 1})
	after, afterSrc := chainPipeline("after", memURL("after"), &log)
	afterSrc.Insert(Item{SKU: "y", Qty: 1})

	e := New(testOpts(ckpt)...)
	e.Add(strict, Triggered())
	e.Add(okP, Triggered())
	e.Add(after, Triggered(), DependsOn("strict"))
	err := e.Run(t.Context())
	var ee *typed.ExpectationError
	if !errors.As(err, &ee) || ee.Expectation != "qty_positive" {
		t.Fatalf("err = %v, want an ExpectationError", err)
	}
	if !errors.Is(err, ErrUpstreamFailed) {
		t.Errorf("err = %v, want ErrUpstreamFailed for pipeline after", err)
	}
	if st := statusOf(t, e, "strict"); st.State != StateFailed || st.Retries != 0 || st.LastEpoch != 0 {
		t.Errorf("strict: %+v, want failed without retries", st)
	}
	if st := statusOf(t, e, "fine"); st.State != StateCompleted || st.LastEpoch != 1 {
		t.Errorf("fine: %+v, want completed", st)
	}
	if st := statusOf(t, e, "after"); st.State != StateFailed || slices.Contains(log.evs, "latest after_in") {
		t.Errorf("after: %+v (log %v), want failed without running", st, log.evs)
	}
}

// TestNotAppendOnlyIsNotRetried feeds a retraction to a streaming table.
func TestNotAppendOnlyIsNotRetried(t *testing.T) {
	src := typedtest.NewSource[Item]("in")
	p := typed.NewPipeline("p", typed.Storage(memURL("p")))
	p.StreamingTable("t", p.Read(src))
	src.Delete(Item{SKU: "x", Qty: 1})
	e := New(testOpts(memURL("ckpt"))...)
	e.Add(p, Triggered())
	err := e.Run(t.Context())
	if !errors.Is(err, typed.ErrNotAppendOnly) {
		t.Fatalf("err = %v, want ErrNotAppendOnly", err)
	}
	if st := statusOf(t, e, "p"); st.Retries != 0 {
		t.Errorf("retries = %d, want 0", st.Retries)
	}
}

// TestPlanErrors checks the checks that Run makes before it starts.
func TestPlanErrors(t *testing.T) {
	one := func(name, storage string) *typed.Pipeline {
		p := typed.NewPipeline(name, typed.Storage(storage))
		p.StreamingTable("t", p.Read(typedtest.NewSource[Item]("in")))
		return p
	}
	tests := []struct {
		name  string
		setup func(e *Engine)
		want  string
	}{
		{"cycle", func(e *Engine) {
			e.Add(one("a", memURL("a")), Triggered(), DependsOn("c"))
			e.Add(one("b", memURL("b")), Triggered(), DependsOn("a"))
			e.Add(one("c", memURL("c")), Triggered(), DependsOn("b"))
		}, "cycle: a -> b -> c -> a"},
		{"inferred cycle", func(e *Engine) {
			sa, sb := memURL("a"), memURL("b")
			pa := typed.NewPipeline("a", typed.Storage(sa))
			pa.MaterializedView("t", pa.Read(table.Source[Item]("b_t", loc(sb, "t"))))
			pb := typed.NewPipeline("b", typed.Storage(sb))
			pb.MaterializedView("t", pb.Read(table.Source[Item]("a_t", loc(sa, "t"))))
			e.Add(pa, Triggered())
			e.Add(pb, Triggered())
		}, "cycle"},
		{"self", func(e *Engine) { e.Add(one("a", memURL("a")), Triggered(), DependsOn("a")) }, "depends on itself"},
		{"unknown", func(e *Engine) { e.Add(one("a", memURL("a")), Triggered(), DependsOn("zz")) }, "zz, which was not added"},
		{"no location", func(e *Engine) { e.Add(one("a", ""), Triggered()) }, "table t has no location"},
		{"shared location", func(e *Engine) {
			s := memURL("x")
			e.Add(one("a", s), Triggered())
			e.Add(one("b", s+"/"), Triggered())
		}, "both stored at"},
		{"duplicate", func(e *Engine) {
			e.Add(one("a", memURL("a")), Triggered())
			e.Add(one("a", memURL("b")), Triggered())
		}, "added twice"},
		{"bad interval", func(e *Engine) { e.Add(one("a", memURL("a")), Continuous(0)) }, "interval must be positive"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ckpt := memURL("ckpt")
			e := New(testOpts(ckpt)...)
			tt.setup(e)
			err := e.Run(t.Context())
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("err = %v, want %q", err, tt.want)
			}
			// Nothing ran.
			b, oerr := storage.Open(t.Context(), ckpt)
			if oerr != nil {
				t.Fatal(oerr)
			}
			for info := range b.List(t.Context(), "") {
				t.Errorf("checkpoint written: %s", info.Key)
			}
		})
	}
	if err := New(Logger(quiet)).Run(t.Context()); err == nil || !strings.Contains(err.Error(), "Checkpoints") {
		t.Errorf("no checkpoints: err = %v", err)
	}
}

// TestKeepCheckpoints checks that old epochs are pruned.
func TestKeepCheckpoints(t *testing.T) {
	ckpt := memURL("ckpt")
	src := typedtest.NewSource[Item]("in")
	p := typed.NewPipeline("p", typed.Storage(memURL("p")))
	p.StreamingTable("t", p.Read(src))
	e := New(testOpts(ckpt, KeepCheckpoints(2))...)
	e.Add(p, Triggered())
	for i := range int64(5) {
		src.Insert(Item{SKU: "x", Qty: i})
		if err := e.Run(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	b, err := storage.Open(t.Context(), ckpt+"/p")
	if err != nil {
		t.Fatal(err)
	}
	// The state of a kept epoch rides in its commit record, so state/
	// holds only the node files of the kept epochs.
	for _, dir := range []string{commitsDir, offsetsDir} {
		var keys []string
		for info, err := range b.List(t.Context(), dir) {
			if err != nil {
				t.Fatal(err)
			}
			keys = append(keys, strings.TrimPrefix(info.Key, dir))
		}
		if len(keys) != 2 || !strings.HasPrefix(keys[0], "00000000000000000004") || !strings.HasPrefix(keys[1], "00000000000000000005") {
			t.Errorf("%s: %v, want epochs 4 and 5", dir, keys)
		}
	}
	for _, epoch := range []uint64{4, 5} {
		if manifest, found, err := (checkpoints{b}).readManifest(t.Context(), epoch); !found || err != nil || manifest.Epoch != epoch {
			t.Errorf("manifest of epoch %d: %v %v", epoch, found, err)
		}
	}
	for info, err := range b.List(t.Context(), nodesDir) {
		if err != nil {
			t.Fatal(err)
		}
		if epoch, found := parseNodeKey(info.Key); found && epoch < 4 {
			t.Errorf("node file %s is older than the kept epochs", info.Key)
		}
	}
	// A restart still works from the kept checkpoints.
	src.Insert(Item{SKU: "y", Qty: 9})
	e = New(testOpts(ckpt, KeepCheckpoints(2))...)
	e.Add(p, Triggered())
	if err := e.Run(t.Context()); err != nil {
		t.Fatal(err)
	}
	if st := statusOf(t, e, "p"); st.LastEpoch != 6 {
		t.Errorf("last epoch %d, want 6", st.LastEpoch)
	}
}

// TestTableAheadOfCheckpoints checks that deleting the checkpoints by hand
// (without FullRefresh) is detected instead of silently skipping epochs.
func TestTableAheadOfCheckpoints(t *testing.T) {
	ckpt := memURL("ckpt")
	src := typedtest.NewSource[Item]("in")
	p := typed.NewPipeline("p", typed.Storage(memURL("p")))
	p.StreamingTable("t", p.Read(src))
	src.Insert(Item{SKU: "x", Qty: 1})
	e := New(testOpts(ckpt)...)
	e.Add(p, Triggered())
	if err := e.Run(t.Context()); err != nil {
		t.Fatal(err)
	}
	b, err := storage.Open(t.Context(), ckpt+"/p")
	if err != nil {
		t.Fatal(err)
	}
	if err := (checkpoints{b}).clear(t.Context()); err != nil {
		t.Fatal(err)
	}
	e = New(testOpts(ckpt)...)
	e.Add(p, Triggered())
	if err := e.Run(t.Context()); err == nil || !strings.Contains(err.Error(), "FullRefresh") {
		t.Fatalf("err = %v, want a hint to use FullRefresh", err)
	}
}

// fileURL returns the file:// URL of the local path p, such as
// file:///tmp/x on Unix and file:///C:/x on Windows.
func fileURL(p string) string {
	p = filepath.ToSlash(p)
	if !strings.HasPrefix(p, "/") {
		p = "/" + p // Windows: C:/x
	}
	return (&url.URL{Scheme: "file", Path: p}).String()
}

// TestRunIDsIncrease: run ids name the event files, so runs that start
// within one clock tick must still get distinct ids, in start order.
func TestRunIDsIncrease(t *testing.T) {
	prev := newRunID()
	for range 1000 {
		id := newRunID()
		if id <= prev {
			t.Fatalf("run id %s after %s", id, prev)
		}
		prev = id
	}
}
