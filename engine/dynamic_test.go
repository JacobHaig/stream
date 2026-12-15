package engine

import (
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	dyn "github.com/uhstray-io/stream"
	"github.com/uhstray-io/stream/internal/dataflow"
	"github.com/uhstray-io/stream/plan"
	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/storage"
	"github.com/uhstray-io/stream/table"
	"github.com/uhstray-io/stream/zset"
)

// lake is a test setup for dynamic pipelines: a landing folder of JSON
// files, table storage and checkpoints.
type lake struct {
	t                      *testing.T
	landing, storage, ckpt string
	files                  int
	// scratch is the local directory a spine-backed pipeline keeps its
	// operator state in, empty for the in-memory default.
	scratch string
}

func newLake(t *testing.T) *lake {
	return &lake{t: t, landing: memURL("landing"), storage: memURL("lake"), ckpt: memURL("ckpt")}
}

// drop writes one JSON Lines file to the landing folder.
func (l *lake) drop(lines ...string) {
	l.t.Helper()
	b, err := storage.Open(l.t.Context(), l.landing)
	if err != nil {
		l.t.Fatal(err)
	}
	l.files++
	key := fmt.Sprintf("day-%03d.json", l.files)
	if err := b.Put(l.t.Context(), key, strings.NewReader(strings.Join(lines, "\n")+"\n")); err != nil {
		l.t.Fatal(err)
	}
}

// remove deletes a landing file.
func (l *lake) remove(n int) {
	l.t.Helper()
	b, err := storage.Open(l.t.Context(), l.landing)
	if err != nil {
		l.t.Fatal(err)
	}
	if err := b.Delete(l.t.Context(), fmt.Sprintf("day-%03d.json", n)); err != nil {
		l.t.Fatal(err)
	}
}

// run runs one Triggered pass of p with a fresh engine (a new process).
func (l *lake) run(p Pipeline, opts ...Option) (*Engine, error) {
	e := New(testOpts(l.ckpt, opts...)...)
	if err := e.Add(p, Triggered()); err != nil {
		l.t.Fatal(err)
	}
	return e, e.Run(l.t.Context())
}

func (l *lake) mustRun(p Pipeline, opts ...Option) *Engine {
	l.t.Helper()
	e, err := l.run(p, opts...)
	if err != nil {
		l.t.Fatal(err)
	}
	return e
}

// rows reads a dynamic table as "col=value ..." strings with counts.
func (l *lake) rows(name string) (map[string]int64, *row.Schema) {
	l.t.Helper()
	return readRows(l.t, plan.TableLocation(l.storage, name))
}

func readRows(t *testing.T, loc string) (map[string]int64, *row.Schema) {
	t.Helper()
	sch, b, err := table.RowSnapshot(t.Context(), loc)
	if err != nil {
		t.Fatalf("snapshot %s: %v", loc, err)
	}
	out := map[string]int64{}
	for _, c := range b {
		out[render(sch, c.Row)] += c.Weight
	}
	return out, sch
}

// render shows a row with its column names; nulls are left out, so a row
// read before and after a column was appended renders the same.
func render(sch *row.Schema, r row.Row) string {
	var parts []string
	for i := range sch.Len() {
		v := r.Get(i)
		if v.Kind() == row.KindNull {
			continue
		}
		parts = append(parts, fmt.Sprintf("%s=%v:%s", sch.Column(i).Name, v, v.Kind()))
	}
	return strings.Join(parts, " ")
}

// committedRows returns, for the last committed epoch of a pipeline, the
// rows written per table, and the commit event.
func lastCommit(t *testing.T, ckpt, pipeline string) Event {
	t.Helper()
	evs, err := ReadEvents(t.Context(), ckpt, pipeline)
	if err != nil {
		t.Fatal(err)
	}
	for i := len(evs) - 1; i >= 0; i-- {
		if evs[i].Type == EventEpochCommitted {
			return evs[i]
		}
	}
	t.Fatal("no committed epoch")
	return Event{}
}

func tableRows(ev Event) map[string]int {
	m := map[string]int{}
	for _, te := range ev.Tables {
		m[te.Name] = te.Rows
	}
	return m
}

func decisions(t *testing.T, e *Engine, pipeline string) map[string]Decision {
	t.Helper()
	m := map[string]Decision{}
	for _, ts := range statusOf(t, e, pipeline).Tables {
		m[ts.Name] = ts.Decision
	}
	return m
}

// medallion is the user's scenario: bronze reads JSON files; silver_all is
// SELECT * of bronze; silver_cols selects explicit columns (edit adds a
// filter); gold sums amounts per user from silver_cols.
func medallion(l *lake, edit string) *dyn.Pipeline {
	p := dyn.NewPipeline("shop", dyn.Storage(l.storage))
	p.StreamingTable("bronze", p.ReadFiles("raw", l.landing, dyn.JSON))
	p.StreamingTable("silver_all", p.ReadTable("bronze").Select("*"))
	cols := p.ReadTable("bronze").Select("id", "user", "amount")
	if edit != "" {
		cols = cols.Where(edit)
	}
	p.StreamingTable("silver_cols", cols)
	p.MaterializedView("gold", p.ReadTable("silver_cols").GroupBy("user").Agg(dyn.Sum("amount").As("total")))
	return p
}

// fromScratch runs p's definition over the same landing files in a new
// lake and returns its tables, for comparison.
func fromScratch(t *testing.T, l *lake, def func(*lake) *dyn.Pipeline, tables ...string) map[string]map[string]int64 {
	t.Helper()
	ref := &lake{t: t, landing: l.landing, storage: memURL("ref"), ckpt: memURL("refckpt")}
	ref.mustRun(def(ref))
	out := map[string]map[string]int64{}
	for _, name := range tables {
		out[name], _ = ref.rows(name)
	}
	return out
}

func TestDynamicMedallionScenario(t *testing.T) {
	l := newLake(t)
	// Day 1.
	l.drop(`{"id":1,"user":"a","amount":10}`, `{"id":2,"user":"b","amount":3}`, `{"id":3,"user":"a","amount":4}`)
	e := l.mustRun(medallion(l, ""))
	for name, d := range decisions(t, e, "shop") {
		if d != DecisionNew {
			t.Errorf("day 1: %s decision %s, want new", name, d)
		}
	}
	gold, _ := l.rows("gold")
	if want := map[string]int64{"user=a:string total=14:int": 1, "user=b:string total=3:int": 1}; !maps.Equal(gold, want) {
		t.Fatalf("day 1 gold %v, want %v", gold, want)
	}

	// Day 2: a new field, seq.
	l.drop(`{"id":4,"user":"a","amount":5,"seq":7}`)
	e = l.mustRun(medallion(l, ""))
	// The column arrives while the files are read: bronze and silver_all
	// (SELECT *) start unchanged and change to schema_grew, in the Status
	// and in the epoch's events. Nothing is recomputed.
	for _, ts := range statusOf(t, e, "shop").Tables {
		want, reason := DecisionUnchanged, "same definition and schema"
		if ts.Name == "bronze" || ts.Name == "silver_all" {
			want, reason = DecisionSchemaGrew, "column seq added upstream"
		}
		if ts.Decision != want || ts.Reason != reason {
			t.Errorf("day 2: %s decision %s (%s), want %s (%s)", ts.Name, ts.Decision, ts.Reason, want, reason)
		}
	}
	ev := lastCommit(t, l.ckpt, "shop")
	grew := map[string]bool{}
	evs0, err := ReadEvents(t.Context(), l.ckpt, "shop")
	if err != nil {
		t.Fatal(err)
	}
	for _, x := range evs0 {
		if x.Type == EventTableDecision && x.Epoch == ev.Epoch && x.Decision == DecisionSchemaGrew {
			grew[x.Table] = true
		}
	}
	if !grew["bronze"] || !grew["silver_all"] || len(grew) != 2 {
		t.Errorf("day 2: schema_grew events in epoch %d for %v, want bronze and silver_all", ev.Epoch, grew)
	}
	for _, te := range ev.Tables {
		if te.Recomputed {
			t.Errorf("day 2: %s recomputed", te.Name)
		}
	}
	if got := tableRows(ev); got["silver_all"] != 1 || got["silver_cols"] != 1 || got["bronze"] != 1 {
		t.Errorf("day 2 rows written %v: want one new row per table and no rewrite", got)
	}
	_, sAll := l.rows("silver_all")
	_, sCols := l.rows("silver_cols")
	if _, ok := sAll.Index("seq"); !ok {
		t.Errorf("silver_all schema %s lacks seq", sAll)
	}
	if _, ok := sCols.Index("seq"); ok {
		t.Errorf("silver_cols schema %s has seq", sCols)
	}
	all, _ := l.rows("silver_all")
	if all["id=4:int user=a:string amount=5:int seq=7:int"] != 1 || all["id=1:int user=a:string amount=10:int"] != 1 {
		t.Errorf("silver_all rows %v", all)
	}
	evs, err := ReadEvents(t.Context(), l.ckpt, "shop")
	if err != nil {
		t.Fatal(err)
	}
	var srcEvents []string
	for _, ev := range evs {
		if ev.Type == EventSchemaChanged && ev.Source == "raw" {
			srcEvents = append(srcEvents, ev.Message)
		}
	}
	if len(srcEvents) != 2 || srcEvents[0] != "initial schema" || !strings.Contains(srcEvents[1], "seq") {
		t.Errorf("source schema events %q, want initial schema then seq added", srcEvents)
	}

	// Day 3: silver_cols' query is edited. It is recomputed by difference,
	// and gold follows from that difference.
	e = l.mustRun(medallion(l, "amount > 3"))
	ds := decisions(t, e, "shop")
	if ds["silver_cols"] != DecisionRecompute || ds["gold"] != DecisionRecompute || ds["bronze"] != DecisionUnchanged || ds["silver_all"] != DecisionUnchanged {
		t.Errorf("day 3 decisions %v", ds)
	}
	ev = lastCommit(t, l.ckpt, "shop")
	if ev.Cause != CauseRecompute {
		t.Errorf("day 3 commit cause %q, want recompute", ev.Cause)
	}
	// silver_cols loses id 2 (amount 3); gold: b disappears (-1), a is
	// unchanged (10+4+5 all > 3).
	if got := tableRows(ev); got["silver_cols"] != 1 || got["gold"] != 1 || got["bronze"] != 0 || got["silver_all"] != 0 {
		t.Errorf("day 3 rows written %v: want only the difference (silver_cols 1, gold 1)", got)
	}
	ref := fromScratch(t, l, func(r *lake) *dyn.Pipeline { return medallion(r, "amount > 3") }, "bronze", "silver_all", "silver_cols", "gold")
	for name, want := range ref {
		got, _ := l.rows(name)
		if !maps.Equal(got, want) {
			t.Errorf("after recompute %s = %v, want (from scratch) %v", name, got, want)
		}
	}

	// Day 4: new data flows incrementally under the new definition.
	l.drop(`{"id":5,"user":"b","amount":9,"seq":8}`, `{"id":6,"user":"c","amount":1}`)
	l.mustRun(medallion(l, "amount > 3"))
	ref = fromScratch(t, l, func(r *lake) *dyn.Pipeline { return medallion(r, "amount > 3") }, "silver_cols", "gold")
	for name, want := range ref {
		got, _ := l.rows(name)
		if !maps.Equal(got, want) {
			t.Errorf("day 4 %s = %v, want %v", name, got, want)
		}
	}
	if ev := lastCommit(t, l.ckpt, "shop"); ev.Cause != "" {
		t.Errorf("day 4 cause %q, want a normal epoch", ev.Cause)
	}
}

// tiers is a two-table pipeline without state: bronze reads the landing
// files and silver selects id and amount from it, filtered by where.
func tiers(l *lake, where string, opts ...dyn.TableOption) *dyn.Pipeline {
	p := dyn.NewPipeline("tiers", dyn.Storage(l.storage))
	p.StreamingTable("bronze", p.ReadFiles("raw", l.landing, dyn.JSON))
	silver := p.ReadTable("bronze").Select("id", "amount")
	if where != "" {
		silver = silver.Where(where)
	}
	p.StreamingTable("silver", silver, opts...)
	return p
}

func tiersAt(where string) func(*lake) *dyn.Pipeline {
	return func(l *lake) *dyn.Pipeline { return tiers(l, where) }
}

// sameAs checks that the tables of l equal a from-scratch run of def.
func sameAs(t *testing.T, l *lake, def func(*lake) *dyn.Pipeline, tables ...string) {
	t.Helper()
	for name, want := range fromScratch(t, l, def, tables...) {
		if got, _ := l.rows(name); !maps.Equal(got, want) {
			t.Errorf("%s = %v, want (from scratch) %v", name, got, want)
		}
	}
}

// TestDynamicWidening: a file brings a float where the column held ints.
// The tables are recomputed so that the old ints become floats, and only
// the rows whose values changed kind are rewritten.
func TestDynamicWidening(t *testing.T) {
	l := newLake(t)
	l.drop(`{"id":1,"amount":10}`, `{"id":2,"amount":3}`)
	l.mustRun(tiers(l, ""))
	l.drop(`{"id":3,"amount":2.5}`)
	e := l.mustRun(tiers(l, ""))
	for name, d := range decisions(t, e, "tiers") {
		if d != DecisionRecompute {
			t.Errorf("%s decision %s, want recompute", name, d)
		}
	}

	for _, name := range []string{"bronze", "silver"} {
		got, sch := l.rows(name)
		i, ok := sch.Index("amount")
		if !ok || sch.Column(i).Kind != row.KindFloat {
			t.Errorf("%s schema %s: want amount float", name, sch)
		}
		for r := range got {
			for part := range strings.FieldsSeq(r) {
				if strings.HasPrefix(part, "amount=") && !strings.HasSuffix(part, ":float") {
					t.Errorf("%s row %q: amount is not a float", name, r)
				}
			}
		}
	}
	sameAs(t, l, tiersAt(""), "bronze", "silver")
	ev := lastCommit(t, l.ckpt, "tiers")
	if ev.Cause != CauseRecompute {
		t.Errorf("cause %q, want recompute", ev.Cause)
	}
	// Two old rows are replaced (-1 +1 each) and one row is new.
	if got := tableRows(ev); got["bronze"] != 5 || got["silver"] != 5 {
		t.Errorf("rows written %v, want 5 per table", got)
	}
	if !hasEvent(t, l.ckpt, "tiers", func(ev Event) bool {
		return ev.Type == EventSchemaChanged && ev.Table == "bronze" && strings.Contains(ev.Message, "amount")
	}) {
		t.Error("no schema event for the widened bronze.amount")
	}
}

func hasEvent(t *testing.T, ckpt, pipeline string, match func(Event) bool) bool {
	t.Helper()
	evs, err := ReadEvents(t.Context(), ckpt, pipeline)
	if err != nil {
		t.Fatal(err)
	}
	return slices.ContainsFunc(evs, match)
}

// TestDynamicBreakingChange: an edit that drops a column of a stored table
// fails the pipeline until a full refresh, and writes nothing.
func TestDynamicBreakingChange(t *testing.T) {
	l := newLake(t)
	l.drop(`{"id":1,"amount":10}`)
	l.mustRun(tiers(l, ""))
	before, _ := l.rows("silver")

	p := dyn.NewPipeline("tiers", dyn.Storage(l.storage))
	p.StreamingTable("bronze", p.ReadFiles("raw", l.landing, dyn.JSON))
	p.StreamingTable("silver", p.ReadTable("bronze").Select("id"))
	e, err := l.run(p)
	if err == nil || !strings.Contains(err.Error(), "full refresh needed") || !strings.Contains(err.Error(), "amount") {
		t.Fatalf("run error %v, want full refresh needed naming amount", err)
	}
	if d := decisions(t, e, "tiers")["silver"]; d != DecisionBreaking {
		t.Errorf("silver decision %s, want breaking", d)
	}
	if after, _ := l.rows("silver"); !maps.Equal(after, before) {
		t.Errorf("silver changed: %v, was %v", after, before)
	}

	// A full refresh applies the change.
	e = New(testOpts(l.ckpt)...)
	if err := e.Add(p, Triggered(), FullRefresh()); err != nil {
		t.Fatal(err)
	}
	if err := e.Run(t.Context()); err != nil {
		t.Fatal(err)
	}
	if got, _ := l.rows("silver"); !maps.Equal(got, map[string]int64{"id=1:int": 1}) {
		t.Errorf("silver after full refresh %v", got)
	}
}

// TestDynamicNewDataOnly: a source whose history is gone cannot be
// replayed. Editing a table that reads the stored bronze table still works:
// it is recomputed from bronze's stored rows, not from the files. Editing
// bronze itself needs the files, so the recompute fails with an error that
// names the way out; refresh_policy = 'new_data_only' applies the new
// definitions to new data.
func TestDynamicNewDataOnly(t *testing.T) {
	def := func(l *lake, bronzeWhere, silverWhere string, opts ...dyn.TableOption) *dyn.Pipeline {
		p := dyn.NewPipeline("tiers", dyn.Storage(l.storage))
		bronze := p.ReadFiles("raw", l.landing, dyn.JSON)
		if bronzeWhere != "" {
			bronze = bronze.Where(bronzeWhere)
		}
		p.StreamingTable("bronze", bronze, opts...)
		p.StreamingTable("silver", p.ReadTable("bronze").Select("id", "amount").Where(silverWhere), opts...)
		return p
	}
	l := newLake(t)
	l.drop(`{"id":1,"amount":10}`, `{"id":2,"amount":3}`)
	l.mustRun(def(l, "", "amount > 0"))
	l.remove(1)
	l.drop(`{"id":3,"amount":1}`, `{"id":4,"amount":8}`)

	l.mustRun(def(l, "", "amount > 3"))
	want := map[string]int64{"id=1:int amount=10:int": 1, "id=4:int amount=8:int": 1}
	if got, _ := l.rows("silver"); !maps.Equal(got, want) {
		t.Errorf("silver after its edit %v, want %v", got, want)
	}

	_, err := l.run(def(l, "amount > 1", "amount > 3"))
	if err == nil || !strings.Contains(err.Error(), "new_data_only") || !strings.Contains(err.Error(), "full refresh") {
		t.Fatalf("run error %v, want one that offers new_data_only and full refresh", err)
	}
	if !errors.Is(err, storage.ErrNotExist) {
		t.Errorf("error %v does not wrap storage.ErrNotExist", err)
	}

	l.drop(`{"id":5,"amount":0}`, `{"id":6,"amount":7}`)
	policy := dyn.Property(RefreshPolicy, PolicyNewDataOnly)
	e := l.mustRun(def(l, "amount > 1", "amount > 3", policy))
	for name, d := range decisions(t, e, "tiers") {
		if d != DecisionNewDataOnly {
			t.Errorf("%s decision %s, want new_data_only", name, d)
		}
	}
	// Old rows stay as they were; new rows follow the new filters.
	want["id=6:int amount=7:int"] = 1
	if got, _ := l.rows("silver"); !maps.Equal(got, want) {
		t.Errorf("silver %v, want %v", got, want)
	}

	// The next run sees the definitions as stored.
	l.drop(`{"id":7,"amount":9}`)
	e = l.mustRun(def(l, "amount > 1", "amount > 3", policy))
	if d := decisions(t, e, "tiers")["bronze"]; d != DecisionUnchanged {
		t.Errorf("next run: bronze decision %s, want unchanged", d)
	}
}

// TestDynamicRecomputeCrash crashes the recompute epoch at each step and
// restarts: the tables end up equal to a from-scratch run, with only the
// difference written once.
func TestDynamicRecomputeCrash(t *testing.T) {
	for _, point := range []hookPoint{hookAfterOffsets, hookAfterExec, hookAfterTables, hookAfterNodes, hookAfterState} {
		t.Run(string(point), func(t *testing.T) {
			l := newLake(t)
			l.drop(`{"id":1,"amount":10}`, `{"id":2,"amount":3}`, `{"id":3,"amount":4}`)
			l.mustRun(tiers(l, ""))
			l.drop(`{"id":4,"amount":1}`)

			crash := withHook(func(_ string, p hookPoint, epoch uint64) error {
				if p == point && epoch == 2 {
					return permanent(errCrash)
				}
				return nil
			})
			if _, err := l.run(tiers(l, "amount > 3"), crash); !errors.Is(err, errCrash) {
				t.Fatalf("crash run: %v", err)
			}
			l.mustRun(tiers(l, "amount > 3"))
			sameAs(t, l, tiersAt("amount > 3"), "bronze", "silver")

			ev := lastCommit(t, l.ckpt, "tiers")
			if ev.Epoch != 2 || ev.Cause != CauseRecompute {
				t.Errorf("last commit epoch %d cause %q, want 2 recompute", ev.Epoch, ev.Cause)
			}
			// silver: id 2 leaves; bronze is kept and gets its one new
			// row, as in a normal epoch (a replay skips its commit). After
			// the tables committed, silver's difference is already stored.
			want := 1
			if point == hookAfterTables || point == hookAfterNodes || point == hookAfterState {
				want = 0
			}
			if got := tableRows(ev); got["silver"] != want || got["bronze"] != 1 {
				t.Errorf("rows written %v, want silver %d, bronze 1", got, want)
			}
		})
	}
}

// serve runs e in the background as a server does, and returns a stop
// function that cancels it and checks that it stopped cleanly. Use inside
// synctest.
func serve(t *testing.T, e *Engine) (stop func()) {
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- e.Run(ctx) }()
	return func() {
		t.Helper()
		cancel()
		if err := <-done; err != nil {
			t.Fatalf("Run after cancel: %v", err)
		}
	}
}

// settle lets a Continuous engine poll a few times.
func settle() {
	time.Sleep(3 * time.Second)
	synctest.Wait()
}

func countEvents(t *testing.T, ckpt, pipeline string, match func(Event) bool) int {
	t.Helper()
	evs, err := ReadEvents(t.Context(), ckpt, pipeline)
	if err != nil {
		t.Fatal(err)
	}
	n := 0
	for _, ev := range evs {
		if match(ev) {
			n++
		}
	}
	return n
}

// TestDynamicStartsBeforeData: a server starts on an empty landing folder.
// The pipeline waits for its columns, then starts as files arrive; its
// first epoch is a first run, not a recompute.
func TestDynamicStartsBeforeData(t *testing.T) {
	t.Run("triggered", func(t *testing.T) {
		l := newLake(t)
		e := l.mustRun(tiers(l, ""))
		st := statusOf(t, e, "tiers")
		if st.State != StateWaiting || !strings.Contains(st.Waiting, "raw") || !strings.Contains(st.Waiting, "column id") {
			t.Errorf("status %s %q, want waiting for raw and column id", st.State, st.Waiting)
		}
	})
	synctest.Test(t, func(t *testing.T) {
		l := newLake(t)
		e := New(testOpts(l.ckpt)...)
		if err := e.Add(tiers(l, ""), Continuous(time.Second)); err != nil {
			t.Fatal(err)
		}
		stop := serve(t, e)
		settle()
		st := statusOf(t, e, "tiers")
		if st.State != StateWaiting || !strings.Contains(st.Waiting, "waiting for column id from source raw") {
			t.Errorf("before data: status %s %q", st.State, st.Waiting)
		}

		l.drop(`{"id":1,"amount":10}`, `{"id":2,"amount":3}`)
		settle()
		st = statusOf(t, e, "tiers")
		if st.Waiting != "" || st.State != StateIdle || st.LastEpoch == 0 {
			t.Errorf("after data: status %s %q epoch %d", st.State, st.Waiting, st.LastEpoch)
		}
		for name, d := range decisions(t, e, "tiers") {
			if d != DecisionNew {
				t.Errorf("%s decision %s, want new", name, d)
			}
		}
		l.drop(`{"id":3,"amount":4}`)
		settle()
		stop()
		sameAs(t, l, tiersAt(""), "bronze", "silver")
		if n := countEvents(t, l.ckpt, "tiers", func(ev Event) bool { return ev.Cause == CauseRecompute }); n != 0 {
			t.Errorf("%d recompute events, want none", n)
		}
		if n := countEvents(t, l.ckpt, "tiers", func(ev Event) bool { return ev.Type == EventWaiting }); n != 2 {
			t.Errorf("%d waiting events, want 2 (waiting, then ready)", n)
		}
	})
}

// TestDynamicDownstreamBeforeUpstream: a pipeline that reads another
// pipeline's table compiles against the schema the upstream compiled,
// before the upstream commits anything, and then follows it.
func TestDynamicDownstreamBeforeUpstream(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l := newLake(t)
		l.drop(`{"id":1,"amount":10}`)
		up := dyn.NewPipeline("up", dyn.Storage(l.storage))
		up.StreamingTable("bronze", up.ReadFiles("raw", l.landing, dyn.JSON))
		downStorage := memURL("down")
		down := dyn.NewPipeline("down", dyn.Storage(downStorage))
		down.MaterializedView("silver", down.ReadTable(plan.TableLocation(l.storage, "bronze")).Select("id"))

		// The upstream's first epoch is held until release.
		release := make(chan struct{})
		hold := withHook(func(p string, point hookPoint, _ uint64) error {
			if p == "up" && point == hookAfterOffsets {
				<-release
			}
			return nil
		})
		e := New(testOpts(l.ckpt, hold)...)
		if err := e.Add(down, Continuous(time.Second)); err != nil {
			t.Fatal(err)
		}
		if err := e.Add(up, Continuous(time.Second)); err != nil {
			t.Fatal(err)
		}
		stop := serve(t, e)
		settle()
		st := statusOf(t, e, "down")
		if st.Waiting != "" || st.State != StateIdle {
			t.Errorf("down before the upstream commits: %s %q, want idle (compiled from the upstream's schema)", st.State, st.Waiting)
		}
		close(release)
		settle()
		l.drop(`{"id":2,"amount":3}`)
		settle()
		stop()
		got, _ := readRows(t, plan.TableLocation(downStorage, "silver"))
		if want := map[string]int64{"id=1:int": 1, "id=2:int": 1}; !maps.Equal(got, want) {
			t.Errorf("silver %v, want %v", got, want)
		}
	})
}

// TestDynamicTypoWaits: a column that does not exist in a source that has
// data. A Continuous pipeline waits and says which name was probably
// meant; a Triggered run fails with the same suggestion.
func TestDynamicTypoWaits(t *testing.T) {
	typo := func(l *lake) *dyn.Pipeline {
		p := dyn.NewPipeline("typo", dyn.Storage(l.storage))
		p.StreamingTable("views", p.ReadFiles("page_view_files", l.landing, dyn.JSON).Select("usr_id"))
		return p
	}
	synctest.Test(t, func(t *testing.T) {
		l := newLake(t)
		l.drop(`{"user_id":1,"page":"home"}`)
		e := New(testOpts(l.ckpt)...)
		if err := e.Add(typo(l), Continuous(time.Second)); err != nil {
			t.Fatal(err)
		}
		stop := serve(t, e)
		settle()
		l.drop(`{"user_id":2,"page":"about"}`)
		settle()
		st := statusOf(t, e, "typo")
		stop()
		if st.State != StateWaiting || !strings.Contains(st.Waiting, "waiting: unknown column usr_id") || !strings.Contains(st.Waiting, "did you mean user_id") {
			t.Errorf("status %s %q, want waiting with a suggestion", st.State, st.Waiting)
		}
		if n := countEvents(t, l.ckpt, "typo", func(ev Event) bool {
			return ev.Type == EventWaiting && strings.Contains(ev.Message, "did you mean user_id")
		}); n != 1 {
			t.Errorf("%d waiting events with the suggestion, want 1", n)
		}
	})
	t.Run("triggered", func(t *testing.T) {
		l := newLake(t)
		l.drop(`{"user_id":1,"page":"home"}`)
		e, err := l.run(typo(l))
		if err == nil || !strings.Contains(err.Error(), "did you mean user_id") {
			t.Fatalf("run error %v, want one with the suggestion", err)
		}
		if st := statusOf(t, e, "typo"); st.State != StateFailed {
			t.Errorf("state %s, want failed", st.State)
		}
	})
}

// sampleSource is a source that cannot tell its schema at an offset: its
// Schema is the schema of its first batch (a sample), so a widening is
// found only at run time, by the dataflow (ErrSchemaChanged).
type sampleSource struct {
	batches []dataflow.RowBatch
}

func (s *sampleSource) Name() string { return "sample" }
func (s *sampleSource) Schema(context.Context) (*row.Schema, error) {
	return s.batches[0].Schema, nil
}
func (s *sampleSource) Latest(_ context.Context, from []byte) ([]byte, error) {
	return []byte(strconv.Itoa(len(s.batches))), nil
}
func (s *sampleSource) Read(_ context.Context, from, to []byte) (plan.Batch, error) {
	lo, _ := strconv.Atoi(string(from))
	hi, _ := strconv.Atoi(string(to))
	out := dataflow.RowBatch{Schema: s.batches[hi-1].Schema}
	for _, b := range s.batches[lo:hi] {
		for _, c := range b.Rows {
			vals := make([]row.Value, out.Schema.Len())
			for i := range vals {
				vals[i] = c.Row.Get(i)
				if vals[i].Kind() == row.KindInt && out.Schema.Column(i).Kind == row.KindFloat {
					vals[i] = row.Float(float64(vals[i].Int()))
				}
			}
			out.Rows = append(out.Rows, zset.Change[row.Row]{Row: row.Make(vals...), Weight: c.Weight})
		}
	}
	return out, nil
}

// TestDynamicSchemaChangedAtRunTime: a widening that only the dataflow
// sees is compiled again and recomputed, as if it had been found at plan
// time.
func TestDynamicSchemaChangedAtRunTime(t *testing.T) {
	l := newLake(t)
	ints := row.MustSchema(row.Column{ID: 1, Name: "id", Kind: row.KindInt}, row.Column{ID: 2, Name: "amount", Kind: row.KindInt})
	floats := row.MustSchema(row.Column{ID: 1, Name: "id", Kind: row.KindInt}, row.Column{ID: 2, Name: "amount", Kind: row.KindFloat})
	src := &sampleSource{batches: []dataflow.RowBatch{{Schema: ints, Rows: zset.Batch[row.Row]{
		{Row: row.Make(row.Int(1), row.Int(10)), Weight: 1},
	}}}}
	def := func(l *lake) *dyn.Pipeline {
		p := dyn.NewPipeline("sample", dyn.Storage(l.storage))
		p.StreamingTable("bronze", p.FromSource(src))
		return p
	}
	l.mustRun(def(l))
	src.batches = append(src.batches, dataflow.RowBatch{Schema: floats, Rows: zset.Batch[row.Row]{
		{Row: row.Make(row.Int(2), row.Float(2.5)), Weight: 1},
	}})
	e := l.mustRun(def(l))
	if d := decisions(t, e, "sample")["bronze"]; d != DecisionRecompute {
		t.Errorf("bronze decision %s, want recompute", d)
	}
	got, sch := l.rows("bronze")
	want := map[string]int64{"id=1:int amount=10.0:float": 1, "id=2:int amount=2.5:float": 1}
	if !maps.Equal(got, want) {
		t.Errorf("bronze %v (schema %s), want %v", got, sch, want)
	}
	if ev := lastCommit(t, l.ckpt, "sample"); ev.Cause != CauseRecompute {
		t.Errorf("cause %q, want recompute", ev.Cause)
	}
	if !hasEvent(t, l.ckpt, "sample", func(ev Event) bool {
		return ev.Type == EventSchemaChanged && strings.Contains(ev.Message, "at run time")
	}) {
		t.Error("no event for the schema change found at run time")
	}
	// A new process starts from the sample again, and follows.
	src.batches = append(src.batches, dataflow.RowBatch{Schema: floats, Rows: zset.Batch[row.Row]{
		{Row: row.Make(row.Int(3), row.Float(1)), Weight: 1},
	}})
	l.mustRun(def(l))
	if got, _ := l.rows("bronze"); got["id=3:int amount=1.0:float"] != 1 || len(got) != 3 {
		t.Errorf("bronze after a restart %v", got)
	}
}

// TestDynamicRecomputeLookupJoin pins what a recompute does to a table
// with a lookup join: it joins every order with the users as they are now,
// as a full refresh would. An order that found no user when it arrived
// gains its row; the decision says so.
func TestDynamicRecomputeLookupJoin(t *testing.T) {
	l := newLake(t)
	users := memURL("users")
	def := func(where string) func(*lake) *dyn.Pipeline {
		return func(l *lake) *dyn.Pipeline {
			p := dyn.NewPipeline("shop", dyn.Storage(l.storage))
			p.StreamingTable("orders", p.ReadFiles("order_files", l.landing, dyn.JSON))
			p.StreamingTable("users", p.ReadFiles("user_files", users, dyn.JSON))
			j := p.ReadTable("orders").Join(p.ReadTable("users"), "user_id = id", dyn.Lookup).Select("oid", "name")
			if where != "" {
				j = j.Where(where)
			}
			p.StreamingTable("enriched", j)
			return p
		}
	}
	addUser := func(n int, line string) {
		b, err := storage.Open(t.Context(), users)
		if err != nil {
			t.Fatal(err)
		}
		if err := b.Put(t.Context(), fmt.Sprintf("u-%d.json", n), strings.NewReader(line+"\n")); err != nil {
			t.Fatal(err)
		}
	}

	// Day 1: order 1 is for user 2, who does not exist yet.
	addUser(1, `{"id":1,"name":"ann"}`)
	l.drop(`{"oid":1,"user_id":2}`, `{"oid":2,"user_id":1}`)
	l.mustRun(def("")(l))
	// Day 2: user 2 arrives. A lookup join does not change past output.
	addUser(2, `{"id":2,"name":"cy"}`)
	l.mustRun(def("")(l))
	if got, _ := l.rows("enriched"); !maps.Equal(got, map[string]int64{"oid=2:int name=ann:string": 1}) {
		t.Fatalf("enriched before the edit %v", got)
	}

	// Day 3: the definition changes. The recompute joins order 1 with
	// user 2, as a full refresh would.
	e := l.mustRun(def("oid > 0")(l))
	st := statusOf(t, e, "shop")
	i := slices.IndexFunc(st.Tables, func(ts TableStatus) bool { return ts.Name == "enriched" })
	if ts := st.Tables[i]; ts.Decision != DecisionRecompute ||
		!strings.Contains(ts.Reason, "lookup join rows use the current right side; earlier output may change") {
		t.Errorf("enriched: %s %q", ts.Decision, ts.Reason)
	}
	want := map[string]int64{"oid=1:int name=cy:string": 1, "oid=2:int name=ann:string": 1}
	if got, _ := l.rows("enriched"); !maps.Equal(got, want) {
		t.Errorf("enriched after the recompute %v, want %v", got, want)
	}
	sameAs(t, l, def("oid > 0"), "enriched")
}

// TestOnEvent: the OnEvent hook sees every event live, and table events
// count the rows added and removed.
func TestOnEvent(t *testing.T) {
	l := newLake(t)
	l.drop(`{"id":1,"amount":10}`, `{"id":2,"amount":3}`)
	var mu sync.Mutex
	var seen []Event
	hook := OnEvent(func(ev Event) {
		mu.Lock()
		defer mu.Unlock()
		seen = append(seen, ev)
	})
	l.mustRun(tiers(l, ""), hook)
	l.drop(`{"id":3,"amount":7}`)
	l.mustRun(tiers(l, "amount > 3"), hook)

	mu.Lock()
	defer mu.Unlock()
	stored, err := ReadEvents(t.Context(), l.ckpt, "tiers")
	if err != nil {
		t.Fatal(err)
	}
	if len(seen) != len(stored) {
		t.Errorf("OnEvent saw %d events, the log has %d", len(seen), len(stored))
	}
	var last Event
	for _, ev := range seen {
		if ev.Type == EventEpochCommitted {
			last = ev
		}
	}
	for _, te := range last.Tables {
		// silver: id 3 is added, id 2 (amount 3) is removed.
		if te.Name == "silver" && (te.Added != 1 || te.Removed != 1) {
			t.Errorf("silver +%d -%d, want +1 -1", te.Added, te.Removed)
		}
		if te.Name == "bronze" && (te.Added != 1 || te.Removed != 0) {
			t.Errorf("bronze +%d -%d, want +1 -0", te.Added, te.Removed)
		}
	}
}

// countingStore counts the objects opened through countmem:// URLs, which
// are mem:// buckets.
var countingStore = struct {
	once  sync.Once
	mu    sync.Mutex
	opens map[string]int
}{opens: map[string]int{}}

type countingBucket struct {
	storage.Bucket
	prefix string
}

func (b countingBucket) Open(ctx context.Context, key string) (io.ReadCloser, error) {
	countingStore.mu.Lock()
	countingStore.opens[b.prefix+key]++
	countingStore.mu.Unlock()
	return b.Bucket.Open(ctx, key)
}

// OpenRange counts a read of part of an object as a read of the object, so
// that a source reading a large file in byte ranges is counted and reaches
// the backing bucket's own range read instead of the read-from-the-start
// fallback.
func (counting countingBucket) OpenRange(ctx context.Context, key string, offset, length int64) (io.ReadCloser, error) {
	countingStore.mu.Lock()
	countingStore.opens[counting.prefix+key]++
	countingStore.mu.Unlock()
	return storage.OpenRange(ctx, counting.Bucket, key, offset, length)
}

func countingURL(what string) string {
	countingStore.once.Do(func() {
		storage.Register("countmem", func(ctx context.Context, u *url.URL) (storage.Bucket, error) {
			b, err := storage.Open(ctx, "mem://"+u.Host+u.Path)
			if err != nil {
				return nil, err
			}
			return countingBucket{b, u.Host + u.Path + "/"}, nil
		})
	})
	return "count" + memURL(what)
}

// opened returns how many times each landing file was opened since the
// last call.
func opened(l *lake) map[string]int {
	countingStore.mu.Lock()
	defer countingStore.mu.Unlock()
	out := map[string]int{}
	host := strings.TrimPrefix(l.landing, "countmem://")
	for k, n := range countingStore.opens {
		if rest, ok := strings.CutPrefix(k, host+"/"); ok {
			out[rest] = n
			delete(countingStore.opens, k)
		}
	}
	return out
}

// TestRecomputeKeepsUnchangedTables: editing silver recomputes silver
// from bronze's stored rows. Bronze, unchanged, is not recomputed: its
// source files are not read again, and it still takes in new files.
func TestRecomputeKeepsUnchangedTables(t *testing.T) {
	l := newLake(t)
	l.landing = countingURL("landing")
	l.drop(`{"id":1,"amount":10}`, `{"id":2,"amount":3}`)
	l.drop(`{"id":3,"amount":4}`)
	l.mustRun(tiers(l, ""))
	if n := opened(l); n["day-001.json"] == 0 {
		t.Fatalf("the first run opened %v: the counter does not work", n)
	}

	e := l.mustRun(tiers(l, "amount > 3"))
	if n := opened(l); len(n) != 0 {
		t.Errorf("silver's edit opened bronze's files %v", n)
	}
	if ds := decisions(t, e, "tiers"); ds["bronze"] != DecisionUnchanged || ds["silver"] != DecisionRecompute {
		t.Errorf("decisions %v", ds)
	}
	ev := lastCommit(t, l.ckpt, "tiers")
	for _, te := range ev.Tables {
		if te.Recomputed != (te.Name == "silver") {
			t.Errorf("%s: recomputed %v", te.Name, te.Recomputed)
		}
	}
	if got := tableRows(ev); got["silver"] != 1 || got["bronze"] != 0 {
		t.Errorf("rows written %v, want silver 1 (id 2 leaves), bronze 0", got)
	}
	sameAs(t, l, tiersAt("amount > 3"), "bronze", "silver")

	// A new file and an edit in the same epoch: bronze reads only the new
	// file.
	l.drop(`{"id":4,"amount":8}`, `{"id":5,"amount":2}`)
	opened(l) // forget the reads of the from-scratch comparison
	l.mustRun(tiers(l, "amount > 4"))
	n := opened(l)
	if n["day-001.json"] != 0 || n["day-002.json"] != 0 || n["day-003.json"] == 0 {
		t.Errorf("opened %v, want only the new file", n)
	}
	sameAs(t, l, tiersAt("amount > 4"), "bronze", "silver")
}

// TestDecisionNamesChangedInputs: a table with two inputs names only the
// input whose definition changed.
func TestDecisionNamesChangedInputs(t *testing.T) {
	users := memURL("users")
	putFile(t, users, "u.json", `{"id":1,"name":"ann"}`+"\n"+`{"id":2,"name":"bob"}`)
	def := func(where string) func(*lake) *dyn.Pipeline {
		return func(l *lake) *dyn.Pipeline {
			p := dyn.NewPipeline("pair", dyn.Storage(l.storage))
			p.StreamingTable("bronze", p.ReadFiles("order_files", l.landing, dyn.JSON))
			orders := p.ReadTable("bronze").Select("user_id", "amount")
			if where != "" {
				orders = orders.Where(where)
			}
			p.StreamingTable("orders", orders)
			p.StreamingTable("users", p.ReadFiles("user_files", users, dyn.JSON))
			p.MaterializedView("per_name", p.ReadTable("orders").Join(p.ReadTable("users"), "user_id = id").
				GroupBy("name").Agg(dyn.Count().As("n")))
			return p
		}
	}
	l := newLake(t)
	l.drop(`{"user_id":1,"amount":10}`, `{"user_id":2,"amount":3}`)
	l.mustRun(def("")(l))
	e := l.mustRun(def("amount > 3")(l))
	for _, ts := range statusOf(t, e, "pair").Tables {
		if ts.Name == "per_name" && (ts.Decision != DecisionRecompute || ts.Reason != "an input changed (orders)") {
			t.Errorf("per_name: %s (%s), want recompute (an input changed (orders))", ts.Decision, ts.Reason)
		}
	}
	for _, te := range lastCommit(t, l.ckpt, "pair").Tables {
		if want := te.Name == "orders" || te.Name == "per_name"; te.Recomputed != want {
			t.Errorf("%s: recomputed %v, want %v", te.Name, te.Recomputed, want)
		}
	}
	sameAs(t, l, def("amount > 3"), "orders", "users", "per_name")
}

// TestRecomputedOnlyForRecomputedTables: when a recompute epoch also has a
// new_data_only table, every table runs from the beginning, but only the
// tables downstream of the change are reported as recomputed.
func TestRecomputedOnlyForRecomputedTables(t *testing.T) {
	def := func(where string, opts ...dyn.TableOption) func(*lake) *dyn.Pipeline {
		return func(l *lake) *dyn.Pipeline {
			p := dyn.NewPipeline("tiers", dyn.Storage(l.storage))
			p.StreamingTable("bronze", p.ReadFiles("raw", l.landing, dyn.JSON))
			p.StreamingTable("silver", p.ReadTable("bronze").Select("id", "amount").Where(where), opts...)
			p.MaterializedView("gold", p.ReadTable("silver").GroupBy().Agg(dyn.Count().As("n")))
			return p
		}
	}
	l := newLake(t)
	l.drop(`{"id":1,"amount":10}`, `{"id":2,"amount":3}`)
	l.mustRun(def("amount > 0")(l))
	l.drop(`{"id":3,"amount":2}`, `{"id":4,"amount":8}`)
	e := l.mustRun(def("amount > 3", dyn.Property(RefreshPolicy, PolicyNewDataOnly))(l))
	ds := decisions(t, e, "tiers")
	if ds["bronze"] != DecisionUnchanged || ds["silver"] != DecisionNewDataOnly || ds["gold"] != DecisionRecompute {
		t.Fatalf("decisions %v", ds)
	}
	ev := lastCommit(t, l.ckpt, "tiers")
	if ev.Cause != CauseRecompute {
		t.Fatalf("cause %q, want recompute", ev.Cause)
	}
	for _, te := range ev.Tables {
		if want := te.Name == "gold"; te.Recomputed != want {
			t.Errorf("%s: recomputed %v, want %v", te.Name, te.Recomputed, want)
		}
	}
}
