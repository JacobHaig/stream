package engine

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	dyn "github.com/uhstray-io/stream"
	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/storage"
	"github.com/uhstray-io/stream/table"
)

// lake is a test setup for dynamic pipelines: a landing folder of JSON
// files, table storage and checkpoints.
type lake struct {
	t                      *testing.T
	landing, storage, ckpt string
	files                  int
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
	return readRows(l.t, joinLocation(l.storage, name))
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
	// The tables reading bronze's star may see the new column at compile
	// time (schema_grew) or only when it arrives (unchanged); the others
	// are unchanged. Nothing is recomputed either way.
	for name, d := range decisions(t, e, "shop") {
		ok := d == DecisionUnchanged || (d == DecisionSchemaGrew && (name == "bronze" || name == "silver_all"))
		if !ok {
			t.Errorf("day 2: %s decision %s, want unchanged (the column arrives with the data)", name, d)
		}
	}
	ev := lastCommit(t, l.ckpt, "shop")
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
// replayed. A recompute fails with an error that names the way out;
// refresh_policy = 'new_data_only' applies the new definition to new data.
func TestDynamicNewDataOnly(t *testing.T) {
	l := newLake(t)
	l.drop(`{"id":1,"amount":10}`, `{"id":2,"amount":3}`)
	l.mustRun(tiers(l, ""))
	l.remove(1)
	l.drop(`{"id":3,"amount":1}`, `{"id":4,"amount":8}`)

	_, err := l.run(tiers(l, "amount > 3"))
	if err == nil || !strings.Contains(err.Error(), "new_data_only") || !strings.Contains(err.Error(), "full refresh") {
		t.Fatalf("run error %v, want one that offers new_data_only and full refresh", err)
	}
	if !errors.Is(err, storage.ErrNotExist) {
		t.Errorf("error %v does not wrap storage.ErrNotExist", err)
	}

	e := l.mustRun(tiers(l, "amount > 3", dyn.Property(RefreshPolicy, PolicyNewDataOnly)))
	if d := decisions(t, e, "tiers")["silver"]; d != DecisionNewDataOnly {
		t.Errorf("silver decision %s, want new_data_only", d)
	}
	// Old rows stay as they were; new rows follow the new filter.
	want := map[string]int64{"id=1:int amount=10:int": 1, "id=2:int amount=3:int": 1, "id=4:int amount=8:int": 1}
	if got, _ := l.rows("silver"); !maps.Equal(got, want) {
		t.Errorf("silver %v, want %v", got, want)
	}

	// The next run sees the definition as stored.
	l.drop(`{"id":5,"amount":9}`)
	e = l.mustRun(tiers(l, "amount > 3", dyn.Property(RefreshPolicy, PolicyNewDataOnly)))
	if d := decisions(t, e, "tiers")["silver"]; d != DecisionUnchanged {
		t.Errorf("next run: silver decision %s, want unchanged", d)
	}
}

// TestDynamicRecomputeCrash crashes the recompute epoch at each step and
// restarts: the tables end up equal to a from-scratch run, with only the
// difference written once.
func TestDynamicRecomputeCrash(t *testing.T) {
	for _, point := range []hookPoint{hookAfterOffsets, hookAfterExec, hookAfterTables, hookAfterState} {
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
			// silver: id 2 leaves; bronze: one new row. After the tables
			// committed, the replay finds nothing left to write.
			want := 1
			if point == hookAfterTables || point == hookAfterState {
				want = 0
			}
			if got := tableRows(ev); got["silver"] != want || got["bronze"] != want {
				t.Errorf("rows written %v, want %d per table", got, want)
			}
		})
	}
}

// TestDynamicContinuousDownstream: a Continuous dynamic pipeline that reads
// another pipeline's table waits until that table exists before it
// compiles, then follows it.
func TestDynamicContinuousDownstream(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l := newLake(t)
		l.drop(`{"id":1,"amount":10}`)
		up := dyn.NewPipeline("up", dyn.Storage(l.storage))
		up.StreamingTable("bronze", up.ReadFiles("raw", l.landing, dyn.JSON))
		downStorage := memURL("down")
		down := dyn.NewPipeline("down", dyn.Storage(downStorage))
		down.MaterializedView("silver", down.FromSource(table.Rows("bronze_feed", joinLocation(l.storage, "bronze"))).Select("id"))

		e := New(testOpts(l.ckpt)...)
		if err := e.Add(down, Continuous(time.Second)); err != nil {
			t.Fatal(err)
		}
		if err := e.Add(up, Continuous(time.Second)); err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan error, 1)
		go func() { done <- e.Run(ctx) }()

		time.Sleep(3 * time.Second)
		synctest.Wait()
		l.drop(`{"id":2,"amount":3}`)
		time.Sleep(3 * time.Second)
		synctest.Wait()
		got, _ := readRows(t, joinLocation(downStorage, "silver"))
		if want := map[string]int64{"id=1:int": 1, "id=2:int": 1}; !maps.Equal(got, want) {
			t.Errorf("silver %v, want %v", got, want)
		}
		cancel()
		if err := <-done; err != nil {
			t.Fatalf("Run after cancel: %v", err)
		}
	})
}
