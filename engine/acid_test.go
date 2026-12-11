package engine

import (
	"fmt"
	"maps"
	"strings"
	"testing"

	dyn "github.com/uhstray-io/stream"
	"github.com/uhstray-io/stream/internal/crashfs"
	"github.com/uhstray-io/stream/plan"
	"github.com/uhstray-io/stream/table"
)

// The crash matrix. One epoch is recorded write by write, then replayed as
// every store a crash could have left: after each write, under a process
// kill (every write that returned is there) and under a power loss (only
// the writes the storage contract guarantees), with the writes a power loss
// may lose either gone or cut in half.
//
// After each crash the store is checked without running anything (what the
// next process finds), then the pipeline is run again, and then one more
// epoch of new data is run. Every table must hold the old epoch or the new
// one, never a mix; a committed epoch must have its tables, its offsets and
// its state; and the end must equal a clean run over the same input.

// acidCase is a pipeline of the matrix with the data it reads. def gives
// the definition of run n, so a case can change the definition between
// runs (a recompute); popts gives that run's pipeline options (a full
// refresh). Run 0 is the first run, run 1 the recorded one, run 2 the run
// after the crash, run 3 one more epoch of new data.
type acidCase struct {
	name   string
	def    func(l *lake, run int) *dyn.Pipeline
	popts  func(run int) []PipelineOption
	eopts  []Option // extra engine options, such as a managed-table policy
	tables []string
	days   [][]string // the lines dropped before runs 0, 1 and 3
}

// run runs one pass of the case's run-th definition with a fresh engine,
// as a new process would.
func (c acidCase) run(l *lake, run int) error {
	e := New(testOpts(l.ckpt, c.eopts...)...)
	var opts []PipelineOption
	if c.popts != nil {
		opts = c.popts(run)
	}
	if err := e.Add(c.def(l, run), Triggered(), opts...); err != nil {
		l.t.Fatal(err)
	}
	return e.Run(l.t.Context())
}

func (c acidCase) mustRun(t *testing.T, l *lake, run int) {
	t.Helper()
	if err := c.run(l, run); err != nil {
		t.Fatalf("run %d: %v", run, err)
	}
}

// cdcPipeline is an AUTO CDC (SCD1) table with a view over it.
func cdcPipeline(l *lake) *dyn.Pipeline {
	p := dyn.NewPipeline("cdc", dyn.Storage(l.storage))
	p.AutoCDC("users", p.ReadFiles("user_files", l.landing, dyn.JSON),
		dyn.Keys("id"), dyn.SequenceBy("seq"))
	p.MaterializedView("per_city", p.ReadTable("users").GroupBy("city").Agg(dyn.Count().As("n")))
	return p
}

var medallionDays = [][]string{
	{`{"id":1,"user":"a","amount":10}`, `{"id":2,"user":"b","amount":3}`, `{"id":3,"user":"a","amount":4}`},
	{`{"id":4,"user":"a","amount":5}`, `{"id":5,"user":"c","amount":8}`},
	{`{"id":6,"user":"b","amount":2}`, `{"id":7,"user":"a","amount":1}`},
}

var medallionTables = []string{"bronze", "silver_all", "silver_cols", "gold"}

func acidCases() []acidCase {
	plain := func(l *lake, _ int) *dyn.Pipeline { return medallion(l, "") }
	return []acidCase{{
		name:   "medallion",
		def:    plain,
		tables: medallionTables,
		days:   medallionDays,
	}, {
		name:   "auto_cdc",
		def:    func(l *lake, _ int) *dyn.Pipeline { return cdcPipeline(l) },
		tables: []string{"users", "per_city"},
		days: [][]string{
			{`{"id":1,"name":"ann","city":"oslo","seq":1}`, `{"id":2,"name":"bo","city":"rome","seq":1}`},
			{`{"id":1,"name":"ann2","city":"rome","seq":2}`, `{"id":3,"name":"cy","city":"oslo","seq":1}`},
			{`{"id":2,"name":"bo2","city":"oslo","seq":2}`, `{"id":4,"name":"di","city":"rome","seq":1}`},
		},
	}, {
		// Every table is managed, so the recorded epoch also holds the
		// writes of an optimize, a log checkpoint, a log cleanup and a
		// vacuum. Maintenance must leave the contents and the recovery
		// exactly as they are without it, whatever a crash leaves behind.
		name:   "medallion_managed",
		def:    plain,
		eopts:  []Option{ManagedTables(acidPolicy())},
		tables: medallionTables,
		days:   medallionDays,
	}, {
		// The recorded run changes silver_cols, so its epoch is a recompute
		// by difference: a fresh graph, the kept tables' state restored,
		// and only the difference committed.
		name: "medallion_recompute",
		def: func(l *lake, run int) *dyn.Pipeline {
			if run == 0 {
				return medallion(l, "")
			}
			return medallion(l, "amount > 3")
		},
		tables: medallionTables,
		days:   medallionDays,
	}, {
		// The recorded run is a full refresh: the tables are dropped and
		// rebuilt from the beginning of the sources. The run after the
		// crash does not ask for one, so it is the refresh marker that has
		// to finish the job.
		name: plainRefreshCase,
		def:  plain,
		popts: func(run int) []PipelineOption {
			if run == 1 {
				return []PipelineOption{FullRefresh()}
			}
			return nil
		},
		tables: medallionTables,
		days:   medallionDays,
	}}
}

const plainRefreshCase = "medallion_full_refresh"

// acidPolicy maintains after every epoch, with thresholds that a table of
// a few rows crosses at once and a retention that reaches the files the
// epoch before it left behind. It is what makes the crash matrix cover
// every write maintenance makes.
func acidPolicy() table.Policy {
	return table.Policy{
		Enabled:                   true,
		TargetFileSize:            1 << 20,
		MinSmallFiles:             2,
		MinSmallFileRatio:         0.5,
		MaxEntriesSinceCheckpoint: 1,
		MaxLogEntries:             2,
		MinDeadByteRatio:          0.1,
		Retention:                 0,
		ShortRetentionAllowed:     true,
	}
}

// crashLake returns a lake whose landing, tables and checkpoints all live
// in s, so that every write of a run is recorded in one journal.
func crashLake(t *testing.T, s *crashfs.Store, files int) *lake {
	return &lake{t: t, landing: s.URL("landing"), storage: s.URL("lake"), ckpt: s.URL("ckpt"), files: files}
}

// snap reads the named tables of l. A table with no commits reads empty.
func snap(t *testing.T, l *lake, names []string) map[string]map[string]int64 {
	t.Helper()
	out := map[string]map[string]int64{}
	for _, name := range names {
		loc := plan.TableLocation(l.storage, name)
		sch, b, err := table.RowSnapshot(t.Context(), loc)
		if err != nil {
			t.Fatalf("snapshot %s: %v", name, err)
		}
		m := map[string]int64{}
		for _, c := range b {
			m[render(sch, c.Row)] += c.Weight
		}
		for k, v := range m {
			if v == 0 {
				delete(m, k)
			}
		}
		out[name] = m
	}
	return out
}

// lastEpochs returns the last epoch each table committed, for tables that
// have a commit of this pipeline.
func lastEpochs(t *testing.T, l *lake, pipeline string, names []string) map[string]uint64 {
	t.Helper()
	out := map[string]uint64{}
	for _, name := range names {
		loc := plan.TableLocation(l.storage, name)
		w, err := table.OpenWriter(t.Context(), loc, table.WriterID{Pipeline: pipeline, Table: name})
		if err != nil {
			t.Fatalf("open writer %s: %v", name, err)
		}
		e, ok, err := w.LastEpoch(t.Context())
		if err != nil {
			t.Fatalf("last epoch of %s: %v", name, err)
		}
		if ok {
			out[name] = e
		}
	}
	return out
}

func sameTables(got, want map[string]map[string]int64) bool {
	if len(got) != len(want) {
		return false
	}
	for k, v := range want {
		if !maps.Equal(got[k], v) {
			return false
		}
	}
	return true
}

func showTables(m map[string]map[string]int64) string {
	var b strings.Builder
	for _, name := range sortedKeys(m) {
		fmt.Fprintf(&b, "\n  %s: %v", name, sorted(m[name]))
	}
	return b.String()
}

func sortedKeys[V any](m map[string]V) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	for i := 1; i < len(out); i++ {
		for j := i; j > 0 && out[j] < out[j-1]; j-- {
			out[j], out[j-1] = out[j-1], out[j]
		}
	}
	return out
}

func TestACIDCrashMatrix(t *testing.T) {
	for _, c := range acidCases() {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			runCrashMatrix(t, c)
		})
	}
}

func runCrashMatrix(t *testing.T, c acidCase) {
	// The recording run: the first epoch, then the one under test, with
	// its writes marked.
	rec := crashfs.New()
	l := crashLake(t, rec, 0)
	l.drop(c.days[0]...)
	c.mustRun(t, l, 0)
	before := snap(t, l, c.tables)
	pipeline := c.def(l, 1).Name()

	l.drop(c.days[1]...)
	mark := rec.Mark()
	c.mustRun(t, l, 1)
	end := rec.Len()
	after := snap(t, l, c.tables)
	if sameTables(before, after) {
		t.Fatalf("the recorded run changed nothing; the matrix would prove nothing")
	}
	t.Logf("the recorded epoch of %s wrote %d objects:\n%s", c.name, end-mark, rec.Trace(mark, end))

	// The reference: the final definition over the same days, from scratch.
	refStore := crashfs.New()
	ref := crashLake(t, refStore, 0)
	ref.drop(c.days[0]...)
	ref.drop(c.days[1]...)
	c.mustRun(t, ref, 2)
	if got := snap(t, ref, c.tables); !sameTables(got, after) {
		t.Fatalf("the recorded run does not equal a clean run:%s\nwant:%s", showTables(got), showTables(after))
	}
	ref.drop(c.days[2]...)
	c.mustRun(t, ref, 3)
	third := snap(t, ref, c.tables)

	type variant struct {
		model crashfs.Model
		tear  bool
	}
	variants := []variant{{crashfs.Kill, false}, {crashfs.PowerLoss, false}, {crashfs.PowerLoss, true}}
	for at := mark; at <= end; at++ {
		for _, v := range variants {
			name := fmt.Sprintf("at_%d_%s", at-mark, v.model)
			if v.tear {
				name += "_torn"
			}
			t.Run(name, func(t *testing.T) {
				img := rec.Image(at, v.model, v.tear)
				checkCrashImage(t, c, img, pipeline, before, after, third)
			})
		}
	}
}

// checkCrashImage checks one store a crash could have left: what the next
// process finds, that a rerun converges on the clean result, and that the
// pipeline keeps working for one more epoch.
func checkCrashImage(t *testing.T, c acidCase, img *crashfs.Store, pipeline string,
	before, after, third map[string]map[string]int64,
) {
	t.Helper()
	cl := crashLake(t, img, 2)
	cp, err := ReadCheckpoint(t.Context(), cl.ckpt, pipeline)
	if err != nil {
		t.Fatalf("read the checkpoints after the crash: %v", err)
	}
	got := snap(t, cl, c.tables)

	// 1. What the next process finds, before it runs anything. Every table
	// holds the old epoch or the new one, never a mix of the two. A full
	// refresh is the exception: it drops the tables on purpose, so while
	// its marker is there, or while the checkpoints hold no commit at all,
	// a table may also be empty.
	dropOK := cp.RefreshPending || cp.Epoch == 0
	for name, rows := range got {
		switch {
		case maps.Equal(rows, before[name]), maps.Equal(rows, after[name]):
		case dropOK && len(rows) == 0:
		default:
			t.Fatalf("table %s is neither the old epoch nor the new one:\n got %v\n old %v\n new %v",
				name, sorted(rows), sorted(before[name]), sorted(after[name]))
		}
	}

	// 2. The commit record is the point of truth: if the new epoch is
	// committed, its tables, its state and its offsets must be there too.
	if cp.Epoch >= 2 && !cp.RefreshPending {
		if !sameTables(got, after) {
			t.Fatalf("epoch %d is committed, but the tables are not at it:%s\nwant:%s",
				cp.Epoch, showTables(got), showTables(after))
		}
		if cp.StateBytes == 0 {
			t.Fatalf("epoch %d is committed with no operator state", cp.Epoch)
		}
		if len(cp.Ends) == 0 {
			t.Fatalf("epoch %d is committed with no offsets", cp.Epoch)
		}
		for name, e := range lastEpochs(t, cl, pipeline, c.tables) {
			if e > cp.Epoch {
				t.Fatalf("table %s committed epoch %d, past the checkpoints' epoch %d", name, e, cp.Epoch)
			}
		}
	}

	// 3. Recovery: the next run converges on the clean result.
	if err := c.run(cl, 2); err != nil {
		t.Fatalf("the run after the crash failed: %v", err)
	}
	if got := snap(t, cl, c.tables); !sameTables(got, after) {
		t.Fatalf("after recovery the tables do not equal a clean run:%s\nwant:%s",
			showTables(got), showTables(after))
	}

	// 4. The pipeline still works: one more epoch of new data.
	cl.drop(c.days[2]...)
	if err := c.run(cl, 3); err != nil {
		t.Fatalf("the epoch after recovery failed: %v", err)
	}
	if got := snap(t, cl, c.tables); !sameTables(got, third) {
		t.Fatalf("the epoch after recovery does not equal a clean run:%s\nwant:%s",
			showTables(got), showTables(third))
	}
}
