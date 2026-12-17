package engine

import (
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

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
	def    func(lake *lake, run int) *dyn.Pipeline
	popts  func(run int) []PipelineOption
	eopts  []Option // extra engine options, such as a managed-table policy
	tables []string
	days   [][]string // the lines dropped before runs 0, 1 and 3
	// spine keeps the pipeline's keyed operator state on local disk,
	// under the lake's scratch directory, instead of in Go maps.
	spine bool
	// arrive, if set, puts the lines of one day in the landing folder in
	// place of one file written now. A case sets it to control when a
	// file appears and what modification time it carries.
	arrive func(testCase acidCase, lake *lake, store *crashfs.Store, day int)
}

// drop puts the lines of one day in the landing folder.
func (testCase acidCase) drop(lake *lake, store *crashfs.Store, day int) {
	if testCase.arrive != nil {
		testCase.arrive(testCase, lake, store, day)
		return
	}
	lake.drop(testCase.days[day]...)
}

// run runs one pass of the case's run-th definition with a fresh engine,
// as a new process would.
func (testCase acidCase) run(lake *lake, run int) error {
	// Every case captures runtime lineage, so the crash matrix covers the
	// one write lineage adds to an epoch: it is ordered before any table
	// commits, so in every crash image a version implies the record of
	// what the epoch that wrote it read (checkLineageCovers).
	eopts := append([]Option{CaptureLineage()}, testCase.eopts...)
	if testCase.spine {
		eopts = append(eopts, MemoryLimit(acidMemoryLimit), StateOnDisk(lake.scratch))
	}
	engine := New(testOpts(lake.ckpt, eopts...)...)
	var opts []PipelineOption
	if testCase.popts != nil {
		opts = testCase.popts(run)
	}
	if err := engine.Add(testCase.def(lake, run), Triggered(), opts...); err != nil {
		lake.t.Fatal(err)
	}
	return engine.Run(lake.t.Context())
}

func (testCase acidCase) mustRun(t *testing.T, lake *lake, run int) {
	t.Helper()
	if err := testCase.run(lake, run); err != nil {
		t.Fatalf("run %d: %v", run, err)
	}
}

// cdcPipeline is an AUTO CDC (SCD1) table with a view over it.
func cdcPipeline(lake *lake) *dyn.Pipeline {
	pipeline := dyn.NewPipeline("cdc", dyn.Storage(lake.storage))
	pipeline.AutoCDC("users", pipeline.ReadFiles("user_files", lake.landing, dyn.JSON),
		dyn.Keys("id"), dyn.SequenceBy("seq"))
	pipeline.MaterializedView("per_city", pipeline.ReadTable("users").GroupBy("city").Agg(dyn.Count().As("n")))
	return pipeline
}

var medallionDays = [][]string{
	{`{"id":1,"user":"a","amount":10}`, `{"id":2,"user":"b","amount":3}`, `{"id":3,"user":"a","amount":4}`},
	{`{"id":4,"user":"a","amount":5}`, `{"id":5,"user":"c","amount":8}`},
	{`{"id":6,"user":"b","amount":2}`, `{"id":7,"user":"a","amount":1}`},
}

var medallionTables = []string{"bronze", "silver_all", "silver_cols", "gold"}

// gatedPipeline quarantines rows with no user and gates the uniqueness of
// id on the table below. The quarantine table is a write of the epoch
// before the commit record, so the matrix has to cover it: after any
// crash the quarantine table must hold the old epoch or the new one, and
// never a row twice.
func gatedPipeline(lake *lake) *dyn.Pipeline {
	pipeline := dyn.NewPipeline("gated", dyn.Storage(lake.storage))
	pipeline.StreamingTable("bronze", pipeline.ReadFiles("raw", lake.landing, dyn.JSON),
		dyn.Expect("has_user", "user IS NOT NULL", dyn.Quarantine))
	pipeline.StreamingTable("silver", pipeline.ReadTable("bronze").Select("id", "user", "amount"),
		dyn.Gate("one_per_id", "unique(id)", dyn.Fail))
	return pipeline
}

// gatedDays each hold one row the quarantine rule keeps out, so every run
// of the matrix writes the quarantine table as well as the tables.
var gatedDays = [][]string{
	{`{"id":1,"user":"a","amount":10}`, `{"id":2,"amount":3}`},
	{`{"id":3,"user":"c","amount":4}`, `{"id":4,"amount":9}`},
	{`{"id":5,"user":"e","amount":1}`, `{"id":6,"amount":2}`},
}

func acidCases() []acidCase {
	plain := func(lake *lake, _ int) *dyn.Pipeline { return medallion(lake, "") }
	return []acidCase{{
		name:   "medallion",
		def:    plain,
		tables: medallionTables,
		days:   medallionDays,
	}, {
		name:   "auto_cdc",
		def:    func(lake *lake, _ int) *dyn.Pipeline { return cdcPipeline(lake) },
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
		def: func(lake *lake, run int) *dyn.Pipeline {
			if run == 0 {
				return medallion(lake, "")
			}
			return medallion(lake, "amount > 3")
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
	}, {
		// A join whose state lives in a spine on local disk. Its snapshot
		// is the run manifest, which rides in the commit record like every
		// other node's state, so the matrix covers the one rule the spine
		// adds: a manifest that is committed never names a run the disk
		// does not hold.
		name:   "join_spine",
		def:    func(lake *lake, _ int) *dyn.Pipeline { return joinPipeline(lake) },
		spine:  true,
		tables: joinTables,
		days:   joinDays,
	}, {
		// The same join without a budget, so that the two backends are
		// held to the same crash matrix and a failure can be told apart
		// from one the join itself has.
		name:   "join_memory",
		def:    func(lake *lake, _ int) *dyn.Pipeline { return joinPipeline(lake) },
		tables: joinTables,
		days:   joinDays,
	}, {
		// A pipeline that quarantines rows and gates a table. Its epoch
		// writes the quarantine table before the table's own commit and
		// before the commit record, which is the one new write this
		// feature adds inside an epoch.
		name:   "gated_quarantine",
		def:    func(lake *lake, _ int) *dyn.Pipeline { return gatedPipeline(lake) },
		tables: []string{"bronze", "bronze_quarantine", "silver"},
		days:   gatedDays,
	}, {
		// The recorded epoch reads a file that arrived with an old
		// modification time, below the source's read watermark, and the
		// same epoch passes the watermark over the file before it. So its
		// writes hold a read-set segment, and the crash matrix covers the
		// file being read exactly once however the crash cuts the epoch.
		name:   backdatedCase,
		def:    plain,
		arrive: backdatedArrival,
		tables: medallionTables,
		days: [][]string{
			{`{"id":1,"user":"a","amount":10}`},
			{`{"id":2,"user":"b","amount":3}`, `{"id":3,"user":"a","amount":4}`},
			{`{"id":4,"user":"c","amount":7}`},
		},
	}}
}

const plainRefreshCase = "medallion_full_refresh"

const backdatedCase = "medallion_backdated_arrival"

// backdatedArrival puts the lines of one day in the landing folder the way
// a writer that keeps a file's old modification time does: cp -p, rsync
// -t, tar -x and a git checkout all leave files that way.
//
// A file is only back-dated once the watermark has passed something, and
// the watermark only moves when an epoch runs. So the first file is two
// hours old, the file of day 1 is one hour old and the epoch that reads it
// moves the watermark over the first, and the second file of day 1 is
// three hours old, which puts it below that watermark. Every file is given
// its age before it is read, because a file whose time moves after it was
// recorded is a different thing to test.
func backdatedArrival(testCase acidCase, lake *lake, store *crashfs.Store, day int) {
	switch day {
	case 0:
		dropAged(lake, store, 2*time.Hour, testCase.days[0][0])
	case 1:
		dropAged(lake, store, time.Hour, testCase.days[1][0])
		testCase.mustRun(lake.t, lake, 0)
		dropAged(lake, store, 3*time.Hour, testCase.days[1][1])
	default:
		lake.drop(testCase.days[day]...)
	}
}

// dropAged writes one landing file and gives it a modification time back
// of now, as a writer that keeps a file's own time leaves it.
func dropAged(lake *lake, store *crashfs.Store, back time.Duration, lines ...string) {
	lake.drop(lines...)
	store.Age(fmt.Sprintf("landing/day-%03d.json", lake.files), back)
}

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

// acidMemoryLimit is the memory a spine-backed case gives its engine, of
// which the state of its one pipeline gets 4 MiB. It is small so that the
// write buffer fills and runs are written and merged inside a few epochs of
// a few rows, which is what makes the crash matrix cover the spine's own
// writes at all.
const acidMemoryLimit = 16 << 20

// crashLake returns a lake whose landing, tables and checkpoints all live
// in s, so that every write of a run is recorded in one journal. A
// spine-backed case also needs a local directory for its operator state;
// that disk is not part of the journal, because it is the machine's own
// and a crash of the process does not take it away.
func crashLake(t *testing.T, store *crashfs.Store, files int) *lake {
	return &lake{
		t: t, landing: store.URL("landing"), storage: store.URL("lake"), ckpt: store.URL("ckpt"),
		files: files, scratch: t.TempDir(),
	}
}

// joinPipeline joins two streaming tables built from the same landing
// files. Its join is the operator phase 0 moves onto the spine, so this is
// the pipeline whose state a spine-backed crash case exercises.
func joinPipeline(lake *lake) *dyn.Pipeline {
	pipeline := dyn.NewPipeline("orders", dyn.Storage(lake.storage))
	pipeline.StreamingTable("events", pipeline.ReadFiles("raw", lake.landing, dyn.JSON))
	pipeline.StreamingTable("sales", pipeline.ReadTable("events").Where("kind = 'sale'").Select("id", "user", "amount"))
	pipeline.StreamingTable("people", pipeline.ReadTable("events").Where("kind = 'person'").SelectExpr("id", "user AS person", "city"))
	joined := pipeline.ReadTable("sales").Join(pipeline.ReadTable("people"), "user = person")
	pipeline.MaterializedView("by_city", joined.GroupBy("city").Agg(dyn.Sum("amount").As("total")))
	return pipeline
}

var joinDays = [][]string{
	{`{"kind":"person","id":1,"user":"ann","city":"oslo"}`, `{"kind":"person","id":2,"user":"bo","city":"rome"}`,
		`{"kind":"sale","id":10,"user":"ann","amount":4}`},
	{`{"kind":"sale","id":11,"user":"bo","amount":7}`, `{"kind":"sale","id":12,"user":"ann","amount":2}`,
		`{"kind":"person","id":3,"user":"cy","city":"oslo"}`},
	{`{"kind":"sale","id":13,"user":"cy","amount":5}`, `{"kind":"person","id":4,"user":"di","city":"rome"}`,
		`{"kind":"sale","id":14,"user":"di","amount":9}`},
}

var joinTables = []string{"events", "sales", "people", "by_city"}

// snap reads the named tables of l. A table with no commits reads empty.
func snap(t *testing.T, lake *lake, names []string) map[string]map[string]int64 {
	t.Helper()
	out := map[string]map[string]int64{}
	for _, name := range names {
		loc := plan.TableLocation(lake.storage, name)
		snapshot, err := table.Read(t.Context(), loc)
		if err != nil {
			t.Fatalf("snapshot %s: %v", name, err)
		}
		weights := map[string]int64{}
		for _, change := range snapshot.Rows {
			weights[render(snapshot.Schema, change.Row)] += change.Weight
		}
		for row, weight := range weights {
			if weight == 0 {
				delete(weights, row)
			}
		}
		out[name] = weights
	}
	return out
}

// lastEpochs returns the last epoch each table committed, for tables that
// have a commit of this pipeline.
func lastEpochs(t *testing.T, lake *lake, pipeline string, names []string) map[string]uint64 {
	t.Helper()
	out := map[string]uint64{}
	for _, name := range names {
		loc := plan.TableLocation(lake.storage, name)
		writer, err := table.OpenWriter(t.Context(), loc, table.WriterID{Pipeline: pipeline, Table: name})
		if err != nil {
			t.Fatalf("open writer %s: %v", name, err)
		}
		epoch, committed, err := writer.LastEpoch(t.Context())
		if err != nil {
			t.Fatalf("last epoch of %s: %v", name, err)
		}
		if committed {
			out[name] = epoch
		}
	}
	return out
}

// committedEpoch returns the epoch the pipeline last committed. The
// recorded run is one epoch for most cases, but a case that has to put
// its source somewhere first runs epochs of its own, so which epoch was
// recorded is read rather than assumed.
func committedEpoch(t *testing.T, lake *lake, pipeline string) uint64 {
	t.Helper()
	checkpoint, err := ReadCheckpoint(t.Context(), lake.ckpt, pipeline)
	if err != nil {
		t.Fatalf("read the checkpoints of %s: %v", pipeline, err)
	}
	return checkpoint.Epoch
}

func sameTables(got, want map[string]map[string]int64) bool {
	if len(got) != len(want) {
		return false
	}
	for name, rows := range want {
		if !maps.Equal(got[name], rows) {
			return false
		}
	}
	return true
}

func showTables(tables map[string]map[string]int64) string {
	var builder strings.Builder
	for _, name := range sortedKeys(tables) {
		fmt.Fprintf(&builder, "\n  %s: %v", name, sorted(tables[name]))
	}
	return builder.String()
}

func sortedKeys[V any](mapping map[string]V) []string {
	out := make([]string, 0, len(mapping))
	for key := range mapping {
		out = append(out, key)
	}
	for i := 1; i < len(out); i++ {
		for j := i; j > 0 && out[j] < out[j-1]; j-- {
			out[j], out[j-1] = out[j-1], out[j]
		}
	}
	return out
}

func TestACIDCrashMatrix(t *testing.T) {
	for _, testCase := range acidCases() {
		t.Run(testCase.name, func(t *testing.T) {
			t.Parallel()
			runCrashMatrix(t, testCase)
		})
	}
}

func runCrashMatrix(t *testing.T, testCase acidCase) {
	// The recording run: the first epoch, then the one under test, with
	// its writes marked.
	rec := crashfs.New()
	lake := crashLake(t, rec, 0)
	testCase.drop(lake, rec, 0)
	testCase.mustRun(t, lake, 0)
	pipeline := testCase.def(lake, 1).Name()

	testCase.drop(lake, rec, 1)
	// After the last drop, because a case may run an epoch of its own to
	// put the source where the recorded epoch needs it.
	before := snap(t, lake, testCase.tables)
	landed := lake.files
	mark := rec.Mark()
	testCase.mustRun(t, lake, 1)
	end := rec.Len()
	recorded := committedEpoch(t, lake, pipeline)
	after := snap(t, lake, testCase.tables)
	if sameTables(before, after) {
		t.Fatalf("the recorded run changed nothing; the matrix would prove nothing")
	}
	t.Logf("the recorded epoch of %s wrote %d objects:\n%s", testCase.name, end-mark, rec.Trace(mark, end))
	if testCase.spine {
		// Without this the case would pass while the spine was never
		// turned on, and the matrix would prove nothing about it.
		if runs := countRunFiles(t, lake.scratch); runs == 0 {
			t.Fatalf("the spine-backed case left no run file under %s", lake.scratch)
		}
	}

	// The reference: the final definition over the same days, from scratch.
	refStore := crashfs.New()
	ref := crashLake(t, refStore, 0)
	testCase.drop(ref, refStore, 0)
	testCase.drop(ref, refStore, 1)
	testCase.mustRun(t, ref, 2)
	if got := snap(t, ref, testCase.tables); !sameTables(got, after) {
		t.Fatalf("the recorded run does not equal a clean run:%s\nwant:%s", showTables(got), showTables(after))
	}
	testCase.drop(ref, refStore, 2)
	testCase.mustRun(t, ref, 3)
	third := snap(t, ref, testCase.tables)

	type variant struct {
		model crashfs.Model
		tear  bool
	}
	variants := []variant{{crashfs.Kill, false}, {crashfs.PowerLoss, false}, {crashfs.PowerLoss, true}}
	for at := mark; at <= end; at++ {
		for _, crashVariant := range variants {
			name := fmt.Sprintf("at_%d_%s", at-mark, crashVariant.model)
			if crashVariant.tear {
				name += "_torn"
			}
			t.Run(name, func(t *testing.T) {
				img := rec.Image(at, crashVariant.model, crashVariant.tear)
				checkCrashImage(t, testCase, img, landed, pipeline, recorded, before, after, third, lake.scratch)
			})
		}
	}
}

// checkCrashImage checks one store a crash could have left: what the next
// process finds, that a rerun converges on the clean result, and that the
// pipeline keeps working for one more epoch.
func checkCrashImage(t *testing.T, testCase acidCase, img *crashfs.Store, landed int, pipeline string,
	recorded uint64, before, after, third map[string]map[string]int64, spineSource string,
) {
	t.Helper()
	crashedLake := crashLake(t, img, landed)
	if testCase.spine {
		// The scratch disk is the machine's and survives the crash, so the
		// image starts from the state the recorded run left on it. Runs
		// written for an epoch that never committed are there too, which is
		// exactly what a crash leaves and what prune has to collect.
		copyTree(t, spineSource, crashedLake.scratch)
	}
	checkpoint, err := ReadCheckpoint(t.Context(), crashedLake.ckpt, pipeline)
	if err != nil {
		t.Fatalf("read the checkpoints after the crash: %v", err)
	}
	got := snap(t, crashedLake, testCase.tables)

	// 1. What the next process finds, before it runs anything. Every table
	// holds the old epoch or the new one, never a mix of the two. A full
	// refresh is the exception: it drops the tables on purpose, so while
	// its marker is there, or while the checkpoints hold no commit at all,
	// a table may also be empty.
	dropOK := checkpoint.RefreshPending || checkpoint.Epoch == 0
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
	if checkpoint.Epoch >= recorded && !checkpoint.RefreshPending {
		if !sameTables(got, after) {
			t.Fatalf("epoch %d is committed, but the tables are not at it:%s\nwant:%s",
				checkpoint.Epoch, showTables(got), showTables(after))
		}
		if checkpoint.StateBytes == 0 {
			t.Fatalf("epoch %d is committed with no operator state", checkpoint.Epoch)
		}
		if len(checkpoint.Ends) == 0 {
			t.Fatalf("epoch %d is committed with no offsets", checkpoint.Epoch)
		}
		for name, lastEpoch := range lastEpochs(t, crashedLake, pipeline, testCase.tables) {
			if lastEpoch > checkpoint.Epoch {
				t.Fatalf("table %s committed epoch %d, past the checkpoints' epoch %d", name, lastEpoch, checkpoint.Epoch)
			}
		}
	}

	// 2b. Lineage is written in the epoch's sync group and ordered before
	// anything commits, so a table's log entry for a version implies the
	// record of what the epoch that wrote it read. The reverse is allowed:
	// a record for an epoch that never committed is an ordered write that
	// landed before the crash, and the replay of that epoch overwrites it
	// with the same bytes.
	checkLineageCovers(t, crashedLake, testCase.tables)

	// 3. Recovery: the next run converges on the clean result.
	if err := testCase.run(crashedLake, 2); err != nil {
		t.Fatalf("the run after the crash failed: %v", err)
	}
	if got := snap(t, crashedLake, testCase.tables); !sameTables(got, after) {
		t.Fatalf("after recovery the tables do not equal a clean run:%s\nwant:%s",
			showTables(got), showTables(after))
	}

	// 4. The pipeline still works: one more epoch of new data.
	testCase.drop(crashedLake, img, 2)
	if err := testCase.run(crashedLake, 3); err != nil {
		t.Fatalf("the epoch after recovery failed: %v", err)
	}
	if got := snap(t, crashedLake, testCase.tables); !sameTables(got, third) {
		t.Fatalf("the epoch after recovery does not equal a clean run:%s\nwant:%s",
			showTables(got), showTables(third))
	}
}

// copyTree copies a directory tree, for a crash image that starts from the
// local disk the recorded run left behind.
func copyTree(t *testing.T, from, into string) {
	t.Helper()
	if _, err := os.Stat(from); errors.Is(err, fs.ErrNotExist) {
		return
	}
	err := filepath.WalkDir(from, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(from, path)
		if err != nil {
			return err
		}
		target := filepath.Join(into, rel)
		if entry.IsDir() {
			return os.MkdirAll(target, 0o777)
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		return os.WriteFile(target, data, 0o666)
	})
	if err != nil {
		t.Fatalf("copy the operator state of the recorded run: %v", err)
	}
}

// countRunFiles counts the run files a spine left under dir.
func countRunFiles(t *testing.T, dir string) int {
	t.Helper()
	runs := 0
	err := filepath.WalkDir(dir, func(_ string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if !entry.IsDir() && strings.HasSuffix(entry.Name(), ".run") {
			runs++
		}
		return nil
	})
	if err != nil {
		t.Fatalf("walk %s: %v", dir, err)
	}
	return runs
}

// checkLineageCovers checks the invariant the lineage write exists for:
// every version a table's log holds, written by an epoch, has the record
// of what that epoch read. It is a crash-image check, so it runs before
// any recovery.
//
// A table that reads no source directly keeps no records, and an epoch
// that read nothing writes none; both show up as a table with no records
// at all, which is not a failure.
func checkLineageCovers(t *testing.T, lake *lake, tables []string) {
	t.Helper()
	for _, name := range tables {
		location := plan.TableLocation(lake.storage, name)
		epochs, err := table.LineageEpochs(t.Context(), location)
		if err != nil || len(epochs) == 0 {
			continue // no lineage for this table; nothing to check
		}
		have := map[uint64]bool{}
		for _, epoch := range epochs {
			have[epoch] = true
		}
		commits, err := table.Log(t.Context(), location)
		if err != nil {
			t.Fatalf("table %s: read the log: %v", name, err)
		}
		oldest := epochs[0]
		for _, commit := range commits {
			// Records expire from the bottom with the log; only check the
			// stretch the table still has records for.
			if commit.Epoch < oldest || commit.Epoch == 0 || commit.Writer == nil {
				continue
			}
			if !have[commit.Epoch] {
				t.Fatalf("table %s is at version %d from epoch %d, but no lineage record says what that epoch read:"+
					" the write is not ordered before the commit", name, commit.Version, commit.Epoch)
			}
		}
	}
}
