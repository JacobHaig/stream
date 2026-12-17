package engine

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"testing"

	dyn "github.com/uhstray-io/stream"
	"github.com/uhstray-io/stream/internal/crashfs"
	"github.com/uhstray-io/stream/plan"
	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/source/files"
	"github.com/uhstray-io/stream/storage"
)

// The crash matrix of a changed definition. The matrix in acid_test.go
// runs the same definition again after the crash. Here the next process
// has another one, and it crashes too.
//
// The landing folder stays out of the crash store and keeps its URL. The
// URL is part of a source's fingerprint, so a folder that moved with the
// image would have every table recomputed, and nothing would be tested
// about the tables a recompute keeps.

// redefineCase names the definitions of the runs in a row: the first runs
// before the crash, the second is the one that crashes, the third recovers
// and crashes again, and the fourth recovers from that.
type redefineCase struct {
	name   string
	def    func(lake *lake, edit string) *dyn.Pipeline
	edits  [4]string
	tables []string
	// idle leaves out the input of the crashed run, so that only the
	// change of definition gives it something to do.
	idle bool
	// drops says that the recovery drops a column the crashed run added.
	// That is a breaking change once the crashed run committed.
	drops bool
	// days is the input, redefineDays if nil.
	days [][]string
}

// auditedTiers is bronze, and a silver table whose rule is the edit and
// quarantines what breaks it. With no edit it has no rule.
func auditedTiers(lake *lake, rule string) *dyn.Pipeline {
	pipeline := dyn.NewPipeline("audited", dyn.Storage(lake.storage))
	pipeline.StreamingTable("bronze", pipeline.ReadFiles("raw", lake.landing, dyn.JSON),
		dyn.Expect("small", "amount < 9", dyn.Quarantine))
	pipeline.StreamingTable("silver", pipeline.ReadTable("bronze").Select("id", "amount"),
		dyn.Expect("large", rule, dyn.Quarantine))
	return pipeline
}

// piecewiseTiers is auditedTiers over a file that is read in pieces, so
// that an ordinary epoch runs as a split one.
func piecewiseTiers(lake *lake, rule string) *dyn.Pipeline {
	pipeline := dyn.NewPipeline("audited", dyn.Storage(lake.storage))
	source := files.Rows("raw", lake.landing, files.JSON, files.MemoryBound(largeBound))
	pipeline.StreamingTable("bronze", pipeline.FromSource(source), dyn.Expect("has_user", "user IS NOT NULL", dyn.Quarantine))
	pipeline.StreamingTable("silver", pipeline.ReadTable("bronze").Select("id", "amount"),
		dyn.Expect("large", rule, dyn.Quarantine))
	return pipeline
}

// widerTiers is tiers, with one column more in silver when edit is a sum.
func widerTiers(lake *lake, edit string) *dyn.Pipeline {
	if !strings.Contains(edit, "+") {
		return tiers(lake, edit)
	}
	pipeline := dyn.NewPipeline("tiers", dyn.Storage(lake.storage))
	pipeline.StreamingTable("bronze", pipeline.ReadFiles("raw", lake.landing, dyn.JSON))
	pipeline.StreamingTable("silver", pipeline.ReadTable("bronze").SelectExpr("id", "amount", edit+" AS extra"))
	return pipeline
}

func redefineCases() []redefineCase {
	plain := func(lake *lake, edit string) *dyn.Pipeline { return tiers(lake, edit) }
	kept := []string{"bronze", "silver"}
	policy := []string{"bronze", "silver", "gold"}
	held := []string{"bronze", "bronze_quarantine", "silver", "silver_quarantine"}
	return []redefineCase{
		{name: "epoch_then_change", def: plain, tables: kept, edits: [4]string{"", "", "amount > 5", "amount > 5"}},
		{name: "change_then_another", def: plain, tables: kept, edits: [4]string{"", "amount > 5", "amount > 8", "amount > 8"}},
		{name: "change_then_back", def: plain, tables: kept, edits: [4]string{"", "amount > 5", "", ""}},
		{name: "change_then_back_idle", def: plain, tables: kept, edits: [4]string{"", "amount > 5", "", ""}, idle: true},
		{name: "another_then_back", def: plain, tables: kept, edits: [4]string{"", "amount > 5", "amount > 8", ""}},
		{name: "new_data_only", def: policyTiers, tables: policy, edits: [4]string{"", "amount > 5", "amount > 8", "amount > 8"}},
		{name: "new_data_only_back", def: policyTiers, tables: policy, edits: [4]string{"", "amount > 5", "", ""}},
		{name: "quarantine", def: auditedTiers, tables: held, edits: [4]string{"amount > 1", "amount > 5", "amount > 4", "amount > 4"}},
		{name: "quarantine_back", def: auditedTiers, tables: held, edits: [4]string{"amount > 1", "amount > 5", "amount > 1", "amount > 1"}},
		{name: "pieces_back", def: piecewiseTiers, tables: held, edits: [4]string{"amount > 1", "amount > 5", "amount > 1", "amount > 1"},
			days: [][]string{largeRecords(1, 9), largeRecords(10, 20), {largeRecord(90, 2), largeRecord(91, 13)}}},
		{name: "column_added_then_back", def: widerTiers, tables: kept, edits: [4]string{"", "amount + 1", "", ""}, drops: true},
		{name: "column_added_then_filter", def: widerTiers, tables: kept, edits: [4]string{"", "amount + 1", "amount > 5", "amount > 5"}, drops: true},
	}
}

var redefineDays = [][]string{
	{`{"id":1,"amount":10}`, `{"id":2,"amount":3}`},
	{`{"id":3,"amount":8}`, `{"id":4,"amount":7}`, `{"id":5,"amount":2}`},
	{`{"id":6,"amount":6}`, `{"id":7,"amount":12}`},
}

func TestRedefineCrashMatrix(t *testing.T) {
	for _, testCase := range redefineCases() {
		t.Run(testCase.name, func(t *testing.T) { runRedefineMatrix(t, testCase) })
	}
}

// step is one run that committed: the definition it had and how many days
// had landed.
type step struct {
	edit string
	days int
}

func runRedefineMatrix(t *testing.T, testCase redefineCase) {
	input := testCase.days
	if input == nil {
		input = redefineDays
	}
	landing := memURL("landing")
	on := func(t *testing.T, store *crashfs.Store, files int) *lake {
		lake := crashLake(t, store, files)
		lake.landing = landing
		return lake
	}
	// clean is what the runs that committed leave when nothing crashes.
	// A new_data_only table depends on all of them, not only the last.
	known := map[string]map[string]map[string]int64{}
	clean := func(steps ...step) map[string]map[string]int64 {
		key := fmt.Sprint(steps)
		if _, done := known[key]; !done {
			ref := newLake(t)
			for _, one := range steps {
				for ref.files < one.days {
					ref.drop(input[ref.files]...)
				}
				ref.mustRun(testCase.def(ref, one.edit))
			}
			known[key] = snap(t, ref, testCase.tables)
		}
		return known[key]
	}

	rec := crashfs.New()
	lake := on(t, rec, 0)
	lake.drop(input[0]...)
	lake.mustRun(testCase.def(lake, testCase.edits[0]))
	pipeline := testCase.def(lake, testCase.edits[0]).Name()
	first := []step{{testCase.edits[0], 1}}
	days := 1
	if !testCase.idle {
		lake.drop(input[1]...)
		days = 2
	}
	mark := rec.Mark()
	lake.mustRun(testCase.def(lake, testCase.edits[1]))

	models := []crashfs.Model{crashfs.Kill, crashfs.PowerLoss}
	seen := map[string]bool{}
	half := 0 // images with an epoch some tables had and the checkpoints did not
	for at := mark; at <= rec.Len(); at++ {
		for _, model := range models {
			image := rec.Image(at, model, false)
			if !isNew(seen, image) {
				continue
			}
			img := rerecorded(t, image)
			crashed := on(t, img, days)
			name := fmt.Sprintf("at %d %s", at-mark, model)
			steps, held := first, snap(t, crashed, testCase.tables)
			committed := committedEpoch(t, crashed, pipeline) > 1
			if committed {
				steps = append(steps[:1:1], step{testCase.edits[1], days})
			} else if !sameTables(held, clean(first...)) {
				half++
			}
			if committed && testCase.drops {
				if _, err := crashed.run(testCase.def(crashed, testCase.edits[2])); err == nil || !strings.Contains(err.Error(), "full refresh needed") {
					t.Fatalf("%s: the dropped column was not refused: %v", name, err)
				}
				if got := snap(t, crashed, testCase.tables); !sameTables(got, held) {
					t.Fatalf("%s: a refused change wrote rows", name)
				}
				continue
			}

			// The recovery, recorded, and then crashed at every write.
			again, seenAgain := img.Mark(), map[string]bool{}
			crashed.mustRun(testCase.def(crashed, testCase.edits[2]))
			recovered := append(steps[:len(steps):len(steps)], step{testCase.edits[2], days})
			checkRedefined(t, name, testCase, crashed, testCase.edits[2], clean(recovered...))
			for then := again; then <= img.Len(); then++ {
				for _, model := range models {
					image := img.Image(then, model, false)
					if !isNew(seenAgain, image) {
						continue
					}
					second := on(t, image, days)
					name := fmt.Sprintf("%s, recovery at %d %s", name, then-again, model)
					done := steps
					if committedEpoch(t, second, pipeline) > uint64(len(steps)) {
						done = recovered
					}
					second.mustRun(testCase.def(second, testCase.edits[3]))
					checkRedefined(t, name, testCase, second, testCase.edits[3],
						clean(append(done[:len(done):len(done)], step{testCase.edits[3], days})...))
				}
			}

			// The pipeline still works: one more epoch of new data.
			crashed.drop(input[days]...)
			crashed.mustRun(testCase.def(crashed, testCase.edits[2]))
			checkRedefined(t, name+", next epoch", testCase, crashed, testCase.edits[2],
				clean(append(recovered[:len(recovered):len(recovered)], step{testCase.edits[2], days + 1})...))
			crashed.remove(crashed.files)
			if t.Failed() {
				t.Fatalf("the crashed epoch wrote:\n%s", rec.Trace(mark, rec.Len()))
			}
		}
	}
	if half == 0 {
		t.Fatal("no crash left an epoch half committed; the matrix proved nothing")
	}
}

// isNew reports whether no image in seen holds the same objects, leaving
// out those that recovery does not read: the lease, the event log and the
// hint of a table's last version.
func isNew(seen map[string]bool, image *crashfs.Store) bool {
	digest := sha256.New()
	objects := image.Objects()
	for _, key := range slices.Sorted(maps.Keys(objects)) {
		if strings.Contains(key, "/_lease/") || strings.Contains(key, "/"+eventsDir) || strings.HasSuffix(key, "/_last") {
			continue
		}
		fmt.Fprintf(digest, "%s %d\n", key, len(objects[key]))
		digest.Write(objects[key])
	}
	sum := string(digest.Sum(nil))
	known := seen[sum]
	seen[sum] = true
	return !known
}

// rerecorded returns a store with the objects of img in its journal, so
// that an image can be taken of what is written to it next.
func rerecorded(t *testing.T, img *crashfs.Store) *crashfs.Store {
	t.Helper()
	store := crashfs.New()
	bucket, err := storage.Open(t.Context(), store.URL(""))
	if err != nil {
		t.Fatal(err)
	}
	for key, data := range img.Objects() {
		if err := bucket.Put(t.Context(), key, bytes.NewReader(data)); err != nil {
			t.Fatal(err)
		}
	}
	return store
}

// checkRedefined checks the rows of every table, and that the checkpoints
// name the definition and the epoch the tables really hold.
func checkRedefined(t *testing.T, name string, testCase redefineCase, lake *lake, edit string, want map[string]map[string]int64) {
	t.Helper()
	got := snap(t, lake, testCase.tables)
	for _, table := range testCase.tables {
		if !maps.Equal(got[table], want[table]) {
			t.Errorf("%s: %s = %v,\n want %v", name, table, sorted(got[table]), sorted(want[table]))
		}
	}
	pipeline := testCase.def(lake, edit)
	checkpoint, err := ReadCheckpoint(t.Context(), lake.ckpt, pipeline.Name())
	if err != nil {
		t.Fatal(err)
	}
	if checkpoint.Pending {
		t.Errorf("%s: epoch %d is still planned", name, checkpoint.PendingEpoch)
	}
	for table, epoch := range lastEpochs(t, lake, pipeline.Name(), testCase.tables) {
		if epoch > checkpoint.Epoch {
			t.Errorf("%s: %s is at epoch %d, the checkpoints at %d", name, table, epoch, checkpoint.Epoch)
		}
	}
	log, err := openCheckpoints(t.Context(), lake.ckpt, pipeline.Name())
	if err != nil {
		t.Fatal(err)
	}
	commit, err := log.readCommit(t.Context(), checkpoint.Epoch)
	if err != nil {
		t.Fatal(err)
	}
	prog, err := pipeline.Compile(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	stored := commit.dynamicTables()
	for _, info := range prog.Tables() {
		if stored[info.Name].Fingerprint != info.Fingerprint {
			t.Errorf("%s: the checkpoint of %s names another definition:\n%s", name, info.Name, stored[info.Name].Definition)
		}
	}
}

// TestEpochPlannedWithoutADefinition: an offset record written before the
// definition was kept does not say who planned it. It is superseded, also
// by the definition that planned it, and nothing is written twice.
func TestEpochPlannedWithoutADefinition(t *testing.T) {
	lake := newLake(t)
	lake.drop(redefineDays[0]...)
	lake.mustRun(tiers(lake, ""))
	lake.drop(redefineDays[1]...)
	if _, err := lake.run(tiers(lake, ""), Retries(0), hookAt(hookAfterTables, permanent(fmt.Errorf("crash")))); err == nil {
		t.Fatal("the hook did not fail the run")
	}
	bucket, err := storage.Open(t.Context(), lake.ckpt+"/tiers")
	if err != nil {
		t.Fatal(err)
	}
	log := checkpoints{bucket}
	planned, found, err := log.readOffsets(t.Context(), 2)
	if err != nil || !found || planned.Definition == "" {
		t.Fatalf("the plan of epoch 2 = %+v, %v, %v, want one with a definition", planned, found, err)
	}
	planned.Definition = ""
	data, err := json.Marshal(planned)
	if err != nil {
		t.Fatal(err)
	}
	if err := log.b.Put(t.Context(), epochKey(offsetsDir, 2, ".json"), bytes.NewReader(data)); err != nil {
		t.Fatal(err)
	}
	lake.mustRun(tiers(lake, ""))
	if epoch := committedEpoch(t, lake, "tiers"); epoch != 3 {
		t.Errorf("recovered in epoch %d, want 3, which supersedes epoch 2", epoch)
	}
	sameAs(t, lake, tiersAt(""), "bronze", "silver")
}

// rowSink is an extra sink of a dynamic table. It keeps what it was given,
// once per epoch, and fails its next commit when told to.
type rowSink struct {
	lock   sync.Mutex
	epochs map[uint64]bool
	rows   map[string]int64
	fail   error
}

func (sink *rowSink) Name() string { return "export" }

func (sink *rowSink) Commit(_ context.Context, epoch uint64, delta plan.Batch) error {
	sink.lock.Lock()
	defer sink.lock.Unlock()
	if failure := sink.fail; failure != nil {
		sink.fail = nil
		return failure
	}
	if sink.epochs[epoch] {
		return nil
	}
	sink.epochs[epoch] = true
	for _, change := range delta.Rows {
		key := renderValues(change.Row)
		sink.rows[key] += change.Weight
		if sink.rows[key] == 0 {
			delete(sink.rows, key)
		}
	}
	return nil
}

func renderValues(stored row.Row) string {
	var parts []string
	for _, value := range stored.All() {
		parts = append(parts, value.String())
	}
	return strings.Join(parts, " ")
}

// TestSupersededEpochReachesTheSinks: a table commits an epoch, its sink
// does not, and the definition changes. The sink must end with the rows of
// the table all the same.
func TestSupersededEpochReachesTheSinks(t *testing.T) {
	for _, edits := range [][3]string{{"", "", "amount > 5"}, {"", "amount > 5", ""}, {"", "amount > 5", "amount > 8"}} {
		lake := newLake(t)
		sink := &rowSink{epochs: map[uint64]bool{}, rows: map[string]int64{}}
		exported := func(edit string) Pipeline {
			built, err := tiers(lake, edit).Plan()
			if err != nil {
				t.Fatal(err)
			}
			for _, table := range built.Tables {
				if table.Name == "silver" {
					table.Sinks = append(table.Sinks, sink)
				}
			}
			return FromPlan(built)
		}
		lake.drop(redefineDays[0]...)
		lake.mustRun(exported(edits[0]))
		lake.drop(redefineDays[1]...)
		sink.fail = permanent(fmt.Errorf("the sink is down"))
		if _, err := lake.run(exported(edits[1])); err == nil {
			t.Fatal("the run with a failing sink succeeded")
		}
		lake.mustRun(exported(edits[2]))

		want := map[string]int64{}
		_, stored, err := defaultTables.snapshot(t.Context(), plan.TableLocation(lake.storage, "silver"))
		if err != nil {
			t.Fatal(err)
		}
		for _, change := range stored {
			want[renderValues(change.Row)] += change.Weight
		}
		if !maps.Equal(sink.rows, want) {
			t.Errorf("%q: the sink holds %v, its table %v", edits, sorted(sink.rows), sorted(want))
		}
		sameAs(t, lake, tiersAt(edits[2]), "bronze", "silver")
	}
}
