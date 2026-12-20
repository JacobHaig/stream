package engine

import (
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/url"
	"runtime"
	"runtime/metrics"
	"strings"
	"sync"
	"testing"
	"time"

	dyn "github.com/uhstray-io/stream"
	"github.com/uhstray-io/stream/plan"
	"github.com/uhstray-io/stream/source/files"
	"github.com/uhstray-io/stream/storage"
)

// A recompute reads the history of its sources and the contents of the
// tables it keeps a piece at a time, and adds up what each table gains in
// parts (recompute.go). These tests hold it to the same recompute with
// everything held at once, and where no table keeps rows of an older
// definition, to a run from scratch. The crash matrix of the same epochs is
// in recompute_acid_test.go.

// smallRecompute makes a recompute take many small pieces and parts, until
// the test ends. (Not for a parallel test.)
func smallRecompute(t *testing.T) {
	t.Helper()
	setRecompute(t, 7, 2<<10)
}

func setRecompute(t *testing.T, chunk int, hold int64) {
	t.Helper()
	oldChunk, oldHold := recomputeChunk, stageHold
	recomputeChunk, stageHold = chunk, hold
	t.Cleanup(func() { recomputeChunk, stageHold = oldChunk, oldHold })
}

// revision is one definition of revisedPipeline.
type revision struct {
	// rule is what bronze asks of a row, else it is held back. Changing it
	// changes every table.
	rule string
	// where filters silver, and small is its rule. Changing them leaves
	// bronze and people as they are.
	where, small string
	// keeps says that silver takes a change for new data only.
	keeps bool
	// twice adds a column to silver that nothing reads: gold and joined
	// keep their rows and state (ADR-0035).
	twice bool
}

var firstRevision = revision{rule: "user IS NOT NULL", where: "amount > 1", small: "amount < 9"}

func (revised revision) with(change func(*revision)) revision {
	change(&revised)
	return revised
}

var (
	// silverRevised recomputes silver and what reads it, and keeps bronze
	// and people. joined then reads a kept table that took rows out.
	silverRevised = firstRevision.with(func(next *revision) { next.where, next.small = "amount > 3", "amount < 8" })
	// allRevised recomputes every table.
	allRevised = firstRevision.with(func(next *revision) { next.rule = "user IS NOT NULL AND amount > 0" })
	// keptRevised changes silver for new data, and recomputes gold.
	keptRevised = silverRevised.with(func(next *revision) { next.keeps = true })
	// twiceRevised adds a column to silver, and keeps the tables below it.
	twiceRevised = firstRevision.with(func(next *revision) { next.twice = true })
)

// revisedPipeline has a table whose rows pass straight through, one that
// filters them, aggregates that retract, a table that keeps the latest row
// of a key, and a join of the last two. Two tables hold rows back.
func revisedPipeline(lake *lake, bound int64, revised revision) *dyn.Pipeline {
	pipeline := dyn.NewPipeline("revised", dyn.Storage(lake.storage))
	source := files.Rows("raw", lake.landing, files.JSON, files.MemoryBound(bound))
	pipeline.StreamingTable("bronze", pipeline.FromSource(source), dyn.Expect("good", revised.rule, dyn.Quarantine))
	options := []dyn.TableOption{dyn.Expect("small", revised.small, dyn.Quarantine), dyn.Gate("one_per_id", "unique(id)", dyn.FailUpdate)}
	if revised.keeps {
		options = append(options, dyn.RefreshPolicy(dyn.RefreshNewDataOnly))
	}
	columns := []string{"id", "user", "amount"}
	if revised.twice {
		columns = append(columns, "amount * 2 AS twice")
	}
	pipeline.StreamingTable("silver", pipeline.ReadTable("bronze").SelectExpr(columns...).Where(revised.where), options...)
	pipeline.MaterializedView("gold", pipeline.ReadTable("silver").GroupBy("user").
		Agg(dyn.Sum("amount").As("total"), dyn.Count().As("n")))
	pipeline.AutoCDC("people", pipeline.ReadTable("bronze").Select("person", "id", "user"),
		dyn.Keys("person"), dyn.SequenceBy("id"))
	latest := pipeline.ReadTable("people").SelectExpr("person", "user AS lives_with")
	pipeline.MaterializedView("joined", pipeline.ReadTable("gold").Join(latest, "user = lives_with"))
	return pipeline
}

var revisedTables = []string{"bronze", "bronze_quarantine", "silver", "silver_quarantine", "gold", "people", "joined"}

// whichRevisions are the recomputes that read differently: some tables
// kept, none kept, and one that takes in only new data.
var whichRevisions = []struct {
	name string
	next revision
}{{"some", silverRevised}, {"all", allRevised}, {"new_data_only", keptRevised}, {"kept_below", twiceRevised}}

// TestRecomputeInPiecesCommitsWhatOneReadCommits: every table, its
// quarantined rows and what the events say of them are those of a recompute
// that holds its input whole. The new file may also change the kind of a
// column, which recomputes every table whatever else changed.
func TestRecomputeInPiecesCommitsWhatOneReadCommits(t *testing.T) {
	for _, which := range whichRevisions {
		for _, data := range []struct {
			name string
			days [][]string
		}{
			{"new_file", [][]string{largeRecords(1, 80), largeRecords(81, 60)}},
			{"no_new_file", [][]string{largeRecords(1, 140)}},
			{"widened", [][]string{largeRecords(1, 8), largeRecords(9, 100)}},
		} {
			t.Run(which.name+"_"+data.name, func(t *testing.T) {
				recompute := func(bound int64) (*lake, int64) {
					var rounds roundCounter
					testLake := newLake(t)
					testLake.drop(data.days[0]...)
					testLake.mustRun(revisedPipeline(testLake, bound, firstRevision))
					for _, day := range data.days[1:] {
						testLake.drop(day...)
					}
					testLake.mustRun(revisedPipeline(testLake, bound, which.next), rounds.count())
					return testLake, rounds.most.Load()
				}
				whole, wholeRounds := recompute(wholeBound)
				smallRecompute(t)
				pieces, rounds := recompute(largeBound)
				if rounds < 2*wholeRounds || rounds < 8 {
					t.Fatalf("the recompute took %d rounds in pieces and %d whole", rounds, wholeRounds)
				}

				got, want := snap(t, pieces, revisedTables), snap(t, whole, revisedTables)
				for _, name := range revisedTables {
					if len(want[name]) == 0 {
						t.Fatalf("%s is empty, so nothing is compared", name)
					}
				}
				if !sameTables(got, want) {
					t.Fatalf("in pieces:%s\nwant:%s", showTables(got), showTables(want))
				}
				if !which.next.keeps {
					clean := newLake(t)
					for _, day := range data.days {
						clean.drop(day...)
					}
					clean.mustRun(revisedPipeline(clean, wholeBound, which.next))
					if scratch := snap(t, clean, revisedTables); !sameTables(got, scratch) {
						t.Fatalf("recomputed:%s\nfrom scratch:%s", showTables(got), showTables(scratch))
					}
				}
				for name := range got {
					onlyOnce(t, pieces, name)
				}
				sameEvent(t, lastCommit(t, pieces.ckpt, "revised"), lastCommit(t, whole.ckpt, "revised"))
			})
		}
	}
}

// onlyOnce fails if a recompute gave a table more than its one commit.
func onlyOnce(t *testing.T, testLake *lake, name string) {
	t.Helper()
	if version := tableVersion(t, plan.TableLocation(testLake.storage, name)); version > 2 {
		t.Errorf("%s has %d versions after two epochs", name, version)
	}
}

// sameEvent compares what two runs say of an epoch, without what is each
// run's own: how long it took and in how many files it stored its rows.
func sameEvent(t *testing.T, got, want Event) {
	t.Helper()
	if got.Cause != want.Cause || len(got.Tables) != len(want.Tables) {
		t.Fatalf("the epoch is a %s of %d tables, want a %s of %d", got.Cause, len(got.Tables), want.Cause, len(want.Tables))
	}
	for index := range want.Tables {
		gotTable, wantTable := got.Tables[index], want.Tables[index]
		for _, event := range []*TableEvent{&gotTable, &wantTable} {
			event.DurationMS, event.BytesWritten, event.BytesData, event.BytesLog, event.FilesAdded = 0, 0, 0, 0, 0
		}
		if gotText, wantText := fmt.Sprintf("%+v", gotTable), fmt.Sprintf("%+v", wantTable); gotText != wantText {
			t.Errorf("the event of %s is %s,\nwant %s", wantTable.Name, gotText, wantText)
		}
	}
	for index := range want.Sources {
		if got.Sources[index].Rows != want.Sources[index].Rows || got.Sources[index].Bytes != want.Sources[index].Bytes {
			t.Errorf("source %s read %d rows and %d bytes, want %d and %d", want.Sources[index].Name,
				got.Sources[index].Rows, got.Sources[index].Bytes, want.Sources[index].Rows, want.Sources[index].Bytes)
		}
	}
}

// After a recompute the state is that of the new definition: the next epoch
// of new data goes on from it.
func TestTheEpochAfterARecomputeInPieces(t *testing.T) {
	smallRecompute(t)
	for _, which := range whichRevisions {
		t.Run(which.name, func(t *testing.T) {
			after := func(bound int64) map[string]map[string]int64 {
				testLake := newLake(t)
				testLake.drop(largeRecords(1, 60)...)
				testLake.mustRun(revisedPipeline(testLake, bound, firstRevision))
				testLake.mustRun(revisedPipeline(testLake, bound, which.next))
				testLake.drop(largeRecords(61, 70)...)
				testLake.mustRun(revisedPipeline(testLake, bound, which.next))
				if event := lastCommit(t, testLake.ckpt, "revised"); event.Cause == CauseRecompute {
					t.Fatal("the epoch after the recompute is one too")
				}
				return snap(t, testLake, revisedTables)
			}
			if got, want := after(largeBound), after(wholeBound); !sameTables(got, want) {
				t.Fatalf("in pieces:%s\nwant:%s", showTables(got), showTables(want))
			}
		})
	}
}

// TestRecomputeOutputIsTheSameAtAnyGOMAXPROCS: not only the rows but the
// order they are stored in. (Not parallel: it sets GOMAXPROCS.)
func TestRecomputeOutputIsTheSameAtAnyGOMAXPROCS(t *testing.T) {
	smallRecompute(t)
	previous := runtime.GOMAXPROCS(0)
	t.Cleanup(func() { runtime.GOMAXPROCS(previous) })
	for _, which := range whichRevisions {
		var outputs [2]map[string]string
		for index, cores := range []int{1, 8} {
			runtime.GOMAXPROCS(cores)
			testLake := newLake(t)
			testLake.drop(largeRecords(1, 100)...)
			testLake.mustRun(revisedPipeline(testLake, largeBound, firstRevision))
			testLake.drop(largeRecords(101, 60)...)
			testLake.mustRun(revisedPipeline(testLake, largeBound, which.next))
			outputs[index] = map[string]string{}
			for _, name := range revisedTables {
				outputs[index][name] = storedRows(t, plan.TableLocation(testLake.storage, name))
			}
		}
		for _, name := range revisedTables {
			if outputs[0][name] == "" || outputs[0][name] != outputs[1][name] {
				t.Errorf("%s: %s at one core:\n%s\nat eight:\n%s", which.name, name, outputs[0][name], outputs[1][name])
			}
		}
	}
}

// TestRecomputeFailsWhole: a recompute that fails before its first commit
// leaves the tables as they were and no file behind, and one that fails at
// any point ends right when it is tried again, in the same process or in
// the next.
func TestRecomputeFailsWhole(t *testing.T) {
	smallRecompute(t)
	begin := func(t *testing.T) *lake {
		testLake := newLake(t)
		testLake.drop(largeRecords(1, 60)...)
		testLake.mustRun(revisedPipeline(testLake, largeBound, firstRevision))
		testLake.drop(largeRecords(61, 40)...)
		return testLake
	}
	for _, which := range whichRevisions {
		clean := begin(t)
		clean.mustRun(revisedPipeline(clean, largeBound, which.next))
		want := snap(t, clean, revisedTables)
		for _, point := range []hookPoint{hookAfterPiece, hookAfterExec, hookAfterTables, hookAfterState} {
			for _, retries := range []int{0, 1} {
				t.Run(fmt.Sprintf("%s_%s_%d_retries", which.name, point, retries), func(t *testing.T) {
					testLake := begin(t)
					before := snap(t, testLake, revisedTables)
					reached, failed := 0, false
					_, err := testLake.run(revisedPipeline(testLake, largeBound, which.next), Retries(retries),
						withHook(func(_ string, passed hookPoint, _ uint64) error {
							if failed || passed != point {
								return nil
							}
							if reached++; point == hookAfterPiece && reached < 12 {
								return nil
							}
							failed = true
							return errCrash
						}))
					if !failed || (retries > 0) != (err == nil) || (err != nil && !errors.Is(err, errCrash)) {
						t.Fatalf("failed is %v, and the run ended with %v", failed, err)
					}
					if retries == 0 {
						if point == hookAfterPiece || point == hookAfterExec {
							if got := snap(t, testLake, revisedTables); !sameTables(got, before) {
								t.Fatalf("the failed recompute changed a table:%s\nwant:%s", showTables(got), showTables(before))
							}
						}
						testLake.mustRun(revisedPipeline(testLake, largeBound, which.next))
					}
					if got := snap(t, testLake, revisedTables); !sameTables(got, want) {
						t.Fatalf("after the retry:%s\nwant:%s", showTables(got), showTables(want))
					}
					for _, name := range revisedTables {
						onlyOnce(t, testLake, name)
					}
				})
			}
		}
	}
}

// deltaSink is an extra sink that keeps what it is given in each epoch. It
// fails its next commit when told to, before it keeps anything.
type deltaSink struct {
	lock   sync.Mutex
	epochs map[uint64]map[string]int64
	fails  bool
}

func (sink *deltaSink) Name() string { return "deltas" }

func (sink *deltaSink) Commit(_ context.Context, epoch uint64, delta plan.Batch) error {
	sink.lock.Lock()
	defer sink.lock.Unlock()
	if sink.fails {
		sink.fails = false
		return errCrash
	}
	if _, again := sink.epochs[epoch]; again {
		return nil
	}
	given := map[string]int64{}
	for _, change := range delta.Rows {
		given[render(delta.Schema, change.Row)] += change.Weight
	}
	sink.epochs[epoch] = given
	return nil
}

// TestASinkThatFailsDuringARecompute: a table commits before its sinks do,
// so when a sink fails the table has the epoch already. The attempt after
// it must give the sink exactly what it missed. What the table holds by
// then would leave nothing, so the difference is taken with what the epoch
// before left.
func TestASinkThatFailsDuringARecompute(t *testing.T) {
	smallRecompute(t)
	names := []string{"bronze", "silver", "gold", "people", "joined"}
	for _, which := range whichRevisions {
		// run is two epochs, the second a recompute in which the sink of
		// one table fails once. It is tried again in the same process or,
		// as after a crash, in the next.
		run := func(t *testing.T, failing string, retries int) (*lake, map[string]*deltaSink) {
			testLake, sinks := newLake(t), map[string]*deltaSink{}
			for _, name := range names {
				sinks[name] = &deltaSink{epochs: map[uint64]map[string]int64{}}
			}
			exported := func(revised revision) Pipeline {
				built, err := revisedPipeline(testLake, largeBound, revised).Plan()
				if err != nil {
					t.Fatal(err)
				}
				for _, info := range built.Tables {
					info.Sinks = append(info.Sinks, sinks[info.Name])
				}
				return FromPlan(built)
			}
			testLake.drop(largeRecords(1, 60)...)
			testLake.mustRun(exported(firstRevision))
			testLake.drop(largeRecords(61, 40)...)
			if failing != "" {
				sinks[failing].fails = true
			}
			_, err := testLake.run(exported(which.next), Retries(retries))
			if failing != "" && sinks[failing].fails {
				t.Fatalf("the sink of %s was never given the recompute", failing)
			}
			if failing != "" && retries == 0 {
				if !errors.Is(err, errCrash) {
					t.Fatalf("the run with a failing sink ended with %v", err)
				}
				_, err = testLake.run(exported(which.next))
			}
			if err != nil {
				t.Fatal(err)
			}
			return testLake, sinks
		}
		clean, wantSinks := run(t, "", 0)
		want := snap(t, clean, revisedTables)
		for _, failing := range names {
			if len(wantSinks[failing].epochs[2]) == 0 {
				t.Fatalf("%s: the recompute gives %s nothing", which.name, failing)
			}
			for _, retries := range []int{0, 1} {
				t.Run(fmt.Sprintf("%s_%s_%d_retries", which.name, failing, retries), func(t *testing.T) {
					testLake, sinks := run(t, failing, retries)
					if got := snap(t, testLake, revisedTables); !sameTables(got, want) {
						t.Fatalf("after the retry:%s\nwant:%s", showTables(got), showTables(want))
					}
					for _, name := range revisedTables {
						onlyOnce(t, testLake, name)
					}
					for _, name := range names {
						for epoch := uint64(1); epoch <= 2; epoch++ {
							if got, want := sinks[name].epochs[epoch], wantSinks[name].epochs[epoch]; !maps.Equal(got, want) {
								t.Errorf("the sink of %s was given in epoch %d: %v,\nwant %v", name, epoch, sorted(got), sorted(want))
							}
						}
					}
				})
			}
		}
	}
}

// TestARecomputeTriedAgainKeepsItsKeys: a contract's declared key is
// checked against the rows a table held before the epoch. When the tables
// committed and the epoch was tried again, they hold the epoch's own rows
// too, and counting those would find every new key twice. bronze is kept
// or recomputed, silver is recomputed or takes in only new data.
func TestARecomputeTriedAgainKeepsItsKeys(t *testing.T) {
	smallRecompute(t)
	keyed := func(testLake *lake, revised revision) *dyn.Pipeline {
		pipeline := dyn.NewPipeline("keyed", dyn.Storage(testLake.storage))
		source := files.Rows("raw", testLake.landing, files.JSON, files.MemoryBound(largeBound))
		pipeline.StreamingTable("bronze", pipeline.FromSource(source).Where(revised.rule),
			dyn.Contract(dyn.Column("id", dyn.Int).NotNull(), dyn.Column("user", dyn.String), dyn.Column("person", dyn.Int),
				dyn.Column("amount", dyn.Float), dyn.Column("note", dyn.String)), dyn.ContractKeys("id"))
		options := []dyn.TableOption{
			dyn.Contract(dyn.Column("id", dyn.Int).NotNull(), dyn.Column("amount", dyn.Float)), dyn.ContractKeys("id"),
			dyn.Expect("small", revised.small, dyn.Quarantine), dyn.Gate("one_per_id", "unique(id)", dyn.FailUpdate)}
		if revised.keeps {
			options = append(options, dyn.RefreshPolicy(dyn.RefreshNewDataOnly))
		}
		pipeline.StreamingTable("silver", pipeline.ReadTable("bronze").Select("id", "amount").Where(revised.where), options...)
		return pipeline
	}
	// Looser rules, so that the recompute adds rows to every table.
	looser := silverRevised.with(func(next *revision) { next.where, next.small = "amount > 0", "amount < 10" })
	for name, next := range map[string]revision{
		"some": looser, "new_data_only": looser.with(func(next *revision) { next.keeps = true }),
		"all": looser.with(func(next *revision) { next.rule = "user IS NOT NULL OR amount > 3" }),
	} {
		for _, retries := range []int{0, 1} {
			t.Run(fmt.Sprintf("%s_%d_retries", name, retries), func(t *testing.T) {
				testLake := newLake(t)
				testLake.drop(largeRecords(1, 60)...)
				testLake.mustRun(keyed(testLake, firstRevision))
				testLake.drop(largeRecords(61, 40)...)
				failed := false
				_, err := testLake.run(keyed(testLake, next), Retries(retries), withHook(func(_ string, point hookPoint, _ uint64) error {
					if failed || point != hookAfterTables {
						return nil
					}
					failed = true
					return errCrash
				}))
				if !failed || (retries > 0) != (err == nil) {
					t.Fatalf("the run ended with %v", err)
				}
				testLake.mustRun(keyed(testLake, next))

				// The key still guards what comes next.
				testLake.drop(largeRecord(1, 4))
				if _, err := testLake.run(keyed(testLake, next)); err == nil || !strings.Contains(err.Error(), "declared key") {
					t.Fatalf("a key that comes back ended with %v", err)
				}
			})
		}
	}
}

// TestRecomputeHoldsOnlyAPiece: the memory of a recompute does not grow
// with the history it reads or with the tables it compares. The history
// grows 24 times, and the peak may grow by no more than half of the
// difference. A recompute that held what it compares would grow by more
// than the history does.
func TestRecomputeHoldsOnlyAPiece(t *testing.T) {
	registerWeighedStorage()
	setRecompute(t, 1<<9, 512<<10)
	measure := func(t *testing.T, records int, next revision) (peak, size int64) {
		folder := t.TempDir()
		testLake := &lake{t: t, landing: folder + "/landing", storage: "weighed://" + folder + "/lake", ckpt: folder + "/ckpt"}
		testLake.drop(largeRecords(0, records)...)
		define := func(revised revision) *dyn.Pipeline {
			pipeline := dyn.NewPipeline("held", dyn.Storage(testLake.storage))
			source := files.Rows("raw", testLake.landing, files.JSON, files.MemoryBound(64<<10))
			pipeline.StreamingTable("bronze", pipeline.FromSource(source).Where(revised.rule))
			pipeline.StreamingTable("silver", pipeline.ReadTable("bronze").Select("id", "user", "amount", "note").Where(revised.where))
			pipeline.MaterializedView("gold", pipeline.ReadTable("silver").GroupBy("user").Agg(dyn.Sum("amount").As("total")))
			return pipeline
		}
		testLake.mustRun(define(firstRevision))
		peak = weighing.during(func() { testLake.mustRun(define(next)) })
		event := lastCommit(t, testLake.ckpt, "held")
		if event.Cause != CauseRecompute || event.Tables[1].Removed == 0 {
			t.Fatalf("the second run is not the recompute: %+v", event)
		}
		return peak, commitEvents(t, testLake, "held")[0].Sources[0].Bytes
	}
	for _, which := range whichRevisions[:2] {
		next := which.next.with(func(next *revision) { next.where = "amount > 3" })
		t.Run(which.name, func(t *testing.T) {
			smallPeak, smallSize := measure(t, 5_000, next)
			largePeak, largeSize := measure(t, 120_000, next)
			t.Logf("over a history of %d bytes the recompute peaked at %d bytes of heap, over %d at %d",
				smallSize, smallPeak, largeSize, largePeak)
			if grew := largeSize - smallSize; largePeak > smallPeak+grew/2 {
				t.Fatalf("the history grew by %d bytes and the peak heap by %d, so the recompute holds it", grew, largePeak-smallPeak)
			}
		})
	}
}

// heapScale weighs the live heap at the storage calls of a workload. A
// recompute does nothing but allocate while it compares tables, and a
// collection beside it counts what is allocated meanwhile as live, which
// can be most of what it finds (see heapPeak). Here the goroutine that
// weighs is one of the workload's, and those that reach storage wait.
type heapScale struct {
	lock    sync.Mutex
	on      bool
	calls   int
	last    time.Time
	highest uint64
}

var (
	weighing        heapScale
	registerWeighed sync.Once
)

func liveHeap() uint64 {
	runtime.GC()
	sample := []metrics.Sample{{Name: "/gc/heap/live:bytes"}}
	metrics.Read(sample)
	return sample[0].Value.Uint64()
}

// weigh takes a reading every so many calls, and after a while without one:
// a workload that holds everything makes few.
func (scale *heapScale) weigh() {
	scale.lock.Lock()
	defer scale.lock.Unlock()
	if scale.calls++; !scale.on || (scale.calls%25 != 0 && time.Since(scale.last) < 20*time.Millisecond) {
		return
	}
	scale.highest = max(scale.highest, liveHeap())
	scale.last = time.Now()
}

// during returns the most that was live while work ran, above what was live
// before it.
func (scale *heapScale) during(work func()) int64 {
	runtime.GC() // a pool gives up what it holds at the second collection
	idle := liveHeap()
	scale.highest, scale.on = idle, true
	defer func() { scale.on = false }()
	work()
	return int64(scale.highest - idle)
}

// weighedBucket is a local folder that weighs the heap as it is used.
type weighedBucket struct{ storage.Bucket }

func registerWeighedStorage() {
	registerWeighed.Do(func() {
		storage.Register("weighed", func(ctx context.Context, location *url.URL) (storage.Bucket, error) {
			folder, err := storage.Open(ctx, location.Path)
			return weighedBucket{folder}, err
		})
	})
}

func (bucket weighedBucket) Open(ctx context.Context, key string) (io.ReadCloser, error) {
	weighing.weigh()
	return bucket.Bucket.Open(ctx, key)
}

func (bucket weighedBucket) Put(ctx context.Context, key string, content io.Reader) error {
	weighing.weigh()
	return bucket.Bucket.Put(ctx, key, content)
}

// A recompute needs the state of the tables it keeps. If some of it does
// not fit, every table is recomputed instead, and none may start from what
// was restored before the misfit was found.
func TestRecomputeWhenSomeKeptStateDoesNotFit(t *testing.T) {
	smallRecompute(t)
	define := func(testLake *lake, where string) *dyn.Pipeline {
		pipeline := dyn.NewPipeline("kept", dyn.Storage(testLake.storage))
		source := files.Rows("raw", testLake.landing, files.JSON, files.MemoryBound(largeBound))
		bronze := pipeline.StreamingTable("bronze", pipeline.FromSource(source))
		pipeline.MaterializedView("totals", bronze.GroupBy("user").Agg(dyn.Sum("amount").As("total")))
		pipeline.MaterializedView("counts", bronze.GroupBy("person").Agg(dyn.Count().As("n")))
		pipeline.StreamingTable("silver", bronze.Select("id", "amount").Where(where))
		return pipeline
	}
	tables := []string{"bronze", "totals", "counts", "silver"}
	clean := newLake(t)
	clean.drop(largeRecords(1, 60)...)
	clean.drop(largeRecords(61, 40)...)
	clean.mustRun(define(clean, "amount > 3"))
	want := snap(t, clean, tables)
	for _, spoiled := range []string{"", "totals", "counts"} {
		testLake := newLake(t)
		testLake.drop(largeRecords(1, 60)...)
		testLake.mustRun(define(testLake, "amount > 1"))
		testLake.drop(largeRecords(61, 40)...)
		if spoiled != "" {
			spoilState(t, testLake, "kept", spoiled)
		}
		testLake.mustRun(define(testLake, "amount > 3"))
		if got := snap(t, testLake, tables); !sameTables(got, want) {
			t.Fatalf("with the state of %q gone:%s\nwant:%s", spoiled, showTables(got), showTables(want))
		}
	}
}

// spoilState overwrites the state a table was committed with, in epoch 1.
func spoilState(t *testing.T, testLake *lake, pipeline, name string) {
	t.Helper()
	log, err := openCheckpoints(t.Context(), testLake.ckpt, pipeline)
	if err != nil {
		t.Fatal(err)
	}
	manifest, found, err := log.readManifest(t.Context(), 1)
	if err != nil || !found {
		t.Fatalf("read the manifest: %v, %v", found, err)
	}
	bucket, err := storage.Open(t.Context(), testLake.ckpt+"/"+pipeline)
	if err != nil {
		t.Fatal(err)
	}
	spoiled := 0
	for _, node := range manifest.Nodes {
		if node.Table != name {
			continue
		}
		for _, file := range node.Files {
			if err := bucket.Put(t.Context(), nodeKey(file.Epoch, node.ID), strings.NewReader(strings.Repeat("\xff", file.Size))); err != nil {
				t.Fatal(err)
			}
			spoiled++
		}
	}
	if spoiled == 0 {
		t.Fatalf("%s has no state to spoil", name)
	}
}
