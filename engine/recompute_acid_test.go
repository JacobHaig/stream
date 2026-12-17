package engine

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"

	dyn "github.com/uhstray-io/stream"
	"github.com/uhstray-io/stream/internal/crashfs"
	"github.com/uhstray-io/stream/plan"
	"github.com/uhstray-io/stream/storage"
	"github.com/uhstray-io/stream/table"
)

// A crash around a recompute that runs in pieces.
//
// Either the recompute itself is cut off at one of its writes, or the epoch
// before it is, and the recompute then supersedes an epoch that some of the
// tables have and the pipeline does not. The tables it keeps, those it
// recomputes and the one that takes in only new data must each count that
// epoch's rows once, and so must the two quarantine tables, which commit
// apart from their tables.
//
// The landing folder is not part of the image and keeps its URL. The URL is
// in the source's fingerprint, so a folder that moved would have every
// table recomputed, and no table would be kept.

// recomputeDays are the files of the three epochs.
func recomputeDays() [][]string {
	return [][]string{largeRecords(1, 20), largeRecords(21, 40), largeRecords(61, 15)}
}

// ran is one run that ended well: its definition, and how many files there
// were.
type ran struct {
	revised revision
	days    int
}

func TestRecomputeCrashMatrix(t *testing.T) {
	// Small enough that every table is compared in parts, and large enough
	// that the epoch has not hundreds of writes to crash at.
	setRecompute(t, 20, 6<<10)
	for _, which := range whichRevisions {
		for _, cut := range []struct {
			name     string
			recorded revision
		}{{"cut_off", which.next}, {"supersedes", firstRevision}} {
			t.Run(which.name+"_"+cut.name, func(t *testing.T) {
				recomputeMatrix{define: revisedPipeline, tables: revisedTables, days: recomputeDays()}.run(t, cut.recorded, which.next)
			})
		}
	}
}

// TestNewDataOnlyAfterAHalfCommittedRecompute: a recompute is cut off when
// some tables have it, and the next start has a definition that gives
// silver new data only. The plan of the recompute does not know of that, so
// replaying it would rewrite the rows silver is to keep.
func TestNewDataOnlyAfterAHalfCommittedRecompute(t *testing.T) {
	setRecompute(t, 20, 6<<10)
	keepsFrom := func(next *revision) { next.where, next.small, next.keeps = keptRevised.where, keptRevised.small, true }
	t.Run("another_definition", func(t *testing.T) {
		recomputeMatrix{define: revisedPipeline, tables: revisedTables, days: recomputeDays()}.run(t, allRevised, allRevised.with(keepsFrom))
	})
	// Here the recompute is due to the source alone.
	for _, shape := range keptShapes {
		t.Run("widened_"+shape.name, func(t *testing.T) {
			recomputeMatrix{define: shape.define, tables: shape.tables, days: growths[0].days()}.run(t, firstRevision, keptRevised)
		})
	}
}

// recomputeMatrix is the pipeline a crash matrix runs, and the files of its
// three epochs.
type recomputeMatrix struct {
	define func(testLake *lake, bound int64, revised revision) *dyn.Pipeline
	tables []string
	days   [][]string
}

func (matrix recomputeMatrix) run(t *testing.T, recorded, next revision) {
	days, define, tables := matrix.days, matrix.define, matrix.tables
	landing := memURL("landing")
	on := func(t *testing.T, store *crashfs.Store, files int) *lake {
		testLake := crashLake(t, store, files)
		testLake.landing = landing
		return testLake
	}
	// clean is what the runs that ended well leave when nothing crashes.
	// What a new_data_only table holds depends on all of them.
	known := map[string]map[string]map[string]int64{}
	clean := func(runs ...ran) map[string]map[string]int64 {
		key := fmt.Sprint(runs)
		if known[key] == nil {
			reference := newLake(t)
			for _, one := range runs {
				for reference.files < one.days {
					reference.drop(days[reference.files]...)
				}
				reference.mustRun(define(reference, wholeBound, one.revised))
			}
			known[key] = snap(t, reference, tables)
		}
		return known[key]
	}

	store := crashfs.New()
	recording := on(t, store, 0)
	recording.drop(days[0]...)
	recording.mustRun(define(recording, largeBound, firstRevision))
	recording.drop(days[1]...)
	mark := store.Mark()
	recording.mustRun(define(recording, largeBound, recorded))
	before, after := clean(ran{firstRevision, 1}), clean(ran{firstRevision, 1}, ran{recorded, 2})
	if got := snap(t, recording, tables); !sameTables(got, after) {
		t.Fatalf("the recorded run left:%s\nwant:%s", showTables(got), showTables(after))
	}

	// recoverFrom runs the new definition on what a crash left, and checks
	// it. cut is the definition of the run that crashed, whose epoch can be
	// committed all the same.
	recoverFrom := func(t *testing.T, crashed *lake, cut revision, options ...Option) {
		t.Helper()
		runs := []ran{{firstRevision, 1}}
		if committedEpoch(t, crashed, "revised") > 1 {
			runs = append(runs, ran{cut, 2})
		}
		crashed.mustRun(define(crashed, largeBound, next), options...)
		if got, want := snap(t, crashed, tables), clean(append(runs, ran{next, 2})...); !sameTables(got, want) {
			t.Fatalf("recovered:%s\nwant:%s", showTables(got), showTables(want))
		}
		checkpoint := committedEpoch(t, crashed, "revised")
		for name, epoch := range lastEpochs(t, crashed, "revised", tables) {
			if epoch > checkpoint {
				t.Fatalf("%s is at epoch %d, past the checkpoints' %d", name, epoch, checkpoint)
			}
		}
		// The pipeline still works, with the state the recompute left.
		crashed.drop(days[2]...)
		defer crashed.remove(crashed.files)
		crashed.mustRun(define(crashed, largeBound, next))
		if got, want := snap(t, crashed, tables), clean(append(runs, ran{next, 2}, ran{next, 3})...); !sameTables(got, want) {
			t.Fatalf("after one more epoch:%s\nwant:%s", showTables(got), showTables(want))
		}
	}

	seen := map[string]bool{}
	images, halves := 0, 0
	for at := mark; at <= store.Len(); at++ {
		for _, model := range []crashfs.Model{crashfs.Kill, crashfs.PowerLoss} {
			image := store.Image(at, model, false)
			if digest := imageDigest(image); seen[digest] {
				continue
			} else {
				seen[digest] = true
			}
			images++
			name := nameAt(at-mark, model)
			left := snap(t, on(t, image, 2), tables)
			for table, rows := range left {
				if !maps.Equal(rows, before[table]) && !maps.Equal(rows, after[table]) {
					t.Fatalf("%s: %s is neither the old epoch nor the new one: %v", name, table, sorted(rows))
				}
			}
			isHalf := committedEpoch(t, on(t, image, 2), "revised") == 1 && !sameTables(left, before)
			again, second := journaled(t, image), journaled(t, image) // a recovery changes the image it runs on
			t.Run(name, func(t *testing.T) { recoverFrom(t, on(t, image, 2), recorded) })
			if !isHalf {
				continue
			}
			// Some tables have the epoch. The recovery fails too, once its
			// own tables are committed, and is tried again.
			halves++
			t.Run(name+"_fails_once", func(t *testing.T) {
				failed := false
				recoverFrom(t, on(t, again, 2), recorded, Retries(1), withHook(func(_ string, point hookPoint, _ uint64) error {
					if failed || point != hookAfterTables {
						return nil
					}
					failed = true
					return errCrash
				}))
			})
			// And the first time it is also cut off at each of its writes.
			if halves > 1 {
				continue
			}
			start := second.Mark()
			on(t, second, 2).mustRun(define(on(t, second, 2), largeBound, next))
			for then := start; then <= second.Len(); then++ {
				twice := second.Image(then, crashfs.PowerLoss, false)
				if digest := imageDigest(twice); seen[digest] {
					continue
				} else {
					seen[digest] = true
				}
				t.Run(fmt.Sprintf("%s_then_%d", name, then-start), func(t *testing.T) { recoverFrom(t, on(t, twice, 2), next) })
			}
		}
	}
	t.Logf("%d images of %d writes, %d with the epoch in some tables only", images, store.Len()-mark, halves)
	if halves == 0 {
		t.Fatal("no crash left the epoch in some tables only, so nothing is proved about them")
	}
}

// imageDigest tells images apart by what recovery reads of them. It leaves
// out the lease, the event log, the hint of a table's last version and the
// data files that no log names.
func imageDigest(image *crashfs.Store) string {
	digest := sha256.New()
	objects := image.Objects()
	named := strings.Builder{}
	for key, content := range objects {
		if strings.Contains(key, "/_log/") {
			named.Write(content)
		}
	}
	for _, key := range slices.Sorted(maps.Keys(objects)) {
		_, file, isData := strings.Cut(key, "/data/")
		if strings.Contains(key, "/_lease/") || strings.Contains(key, "/"+eventsDir) || strings.HasSuffix(key, "/_last") ||
			(isData && !strings.Contains(named.String(), file)) {
			continue
		}
		fmt.Fprintf(digest, "%s %d\n", key, len(objects[key]))
		digest.Write(objects[key])
	}
	return string(digest.Sum(nil))
}

// journaled returns a store that holds what the image holds, and can give
// images of what is written to it next.
func journaled(t *testing.T, image *crashfs.Store) *crashfs.Store {
	t.Helper()
	store := crashfs.New()
	bucket, err := storage.Open(t.Context(), store.URL(""))
	if err != nil {
		t.Fatal(err)
	}
	for key, content := range image.Objects() {
		if err := bucket.Put(t.Context(), key, bytes.NewReader(content)); err != nil {
			t.Fatal(err)
		}
	}
	return store
}

// TestRecomputeWithoutTheCommittedVersion: a kept table is ahead of the
// pipeline, and its log no longer says what it held at the last committed
// epoch. Which of its rows the recompute reads again cannot be told, so the
// recompute fails and leaves every table as it was.
func TestRecomputeWithoutTheCommittedVersion(t *testing.T) {
	smallRecompute(t)
	testLake := newLake(t)
	testLake.drop(largeRecords(1, 20)...)
	testLake.mustRun(revisedPipeline(testLake, largeBound, firstRevision))
	testLake.drop(largeRecords(21, 40)...)
	if _, err := testLake.run(revisedPipeline(testLake, largeBound, firstRevision), Retries(0), hookAt(hookAfterTables, permanent(errCrash))); err == nil {
		t.Fatal("the epoch did not fail")
	}
	location := plan.TableLocation(testLake.storage, "bronze")
	if _, err := table.Checkpoint(t.Context(), location); err != nil {
		t.Fatal(err)
	}
	if _, err := table.CleanLog(t.Context(), location, table.Retention(0), table.AllowShortRetention()); err != nil {
		t.Fatal(err)
	}
	before := snap(t, testLake, revisedTables)
	_, err := testLake.run(revisedPipeline(testLake, largeBound, silverRevised), Retries(0))
	if err == nil || !strings.Contains(err.Error(), "older than the retention period") || !strings.Contains(err.Error(), "bronze") {
		t.Fatalf("the recompute ended with %v", err)
	}
	if got := snap(t, testLake, revisedTables); !sameTables(got, before) {
		t.Fatalf("the refused recompute changed a table:%s\nwant:%s", showTables(got), showTables(before))
	}
}
