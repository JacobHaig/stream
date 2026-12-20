package engine

import (
	"bytes"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"path"
	"slices"
	"strings"
	"testing"
	"time"

	dyn "github.com/uhstray-io/stream"
	"github.com/uhstray-io/stream/internal/crashfs"
	"github.com/uhstray-io/stream/lineage"
	"github.com/uhstray-io/stream/plan"
	"github.com/uhstray-io/stream/storage"
	"github.com/uhstray-io/stream/table"
)

// lineageLake is one streaming table over a landing folder: the smallest
// pipeline whose runtime lineage is worth asking about.
func lineagePipeline(lake *lake) *dyn.Pipeline {
	pipeline := dyn.NewPipeline("ingest", dyn.Storage(lake.storage))
	pipeline.StreamingTable("raw", pipeline.ReadFiles("raw_files", lake.landing, dyn.JSON))
	return pipeline
}

// runOnce runs one pass with a fresh engine, capturing runtime lineage.
func runOnce(t *testing.T, lake *lake, pipeline *dyn.Pipeline) error {
	t.Helper()
	runner := New(testOpts(lake.ckpt, CaptureLineage())...)
	if err := runner.Add(pipeline, Triggered()); err != nil {
		t.Fatal(err)
	}
	return runner.Run(t.Context())
}

// versionsOf reads the runtime lineage of a table of a running lake.
func versionsOf(t *testing.T, lake *lake, pipeline *dyn.Pipeline, name string) []lineage.Version {
	t.Helper()
	versions, err := lineage.Versions(t.Context(), plan.TableLocation(lake.storage, name), lineage.VersionOptions{})
	if err != nil {
		t.Fatalf("lineage.Versions: %v", err)
	}
	return versions
}

// Runtime lineage names each epoch's own files, and only those.
func TestLineagePerVersionFiles(t *testing.T) {
	lake := newLake(t)
	lake.drop(`{"id":1}`)
	if err := runOnce(t, lake, lineagePipeline(lake)); err != nil {
		t.Fatal(err)
	}
	lake.drop(`{"id":2}`)
	if err := runOnce(t, lake, lineagePipeline(lake)); err != nil {
		t.Fatal(err)
	}
	versions, err := lineage.Versions(t.Context(), plan.TableLocation(lake.storage, "raw"), lineage.VersionOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if len(versions) != 2 {
		t.Fatalf("raw has %d versions, want 2", len(versions))
	}
	for index, version := range versions {
		var keys []string
		for _, read := range version.Files() {
			for _, file := range read.Files {
				keys = append(keys, file.Key)
			}
		}
		want := []string{fmt.Sprintf("day-%03d.json", index+1)}
		if !slices.Equal(keys, want) {
			t.Errorf("version %d read %v, want %v", version.Version, keys, want)
		}
		if version.DefinitionFingerprint == "" {
			t.Errorf("version %d has no definition fingerprint", version.Version)
		}
	}
}

// After a crash anywhere in an epoch, including between the offset log and
// the commit log, the replayed epoch contributes its files exactly once.
//
// An epoch's files are a function of the offset range its plan fixed
// before it ran, so a replay of that epoch is the same range, writes the
// same record and names the same files. This is what proves it.
func TestLineageReplayedEpochNamesEachFileOnce(t *testing.T) {
	recorder := crashfs.New()
	lake := crashLake(t, recorder, 0)
	lake.drop(`{"id":1}`)
	if err := runOnce(t, lake, lineagePipeline(lake)); err != nil {
		t.Fatal(err)
	}
	lake.drop(`{"id":2}`)
	landed := lake.files
	mark := recorder.Mark()
	if err := runOnce(t, lake, lineagePipeline(lake)); err != nil {
		t.Fatal(err)
	}
	end := recorder.Len()
	if end == mark {
		t.Fatal("the recorded epoch wrote nothing; the test would prove nothing")
	}
	want := map[string]int{"day-001.json": 1, "day-002.json": 1}
	name, replayed := lineagePipeline(lake).Name(), 0

	for at := mark; at <= end; at++ {
		for _, model := range []crashfs.Model{crashfs.Kill, crashfs.PowerLoss} {
			t.Run(fmt.Sprintf("at_%d_%s", at-mark, model), func(t *testing.T) {
				image := recorder.Image(at, model, false)
				crashed := restartedLake(t, recorder, image, landed)
				checkpoint, err := ReadCheckpoint(t.Context(), crashed.ckpt, name)
				if err != nil {
					t.Fatal(err)
				}
				// The next process replays the epoch that was planned and
				// not committed, exactly as it would after a real crash.
				if err := runOnce(t, crashed, lineagePipeline(crashed)); err != nil {
					t.Fatalf("the run after the crash failed: %v", err)
				}
				if checkpoint.Pending {
					replayed++
					if !hasEvent(t, crashed.ckpt, name, func(event Event) bool {
						return event.Type == EventRecovered && event.Message == "epoch 2 was planned but not committed: replaying it"
					}) {
						t.Error("the run after the crash did not replay epoch 2")
					}
				}
				versions := versionsOf(t, crashed, lineagePipeline(crashed), "raw")
				epochSeen := map[uint64]int64{}
				named := map[string]bool{}
				for _, version := range versions {
					counts := map[string]int{}
					for _, epoch := range version.Epochs {
						if owner, twice := epochSeen[epoch.Epoch]; twice {
							t.Errorf("epoch %d is counted in version %d and version %d",
								epoch.Epoch, owner, version.Version)
						}
						epochSeen[epoch.Epoch] = version.Version
						for _, read := range epoch.Reads {
							if read.Note != "" {
								t.Fatalf("source %s could not name its files: %s", read.Source, read.Note)
							}
							for _, file := range read.Files {
								counts[file.Key]++
								named[file.Key] = true
							}
						}
					}
					for key, count := range counts {
						if count != 1 {
							t.Errorf("version %d names %s %d times, want once", version.Version, key, count)
						}
					}
				}
				for key := range want {
					if !named[key] {
						t.Errorf("after a crash at %d, %s is named by no version", at-mark, key)
					}
				}
			})
		}
	}
	if replayed == 0 {
		t.Error("no crash left epoch 2 planned and not committed")
	}
}

// Runtime lineage lives beside the table and expires with the table's own
// log, not with the pipeline's checkpoints: the checkpoints are pruned
// after a few epochs, while a table keeps its versions for the retention
// period. A version whose commit is gone from the log can no longer be
// given its epochs, so its lineage has nothing left to describe.
func TestLineageExpiresWithTheTable(t *testing.T) {
	lake := newLake(t)
	for range 3 {
		lake.drop(`{"id":1}`)
		if err := runOnce(t, lake, lineagePipeline(lake)); err != nil {
			t.Fatal(err)
		}
	}
	location := plan.TableLocation(lake.storage, "raw")
	read := func() []lineage.Version {
		versions, err := lineage.Versions(t.Context(), location, lineage.VersionOptions{})
		if err != nil {
			t.Fatal(err)
		}
		return versions
	}
	before := read()
	if len(before) != 3 {
		t.Fatalf("raw has %d versions, want 3", len(before))
	}
	for _, version := range before {
		if len(version.Epochs) == 0 || len(version.Epochs[0].Reads) == 0 {
			t.Fatalf("version %d has no reads before the log is cleaned", version.Version)
		}
	}

	// Pruning the checkpoints changes nothing: the records are not there.
	root, err := openBucketForTest(t, lake.ckpt)
	if err != nil {
		t.Fatal(err)
	}
	if err := (checkpoints{root}).prune(t.Context(), 3); err != nil {
		t.Fatal(err)
	}
	for _, version := range before {
		if got := len(read()); got != 3 {
			t.Fatalf("after pruning the checkpoints, raw has %d versions, want 3", got)
		}
		if len(version.Epochs) == 0 {
			t.Errorf("version %d lost its epochs when the checkpoints were pruned", version.Version)
		}
	}

	// What expires it is the table's own maintenance, with the epoch of
	// the oldest commit still in the log: a version whose commit is gone
	// cannot be given its epochs, so its lineage describes nothing. Here
	// that floor is epoch 3.
	deleted, err := table.ExpireLineage(t.Context(), location, 3)
	if err != nil {
		t.Fatal(err)
	}
	if deleted != 2 {
		t.Errorf("expired %d lineage records, want the 2 below epoch 3", deleted)
	}
	for _, version := range read() {
		reads := 0
		for _, epoch := range version.Epochs {
			reads += len(epoch.Reads)
		}
		if version.Version < 3 && reads != 0 {
			t.Errorf("version %d still reports %d reads after they expired", version.Version, reads)
		}
		if version.Version == 3 && reads == 0 {
			t.Errorf("version 3 lost its reads, which did not expire")
		}
	}

}

// The log cleanup expires lineage with the entries it deletes, so the two
// always retain the same stretch of history and neither outlives the
// other. It runs from table.Maintain, off the commit path.
func TestLineageExpiresWithTheLogCleanup(t *testing.T) {
	lake := newLake(t)
	for range 3 {
		lake.drop(`{"id":1}`)
		if err := runOnce(t, lake, lineagePipeline(lake)); err != nil {
			t.Fatal(err)
		}
	}
	location := plan.TableLocation(lake.storage, "raw")
	// A checkpoint gives the cleanup a boundary to stop at; with no
	// retention every version below it is outside the window.
	if _, err := table.Checkpoint(t.Context(), location); err != nil {
		t.Fatal(err)
	}
	time.Sleep(2 * time.Millisecond) // the cutoff is "now"; let the commits fall behind it
	cleaned, err := table.CleanLog(t.Context(), location, table.Retention(time.Millisecond),
		table.AllowShortRetention())
	if err != nil {
		t.Fatal(err)
	}
	if cleaned.EntriesDeleted == 0 {
		t.Fatalf("the cleanup deleted no log entry, so it expired no lineage: %+v", cleaned)
	}
	if cleaned.LineageDeleted != cleaned.EntriesDeleted {
		t.Errorf("the cleanup deleted %d log entries but %d lineage records",
			cleaned.EntriesDeleted, cleaned.LineageDeleted)
	}
	epochs, err := table.LineageEpochs(t.Context(), location)
	if err != nil {
		t.Fatal(err)
	}
	if len(epochs) != 0 {
		t.Errorf("lineage records %v outlived the log entries they belong to", epochs)
	}
}

// openBucketForTest opens the pipeline's checkpoint area.
func openBucketForTest(t *testing.T, url string) (storage.Bucket, error) {
	t.Helper()
	root, err := storage.Open(t.Context(), url)
	if err != nil {
		return nil, err
	}
	return storage.Sub(root, "ingest")
}

// The most specific setting decides whether a pipeline records what it
// reads: the option given when it is added, then its own definition, then
// the engine's default.
func TestLineageCaptureSettings(t *testing.T) {
	on, off := true, false
	for _, testCase := range []struct {
		name       string
		engine     bool
		definition *bool
		option     *bool
		want       bool
	}{
		{"nothing set", false, nil, nil, false},
		{"engine default", true, nil, nil, true},
		{"definition on", false, &on, nil, true},
		{"definition off over the engine", true, &off, nil, false},
		{"option on over the definition", false, &off, &on, true},
		{"option off over both", true, &on, &off, false},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			lake := newLake(t)
			lake.drop(`{"id":1}`)
			definition := []dyn.PipelineOption{dyn.Storage(lake.storage)}
			if testCase.definition != nil {
				definition = append(definition, dyn.CaptureLineage(*testCase.definition))
			}
			pipeline := dyn.NewPipeline("ingest", definition...)
			pipeline.StreamingTable("raw", pipeline.ReadFiles("raw_files", lake.landing, dyn.JSON))
			var engineOptions []Option
			if testCase.engine {
				engineOptions = append(engineOptions, CaptureLineage())
			}
			var options []PipelineOption
			if testCase.option != nil {
				options = append(options, Lineage(*testCase.option))
			}
			runner := New(testOpts(lake.ckpt, engineOptions...)...)
			if err := runner.Add(pipeline, Triggered(), options...); err != nil {
				t.Fatal(err)
			}
			if err := runner.Run(t.Context()); err != nil {
				t.Fatal(err)
			}
			versions := versionsOf(t, lake, pipeline, "raw")
			if len(versions) != 1 {
				t.Fatalf("raw has %d versions, want 1", len(versions))
			}
			if got := len(versions[0].Epochs) > 0; got != testCase.want {
				t.Errorf("recorded = %v, want %v", got, testCase.want)
			}
		})
	}
}

// replacingPipeline has two tables over the same files. A gate on kept
// refuses an id it already has, and kept leaves out ids below zero. The
// edit changes only side, so the next epoch replaces a refused one while
// kept goes on from its last committed epoch.
func replacingPipeline(lake *lake, edit string) *dyn.Pipeline {
	pipeline := dyn.NewPipeline("ingest", dyn.Storage(lake.storage))
	pipeline.StreamingTable("kept", pipeline.ReadFiles("kept_files", lake.landing, dyn.JSON).Where("id > 0"),
		dyn.Gate("one_per_id", "unique(id)", dyn.FailUpdate))
	pipeline.StreamingTable("side", pipeline.ReadFiles("side_files", lake.landing, dyn.JSON).Where(edit))
	return pipeline
}

// mustRefuse runs a pass that the gate has to stop.
func mustRefuse(t *testing.T, lake *lake, edit string) {
	t.Helper()
	if _, err := lake.run(replacingPipeline(lake, edit), CaptureLineage()); err == nil || !strings.Contains(err.Error(), "one_per_id") {
		t.Fatalf("run = %v, want the gate to refuse it", err)
	}
}

// keptReads lists, for each version of kept, the epochs it counts and the
// files each of them read, as "2:day-002.json".
func keptReads(t *testing.T, lake *lake) map[int64][]string {
	t.Helper()
	reads := map[int64][]string{}
	for _, version := range versionsOf(t, lake, nil, "kept") {
		reads[version.Version] = nil
		for _, epoch := range version.Epochs {
			for _, read := range epoch.Reads {
				for _, file := range read.Files {
					reads[version.Version] = append(reads[version.Version], fmt.Sprintf("%d:%s", epoch.Epoch, file.Key))
				}
			}
		}
	}
	return reads
}

// A version counts the committed epochs since the version before it, and
// among them those that gave the table no row. It does not count an epoch
// that was refused and then replaced, however many there were in a row.
func TestLineageLeavesOutReplacedEpochs(t *testing.T) {
	for _, test := range []struct {
		name string
		last []Option // of the run that replaces the last refused epoch
		want []string
	}{
		{"capture on", []Option{CaptureLineage()}, []string{"2:day-002.json", "5:day-005.json"}},
		// What epoch 5 read was not recorded. That is no reason to name
		// what epochs 3 and 4 read in its place.
		{"capture switched off", nil, []string{"2:day-002.json"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			lake := newLake(t)
			lake.drop(`{"id":1}`)
			lake.mustRun(replacingPipeline(lake, "id != 90"), CaptureLineage())
			lake.drop(`{"id":-1}`) // epoch 2 commits, with nothing for kept
			lake.mustRun(replacingPipeline(lake, "id != 90"), CaptureLineage())
			lake.drop(`{"id":1}`)
			mustRefuse(t, lake, "id != 90") // epoch 3
			lake.remove(3)
			lake.drop(`{"id":1}`)
			mustRefuse(t, lake, "id != 91") // epoch 4 replaces 3, and is refused too
			lake.remove(4)
			lake.drop(`{"id":2}`)
			lake.mustRun(replacingPipeline(lake, "id != 92"), test.last...) // epoch 5
			if epoch := committedEpoch(t, lake, "ingest"); epoch != 5 {
				t.Fatalf("committed epoch %d, want 5", epoch)
			}
			want := map[int64][]string{1: {"1:day-001.json"}, 2: test.want}
			if got := keptReads(t, lake); !maps.EqualFunc(got, want, slices.Equal) {
				t.Errorf("kept reads %v, want %v", got, want)
			}
		})
	}
}

// A refused epoch can be replaced by one that reads nothing for a table.
// That epoch has no record, and the version after it is still right.
func TestLineageReplacedByAnEpochThatReadsNothing(t *testing.T) {
	lake := newLake(t)
	lake.drop(`{"id":1}`)
	lake.mustRun(replacingPipeline(lake, "id != 90"), CaptureLineage())
	lake.drop(`{"id":1}`)
	mustRefuse(t, lake, "id != 90") // epoch 2
	lake.remove(2)
	lake.mustRun(replacingPipeline(lake, "id != 91"), CaptureLineage()) // epoch 3
	lake.drop(`{"id":2}`)
	lake.mustRun(replacingPipeline(lake, "id != 91"), CaptureLineage()) // epoch 4
	want := map[int64][]string{1: {"1:day-001.json"}, 2: {"4:day-003.json"}}
	if got := keptReads(t, lake); !maps.EqualFunc(got, want, slices.Equal) {
		t.Errorf("kept reads %v, want %v", got, want)
	}
}

// replaceCrashes runs replace on a lake and crashes it at every write. It
// calls check with each image before and after the next process recovers.
// The landing folder is outside the store, because its URL is part of a
// source's fingerprint.
func replaceCrashes(t *testing.T, store *crashfs.Store, origin *lake, replace func(*lake), check func(t *testing.T, crashed *lake, recovered bool)) {
	t.Helper()
	mark := store.Mark()
	replace(origin)
	if store.Len() == mark {
		t.Fatal("the replacing run wrote nothing")
	}
	for at := mark; at <= store.Len(); at++ {
		for _, model := range []crashfs.Model{crashfs.Kill, crashfs.PowerLoss} {
			t.Run(nameAt(at-mark, model), func(t *testing.T) {
				crashed := crashLake(t, store.Image(at, model, false), origin.files)
				crashed.landing = origin.landing
				check(t, crashed, false)
				replace(crashed)
				check(t, crashed, true)
			})
		}
	}
}

// A crash at any write of the replacing epoch, the emptying of the old
// record among them, leaves no version that names a refused file. The next
// process finishes the work, also when it died between the offset log and
// the first emptied record.
func TestLineageReplacedEpochCrashMatrix(t *testing.T) {
	store := crashfs.New()
	origin := crashLake(t, store, 0)
	origin.landing = memURL("landing")
	origin.drop(`{"id":1}`)
	origin.mustRun(replacingPipeline(origin, "id != 90"), CaptureLineage())
	origin.drop(`{"id":1}`)
	mustRefuse(t, origin, "id != 90") // epoch 2
	origin.remove(2)
	origin.drop(`{"id":2}`)

	unfinished := 0 // images with epoch 3 planned and epoch 2's record whole
	replaceCrashes(t, store, origin, func(lake *lake) {
		lake.mustRun(replacingPipeline(lake, "id != 91"), CaptureLineage())
	}, func(t *testing.T, crashed *lake, recovered bool) {
		want := map[int64][]string{1: {"1:day-001.json"}, 2: {"3:day-003.json"}}
		got := keptReads(t, crashed)
		if !recovered && len(got) == 1 {
			delete(want, 2) // epoch 3 did not get as far as this table
			checkpoint, err := ReadCheckpoint(t.Context(), crashed.ckpt, "ingest")
			if err != nil {
				t.Fatal(err)
			}
			data, found, err := table.ReadLineage(t.Context(), plan.TableLocation(crashed.storage, "kept"), 2)
			if err != nil || !found {
				t.Fatalf("the record of epoch 2: found %v, %v", found, err)
			}
			if checkpoint.Pending && strings.Contains(string(data), "day-002.json") && plannedEpoch(t, crashed) == 3 {
				unfinished++
			}
		}
		if !maps.EqualFunc(got, want, slices.Equal) {
			t.Errorf("kept reads %v, want %v (recovered: %v)", got, want, recovered)
		}
	})
	if unfinished == 0 {
		t.Error("no crash came between the plan and the cleanup")
	}
}

// plannedEpoch is the newest epoch in the pipeline's offset log.
func plannedEpoch(t *testing.T, lake *lake) uint64 {
	t.Helper()
	bucket, err := storage.Open(t.Context(), lake.ckpt)
	if err != nil {
		t.Fatal(err)
	}
	var newest uint64
	for info, err := range bucket.List(t.Context(), "ingest/offsets/") {
		if err != nil {
			t.Fatal(err)
		}
		if _, err := fmt.Sscanf(path.Base(info.Key), "%d.json", &newest); err != nil {
			t.Fatal(err)
		}
	}
	return newest
}

// A crash can leave an epoch in one table's log and not in the other's. The
// epoch that replaces it takes back the record of the table without it
// only: the version that is there keeps the files it was made from.
func TestLineageKeepsAPartlyCommittedEpoch(t *testing.T) {
	store := crashfs.New()
	origin := crashLake(t, store, 0)
	origin.landing = memURL("landing")
	origin.drop(`{"id":1}`)
	origin.mustRun(replacingPipeline(origin, "id != 90"), CaptureLineage())
	origin.drop(`{"id":2}`)
	mark := store.Mark()
	origin.mustRun(replacingPipeline(origin, "id != 90"), CaptureLineage())

	partly := 0
	for at := mark; at <= store.Len(); at++ {
		for _, model := range []crashfs.Model{crashfs.Kill, crashfs.PowerLoss} {
			t.Run(nameAt(at-mark, model), func(t *testing.T) {
				crashed := crashLake(t, store.Image(at, model, false), origin.files)
				crashed.landing = origin.landing
				before := keptReads(t, crashed)
				epochs := lastEpochs(t, crashed, "ingest", []string{"kept", "side"})
				committed := committedEpoch(t, crashed, "ingest") == 2
				if !committed && epochs["kept"] == 2 {
					partly++
				}
				crashed.mustRun(replacingPipeline(crashed, "id != 91"), CaptureLineage())
				want := map[int64][]string{1: {"1:day-001.json"}}
				switch {
				case epochs["kept"] == 2:
					// Version 2 was there, and it says what it said.
					want[2] = []string{"2:day-002.json"}
					if !maps.EqualFunc(before, want, slices.Equal) {
						t.Errorf("before the recovery kept reads %v, want %v", before, want)
					}
				case plannedBefore(store, at, model):
					want[2] = []string{"3:day-002.json"}
				default:
					want[2] = []string{"2:day-002.json"} // epoch 2 was never planned
				}
				if got := keptReads(t, crashed); !maps.EqualFunc(got, want, slices.Equal) {
					t.Errorf("kept reads %v, want %v", got, want)
				}
			})
		}
	}
	if partly == 0 {
		t.Error("no crash left epoch 2 in kept and out of the checkpoints")
	}
}

// plannedBefore reports whether an image holds the offsets of epoch 2.
func plannedBefore(store *crashfs.Store, at int, model crashfs.Model) bool {
	for key := range store.Image(at, model, false).Objects() {
		if strings.HasSuffix(key, "ingest/offsets/00000000000000000002.json") {
			return true
		}
	}
	return false
}

// Lineage never stops an epoch. A record that cannot be emptied is logged,
// and the epoch commits.
func TestLineageCleanupFailureIsNotFatal(t *testing.T) {
	store := crashfs.New()
	lake := crashLake(t, store, 0)
	lake.drop(`{"id":1}`)
	lake.mustRun(replacingPipeline(lake, "id != 90"), CaptureLineage())
	lake.drop(`{"id":1}`)
	mustRefuse(t, lake, "id != 90")
	lake.remove(2)
	lake.drop(`{"id":2}`)
	store.FailWrites(func(key string) error {
		if strings.HasSuffix(key, "/kept/_lineage/00000000000000000002.json") {
			return errors.New("no room")
		}
		return nil
	})
	var log bytes.Buffer
	lake.mustRun(replacingPipeline(lake, "id != 91"), CaptureLineage(), Logger(slog.New(slog.NewTextHandler(&log, nil))))
	if committed := committedEpoch(t, lake, "ingest"); committed != 3 {
		t.Errorf("committed epoch %d, want 3", committed)
	}
	if rows, _ := lake.rows("kept"); len(rows) != 2 {
		t.Errorf("kept holds %v, want ids 1 and 2", rows)
	}
	if text := log.String(); !strings.Contains(text, "the reads of a replaced epoch were not taken back") ||
		!strings.Contains(text, "table=kept") || !strings.Contains(text, "no room") {
		t.Errorf("the failure is not in the log:\n%s", text)
	}
}

// With a log that cannot be read there is no telling which epochs the table
// committed, so every record stays as it is. A record that cannot be read
// does not keep the others from being emptied.
func TestLineageCleanupKeepsWhatItCannotJudge(t *testing.T) {
	record := func(epoch int) string {
		return fmt.Sprintf(`{"epoch":%d,"pipeline":"ingest","table":"kept","reads":[{"source":"kept_files","files":[{"key":"day.json"}]}]}`, epoch)
	}
	for _, test := range []struct {
		name    string
		objects map[string]string
		emptied []uint64
	}{
		{"unreadable log", map[string]string{"_log/00000000000000000001.json": "not json"}, nil},
		{"unreadable record", map[string]string{"_lineage/00000000000000000002.json": "not json"}, []uint64{3}},
	} {
		t.Run(test.name, func(t *testing.T) {
			location := memURL("kept")
			bucket, err := storage.Open(t.Context(), location)
			if err != nil {
				t.Fatal(err)
			}
			before := map[uint64]string{}
			for epoch := range 5 {
				before[uint64(epoch)] = record(epoch)
				if err := table.WriteLineage(t.Context(), location, uint64(epoch), []byte(record(epoch))); err != nil {
					t.Fatal(err)
				}
			}
			for key, data := range test.objects {
				if err := bucket.Put(t.Context(), key, strings.NewReader(data)); err != nil {
					t.Fatal(err)
				}
				if strings.HasPrefix(key, "_lineage/") {
					before[2] = data
				}
			}
			run := &runner{epoch: 1, def: &pipelineDef{name: "ingest"}}
			if err := run.retireTableLineage(t.Context(), location, "kept", 4); err == nil {
				t.Error("the failure was not reported")
			}
			for epoch, want := range before {
				data, _, err := table.ReadLineage(t.Context(), location, epoch)
				if err != nil {
					t.Fatal(err)
				}
				if emptied := string(data) != want; emptied != slices.Contains(test.emptied, epoch) {
					t.Errorf("epoch %d: record %s, emptied %v", epoch, data, emptied)
				}
			}
		})
	}
}
