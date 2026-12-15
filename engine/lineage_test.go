package engine

import (
	"fmt"
	"slices"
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

	for at := mark; at <= end; at++ {
		for _, model := range []crashfs.Model{crashfs.Kill, crashfs.PowerLoss} {
			t.Run(fmt.Sprintf("at_%d_%s", at-mark, model), func(t *testing.T) {
				image := recorder.Image(at, model, false)
				crashed := crashLake(t, image, landed)
				// The next process replays the epoch that was planned and
				// not committed, exactly as it would after a real crash.
				if err := runOnce(t, crashed, lineagePipeline(crashed)); err != nil {
					t.Fatalf("the run after the crash failed: %v", err)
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
				options = append(options, WithLineage(*testCase.option))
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
