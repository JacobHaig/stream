package engine

import (
	"fmt"
	"slices"
	"testing"

	dyn "github.com/uhstray-io/stream"
	"github.com/uhstray-io/stream/internal/crashfs"
	"github.com/uhstray-io/stream/lineage"
	"github.com/uhstray-io/stream/plan"
	"github.com/uhstray-io/stream/storage"
)

// lineageLake is one streaming table over a landing folder: the smallest
// pipeline whose runtime lineage is worth asking about.
func lineagePipeline(lake *lake) *dyn.Pipeline {
	pipeline := dyn.NewPipeline("ingest", dyn.Storage(lake.storage))
	pipeline.StreamingTable("raw", pipeline.ReadFiles("raw_files", lake.landing, dyn.JSON))
	return pipeline
}

// sourcesOf returns a pipeline's sources by name, which ReadLineage needs
// to name the files an epoch read.
func sourcesOf(t *testing.T, pipeline *dyn.Pipeline) map[string]plan.Source {
	t.Helper()
	planned, err := pipeline.Plan()
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]plan.Source{}
	for _, table := range planned.Tables {
		walkSources(table.Query, func(src plan.Source) { out[src.Name()] = src })
	}
	return out
}

func runOnce(t *testing.T, lake *lake, pipeline *dyn.Pipeline) error {
	t.Helper()
	runner := New(testOpts(lake.ckpt)...)
	if err := runner.Add(pipeline, Triggered()); err != nil {
		t.Fatal(err)
	}
	return runner.Run(t.Context())
}

// versionsOf reads the runtime lineage of a table of a running lake.
func versionsOf(t *testing.T, lake *lake, pipeline *dyn.Pipeline, name string) []lineage.Version {
	t.Helper()
	versions, err := ReadLineage(t.Context(), LineageOptions{Checkpoints: lake.ckpt, Pipeline: pipeline.Name(),
		Location: plan.TableLocation(lake.storage, name), Table: name, Sources: sourcesOf(t, pipeline)})
	if err != nil {
		t.Fatalf("ReadLineage: %v", err)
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
	versions, err := ReadLineage(t.Context(), LineageOptions{Checkpoints: lake.ckpt, Pipeline: "ingest",
		Location: plan.TableLocation(lake.storage, "raw"), Table: "raw", Sources: sourcesOf(t, lineagePipeline(lake))})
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
		if version.Fingerprint == "" {
			t.Errorf("version %d has no definition fingerprint", version.Version)
		}
	}
}

// After a crash anywhere in an epoch, including between the offset log and
// the commit log, the replayed epoch contributes its files exactly once.
//
// Lineage writes nothing itself: an epoch's files are a function of the
// offset range its plan fixed before it ran, so a replay of that epoch is
// the same range and names the same files. This is what proves it.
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

// Runtime lineage expires with the checkpoints it is derived from, which
// is how its retention follows vacuum: nothing outlives what proves it.
func TestLineageExpiresWithTheCheckpoints(t *testing.T) {
	lake := newLake(t)
	for range 3 {
		lake.drop(`{"id":1}`)
		if err := runOnce(t, lake, lineagePipeline(lake)); err != nil {
			t.Fatal(err)
		}
	}
	read := func() []lineage.Version {
		versions, err := ReadLineage(t.Context(), LineageOptions{Checkpoints: lake.ckpt, Pipeline: "ingest",
			Location: plan.TableLocation(lake.storage, "raw"), Table: "raw",
			Sources: sourcesOf(t, lineagePipeline(lake))})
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
			t.Fatalf("version %d has no reads before pruning", version.Version)
		}
	}
	// Prune the checkpoints of the first two epochs, as vacuum does.
	root, err := openBucketForTest(t, lake.ckpt)
	if err != nil {
		t.Fatal(err)
	}
	if err := (checkpoints{root}).prune(t.Context(), 3); err != nil {
		t.Fatal(err)
	}
	// The versions are still in the table's own log; what they read is
	// not, because the offset records that proved it are gone.
	for _, version := range read() {
		reads := 0
		for _, epoch := range version.Epochs {
			reads += len(epoch.Reads)
		}
		if version.Version < 3 && reads != 0 {
			t.Errorf("version %d still reports %d reads after pruning", version.Version, reads)
		}
		if version.Version == 3 && reads == 0 {
			t.Errorf("version 3 lost its reads, which were not pruned")
		}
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
