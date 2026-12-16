package engine

import (
	"testing"

	dyn "github.com/uhstray-io/stream"
	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/source/files"
)

func TestIngestionCountsByEpoch(t *testing.T) {
	for _, mode := range []files.SkipMode{files.SkipRecord, files.SkipFile} {
		t.Run(mode.String(), func(t *testing.T) {
			lake := newLake(t)
			lake.drop(`{"id":1}`)
			lake.drop(`{"id":2}`, `broken`)
			lake.drop(`{"id":3}`)
			pipeline := dyn.NewPipeline("ingest", dyn.Storage(lake.storage))
			source := files.Rows("raw", lake.landing, files.JSON, files.MaxFilesPerEpoch(1), files.IngestMode(files.Permissive), files.SkipBad(mode), files.ChunkRetries(2))
			pipeline.StreamingTable("bronze", pipeline.FromSource(source))
			lake.mustRun(pipeline)
			epochs := committedEpochs(t, lake.ckpt, "ingest")
			for epoch := uint64(1); epoch <= 3; epoch++ {
				sources := epochs[epoch].Sources
				if len(sources) != 1 {
					t.Fatalf("epoch %d sources = %+v", epoch, sources)
				}
				source := sources[0]
				var want [4]int64
				if epoch == 2 {
					if mode == files.SkipRecord {
						want = [4]int64{0, 1, 0, 0}
					} else {
						want = [4]int64{2, 0, 0, 1}
					}
				}
				if got := [4]int64{source.Retries, source.SkippedRecords, source.SkippedSegments, source.SkippedFiles}; got != want {
					t.Errorf("epoch %d retries and skipped records/segments/files = %v, want %v", epoch, got, want)
				}
			}
		})
	}
}

func TestFailedPlanningReportsFileRetries(t *testing.T) {
	lake := newLake(t)
	lake.drop(`bad`)
	pipeline := dyn.NewPipeline("strict", dyn.Storage(lake.storage))
	source := files.Rows("raw", lake.landing, files.JSON, files.WithSchema(row.MustSchema(row.Column{Name: "id", Kind: row.KindInt})), files.ChunkRetries(2))
	pipeline.StreamingTable("bronze", pipeline.FromSource(source))
	if _, err := lake.run(pipeline, Retries(0)); err == nil {
		t.Fatal("strict ingestion accepted invalid input")
	}
	events, err := ReadEvents(t.Context(), lake.ckpt, "strict")
	if err != nil {
		t.Fatal(err)
	}
	for _, event := range events {
		if event.Type == EventEpochFailed {
			if event.Epoch != 1 || len(event.Sources) != 1 || event.Sources[0].Name != "raw" || event.Sources[0].Retries != 2 || event.Sources[0].SkippedFiles != 0 {
				t.Fatalf("failed epoch %d sources = %+v", event.Epoch, event.Sources)
			}
			return
		}
	}
	t.Fatal("missing failure event")
}

func TestRecomputeCountsSkippedInputOnce(t *testing.T) {
	lake := newLake(t)
	build := func(rules ...dyn.TableOption) *dyn.Pipeline {
		pipeline := dyn.NewPipeline("ingest", dyn.Storage(lake.storage))
		pipeline.StreamingTable("bronze", pipeline.ReadFiles("raw", lake.landing, dyn.JSON, dyn.IngestMode(dyn.Permissive)), rules...)
		return pipeline
	}
	lake.drop(`{"id":1}`)
	lake.mustRun(build())
	lake.drop(`{"id":2}`, `broken`)
	lake.mustRun(build(dyn.Expect("valid", "id > 0", dyn.Drop)))
	event := lastCommit(t, lake.ckpt, "ingest")
	if event.Cause != CauseRecompute || len(event.Sources) != 1 || event.Sources[0].SkippedRecords != 1 {
		t.Fatalf("cause %q, sources %+v, want a recompute with one skipped record", event.Cause, event.Sources)
	}
}
