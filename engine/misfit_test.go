package engine

import (
	"bytes"
	"encoding/json"
	"fmt"
	"slices"
	"testing"

	dyn "github.com/uhstray-io/stream"
)

// misfitPipeline has a table that kept rows of an earlier definition, a view
// of it and a count, none of which change, and a table beside them that does.
func misfitPipeline(testLake *lake, bound int64, kept, beside string) *dyn.Pipeline {
	pipeline := dyn.NewPipeline("misfit", dyn.Storage(testLake.storage))
	landed := pipeline.StreamingTable("landed", pipeline.FromSource(rawFiles(testLake, bound)))
	gates := storedGates("unique(id)", "row_count() >= 0")
	pipeline.StreamingTable("kept", landed.Where(kept).Select("id"), with(gates, newDataOnly)...)
	pipeline.MaterializedView("counts", landed.GroupBy("id").Agg(dyn.Count().As("seen")), gates...)
	pipeline.StreamingTable("beside", landed.Where(beside).Select("id"))
	return pipeline
}

// editCommit changes the last commit record of a pipeline.
func editCommit(t *testing.T, testLake *lake, pipeline string, edit func(manifest *stateManifest)) {
	t.Helper()
	bucket, epoch := ckptBucket(t, testLake.ckpt, pipeline), committedEpoch(t, testLake, pipeline)
	commit, err := (checkpoints{bucket}).readCommit(t.Context(), epoch)
	if err != nil {
		t.Fatal(err)
	}
	edit(commit.State)
	content, err := json.Marshal(commit)
	if err != nil {
		t.Fatal(err)
	}
	if err := bucket.Put(t.Context(), epochKey(commitsDir, epoch, ".json"), bytes.NewReader(content)); err != nil {
		t.Fatal(err)
	}
}

// TestARecomputeWhoseStateDoesNotFit: one table is recomputed, and the saved
// state of another one cannot be used. Every table then runs over the
// history. The one with new_data_only still keeps its rows, its mark and what
// its gates measure, and no node starts with a state that was restored before
// the misfit showed.
func TestARecomputeWhoseStateDoesNotFit(t *testing.T) {
	smallRecompute(t)
	relabel := func(table string) func(t *testing.T, testLake *lake) {
		return func(t *testing.T, testLake *lake) {
			editCommit(t, testLake, "misfit", func(manifest *stateManifest) {
				index := slices.IndexFunc(manifest.Nodes, func(node nodeManifest) bool { return node.Table == table })
				manifest.Nodes[index].Label = "of another build"
			})
		}
	}
	spoil := func(table string) func(t *testing.T, testLake *lake) {
		return func(t *testing.T, testLake *lake) {
			editCommit(t, testLake, "misfit", func(manifest *stateManifest) {
				index := slices.IndexFunc(manifest.Nodes, func(node nodeManifest) bool { return node.Table == table })
				node := &manifest.Nodes[index]
				content := bytes.Repeat([]byte{0xff}, node.Files[0].Size)
				if node.Files[0].Data != nil { // a small snapshot rides in the manifest
					node.Files[0].Data = content
					return
				}
				key := nodeKey(node.Files[0].Epoch, node.ID)
				if err := ckptBucket(t, testLake.ckpt, "misfit").Put(t.Context(), key, bytes.NewReader(content)); err != nil {
					t.Fatal(err)
				}
			})
		}
	}
	for _, testCase := range []struct {
		name   string
		misfit func(t *testing.T, testLake *lake)
		whole  bool // every table runs over the history
	}{
		{name: "it_fits", misfit: func(*testing.T, *lake) {}},
		{name: "label_of_kept", misfit: relabel("kept"), whole: true},
		{name: "label_of_counts", misfit: relabel("counts"), whole: true},
		{name: "file_of_kept", misfit: spoil("kept"), whole: true},
		{name: "file_of_counts", misfit: spoil("counts"), whole: true},
	} {
		for _, bound := range admitBounds {
			for _, point := range []hookPoint{"", hookAfterExec, hookAfterTables, hookAfterState} {
				for _, retries := range []int{0, 1} {
					if point == "" && retries > 0 {
						continue
					}
					t.Run(fmt.Sprintf("%s_%d_%s_retries_%d", testCase.name, bound, point, retries), func(t *testing.T) {
						testLake := newLake(t)
						testLake.drop(`{"id":1}`, `{"id":1}`, `{"id":3}`)
						testLake.mustRun(misfitPipeline(testLake, bound, "id > 0", "id > 0"))
						testLake.drop(`{"id":4}`, `{"id":2}`)
						testLake.mustRun(misfitPipeline(testLake, bound, "id > 2", "id > 0"))
						testCase.misfit(t, testLake)

						want := map[string]map[string]int64{
							"kept":   {"id=1:int": 2, "id=3:int": 1, "id=4:int": 1},
							"counts": {"id=1:int seen=2:int": 1, "id=2:int seen=1:int": 1, "id=3:int seen=1:int": 1, "id=4:int seen=1:int": 1},
							"beside": {"id=3:int": 1, "id=4:int": 1},
						}
						for day := range 3 {
							testLake.drop(fmt.Sprintf(`{"id":%d}`, 5+day), `{"id":2}`)
							fresh := fmt.Sprintf("id=%d:int", 5+day)
							want["kept"][fresh], want["beside"][fresh], want["counts"][fresh+" seen=1:int"] = 1, 1, 1
							delete(want["counts"], fmt.Sprintf("id=2:int seen=%d:int", 1+day))
							want["counts"][fmt.Sprintf("id=2:int seen=%d:int", 2+day)] = 1

							pipeline := misfitPipeline(testLake, bound, "id > 2", "id > 1 AND id <> 2")
							failed := day > 0 || point == ""
							_, err := testLake.run(pipeline, Retries(retries), withHook(func(_ string, at hookPoint, _ uint64) error {
								if failed || at != point {
									return nil
								}
								failed = true
								return errCrash
							}))
							if !failed || (err != nil) != (day == 0 && point != "" && retries == 0) {
								t.Fatalf("day %d: failed %v, ended with %v", day, failed, err)
							}
							if err != nil {
								testLake.mustRun(pipeline)
							}
							what := fmt.Sprintf("day %d", day)
							if got := snap(t, testLake, []string{"kept", "counts", "beside"}); !sameTables(got, want) {
								t.Fatalf("%s:%s\nwant:%s", what, showTables(got), showTables(want))
							}
							if looked := checkStoredGates(t, testLake, "misfit", what); looked != 4 {
								t.Fatalf("%s: looked at %d gates", what, looked)
							}
							if got := marked(t, testLake, "misfit"); !slices.Equal(got, []string{"kept"}) {
								t.Fatalf("%s: marked %v", what, got)
							}
							// What the first day read says which way it went.
							read := committedEpochs(t, testLake.ckpt, "misfit")[committedEpoch(t, testLake, "misfit")].Metrics.InputRows
							if whole := read > 2; day == 0 && whole != testCase.whole || day > 0 && whole {
								t.Fatalf("%s: read %d rows", what, read)
							}
						}
					})
				}
			}
		}
	}
}
