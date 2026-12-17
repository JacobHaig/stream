package engine

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"maps"
	"strings"
	"testing"

	dyn "github.com/uhstray-io/stream"
	"github.com/uhstray-io/stream/plan"
	"github.com/uhstray-io/stream/source/files"
)

// An earlier version applied DROP and QUARANTINE only as an epoch was
// stored. A contract added to a table then left the rows the table held, and
// the tables below got every row. These tests start from what it left.

// entryPipeline has a table under a contract, if mode is set, and a count of
// its rows. options go to the two tables.
func entryPipeline(testLake *lake, mode dyn.ContractMode, bronze, gold []dyn.TableOption) *dyn.Pipeline {
	pipeline := dyn.NewPipeline("entry", dyn.Storage(testLake.storage))
	if mode != dyn.ContractFail {
		bronze = append([]dyn.TableOption{dyn.Contract(dyn.Column("id", dyn.Int).NotNull()), dyn.OnViolation(mode)}, bronze...)
	}
	pipeline.StreamingTable("bronze", pipeline.FromSource(files.Rows("raw", testLake.landing, files.JSON)), bronze...)
	pipeline.MaterializedView("gold", pipeline.ReadTable("bronze").GroupBy().Agg(dyn.Count().As("n")), gold...)
	return pipeline
}

// recordedBefore is a table's fingerprint: its definition with those of what
// it reads. It is written out here, so that the test can say what the
// earlier version recorded.
func recordedBefore(definition, input string) string {
	digest := sha256.Sum256([]byte(definition + "\n" + input))
	return hex.EncodeToString(digest[:])
}

// entryLake is a lake the earlier version left under the contract: one good
// row and one with no id, both stored and both counted.
func entryLake(t *testing.T, mode dyn.ContractMode) *lake {
	t.Helper()
	testLake := newLake(t)
	testLake.drop(`{"id":1}`, `{"id":null}`)
	testLake.mustRun(entryPipeline(testLake, dyn.ContractFail, nil, nil))

	// The definitions of this version, from a run beside it.
	beside := *testLake
	beside.storage, beside.ckpt = memURL("lake"), memURL("ckpt")
	beside.mustRun(entryPipeline(&beside, mode, nil, nil))
	current, err := (checkpoints{ckptBucket(t, beside.ckpt, "entry")}).readCommit(t.Context(), 1)
	if err != nil {
		t.Fatal(err)
	}
	const source = "source raw"
	bronze, gold := current.Tables["bronze"], current.Tables["gold"]
	if got := recordedBefore(bronze.Definition, source); got != bronze.Fingerprint {
		t.Fatalf("the test computes the fingerprint %s, the engine %s", got, bronze.Fingerprint)
	}

	bucket := ckptBucket(t, testLake.ckpt, "entry")
	commit, err := (checkpoints{bucket}).readCommit(t.Context(), 1)
	if err != nil {
		t.Fatal(err)
	}
	before := commit.Tables["bronze"]
	before.Definition = strings.Replace(bronze.Definition, " ON ENTRY", "", 1)
	before.Fingerprint = recordedBefore(before.Definition, source)
	below := commit.Tables["gold"]
	below.Fingerprint = recordedBefore(gold.Definition, "table bronze "+before.Fingerprint)
	commit.Tables["bronze"], commit.Tables["gold"] = before, below
	content, err := json.Marshal(commit)
	if err != nil {
		t.Fatal(err)
	}
	if err := bucket.Put(t.Context(), epochKey(commitsDir, 1, ".json"), bytes.NewReader(content)); err != nil {
		t.Fatal(err)
	}
	return testLake
}

func entryRows(t *testing.T, testLake *lake, what string, bronze []string, count int) {
	t.Helper()
	want := map[string]int64{}
	for _, text := range bronze {
		want[text]++
	}
	if got, _ := testLake.rows("bronze"); !maps.Equal(got, want) {
		t.Errorf("%s: bronze holds %v, want %v", what, got, want)
	}
	if got, _ := testLake.rows("gold"); !maps.Equal(got, map[string]int64{fmt.Sprintf("n=%d:int", count): 1}) {
		t.Errorf("%s: gold holds %v, want a count of %d", what, got, count)
	}
}

// TestAnUpgradeCorrectsTheReadersOnce: the first run takes the refused row
// out of the table and out of the count. The runs after it, each a new
// process, have nothing to correct and go on from there.
func TestAnUpgradeCorrectsTheReadersOnce(t *testing.T) {
	for _, mode := range []dyn.ContractMode{dyn.ContractDrop, dyn.ContractQuarantine} {
		t.Run(mode.String(), func(t *testing.T) {
			testLake := entryLake(t, mode)
			run := func() map[string]Decision {
				return decisions(t, testLake.mustRun(entryPipeline(testLake, mode, nil, nil)), "entry")
			}
			both := func(decision Decision) map[string]Decision {
				return map[string]Decision{"bronze": decision, "gold": decision}
			}
			entryRows(t, testLake, "before", []string{"id=1:int", ""}, 2)
			if got := run(); !maps.Equal(got, both(DecisionRecompute)) {
				t.Errorf("the first run decided %v, want a recompute of both tables", got)
			}
			entryRows(t, testLake, "after the upgrade", []string{"id=1:int"}, 1)
			if mode == dyn.ContractQuarantine {
				want := map[string]int64{"_rules=contract.id:string _source=raw:string _source_file=day-001.json:string _source_offset=9:int": 1}
				if got := quarantineRows(t, testLake, "bronze"); !maps.Equal(got, want) {
					t.Errorf("the quarantine table holds %v, want %v", got, want)
				}
			}

			epoch, version := committedEpoch(t, testLake, "entry"), tableVersion(t, plan.TableLocation(testLake.storage, "gold"))
			if got := run(); !maps.Equal(got, both(DecisionUnchanged)) {
				t.Errorf("the second run decided %v, want both tables unchanged", got)
			}
			if committedEpoch(t, testLake, "entry") != epoch || tableVersion(t, plan.TableLocation(testLake.storage, "gold")) != version {
				t.Error("the second run wrote an epoch")
			}
			testLake.drop(`{"id":2}`, `{"id":null}`)
			run()
			if lastCommit(t, testLake.ckpt, "entry").Cause == CauseRecompute {
				t.Error("the next file was read by another recompute")
			}
			entryRows(t, testLake, "with one more file", []string{"id=1:int", "id=2:int"}, 2)
		})
	}
}

// TestAnUpgradeFollowsNewDataOnly: a table whose owner asked for new data
// only is not recomputed. What is wrong in it stays, and only the new rows
// are judged. A table below it without that policy is recomputed under the
// contract, and is then right.
func TestAnUpgradeFollowsNewDataOnly(t *testing.T) {
	policy := []dyn.TableOption{dyn.RefreshPolicy(dyn.RefreshNewDataOnly)}
	for _, testCase := range []struct {
		name  string
		gold  []dyn.TableOption
		count int // of gold, right is 2
	}{{"both", policy, 3}, {"only_the_contracted_table", nil, 2}} {
		for _, mode := range []dyn.ContractMode{dyn.ContractDrop, dyn.ContractQuarantine} {
			t.Run(fmt.Sprintf("%s_%s", testCase.name, mode), func(t *testing.T) {
				testLake := entryLake(t, mode)
				testLake.drop(`{"id":2}`, `{"id":null}`)
				for range 2 { // the second is a restart with nothing to do
					engine := testLake.mustRun(entryPipeline(testLake, mode, policy, testCase.gold))
					if got := decisions(t, engine, "entry")["bronze"]; got == DecisionRecompute {
						t.Error("the table with the policy is recomputed")
					}
					entryRows(t, testLake, "after the upgrade", []string{"id=1:int", "", "id=2:int"}, testCase.count)
				}
			})
		}
	}
}

// TestAnUpgradeNeedsTheHistory: with a source file gone the tables cannot be
// corrected. The run says so and leaves them as they are. New data only lets
// the pipeline go on, with what was wrong still in it.
func TestAnUpgradeNeedsTheHistory(t *testing.T) {
	for _, mode := range []dyn.ContractMode{dyn.ContractDrop, dyn.ContractQuarantine} {
		t.Run(mode.String(), func(t *testing.T) {
			testLake := entryLake(t, mode)
			testLake.remove(1)
			testLake.drop(`{"id":2}`)
			_, err := testLake.run(entryPipeline(testLake, mode, nil, nil))
			wants(t, errorText(t, err, "a recompute with no history"), "cannot replay its history", "new_data_only", "full refresh")
			entryRows(t, testLake, "after the refused run", []string{"id=1:int", ""}, 2)

			policy := []dyn.TableOption{dyn.RefreshPolicy(dyn.RefreshNewDataOnly)}
			testLake.mustRun(entryPipeline(testLake, mode, policy, policy))
			entryRows(t, testLake, "with new data only", []string{"id=1:int", "", "id=2:int"}, 3)
		})
	}
}
