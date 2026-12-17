package engine

import (
	"maps"
	"testing"

	dyn "github.com/uhstray-io/stream"
	"github.com/uhstray-io/stream/internal/crashfs"
)

// policyTiers is bronze plus a silver table that keeps its stored rows
// when its definition changes (refresh_policy = new_data_only), and a gold
// view downstream of silver that does not. Changing silver's filter makes
// the next epoch a recompute: silver writes only the epoch's new data,
// gold is recomputed by difference.
func policyTiers(lake *lake, where string) *dyn.Pipeline {
	pipeline := dyn.NewPipeline("tiers", dyn.Storage(lake.storage))
	pipeline.StreamingTable("bronze", pipeline.ReadFiles("raw", lake.landing, dyn.JSON))
	silver := pipeline.ReadTable("bronze").Select("id", "amount")
	if where != "" {
		silver = silver.Where(where)
	}
	pipeline.StreamingTable("silver", silver, dyn.RefreshPolicy(dyn.RefreshNewDataOnly))
	pipeline.MaterializedView("gold", pipeline.ReadTable("silver").GroupBy("amount").Agg(dyn.Count().As("n")))
	return pipeline
}

// TestSupersededEpochKeepsNewDataOnlyExactlyOnce. An epoch is planned and
// some of its tables commit before the process dies. The next run finds a
// changed definition, so a recompute supersedes the planned epoch under a
// new number. A table with refresh_policy = new_data_only writes the new
// data of that epoch, which it may already have committed: it must not
// write those rows a second time.
func TestSupersededEpochKeepsNewDataOnlyExactlyOnce(t *testing.T) {
	tables := []string{"bronze", "silver", "gold"}
	day1 := []string{`{"id":1,"amount":10}`, `{"id":2,"amount":3}`}
	day2 := []string{`{"id":3,"amount":10}`, `{"id":4,"amount":7}`}

	// The reference: no crash at all. Epoch 2 commits, then the changed
	// definition recomputes in epoch 3.
	refStore := crashfs.New()
	ref := crashLake(t, refStore, 0)
	ref.drop(day1...)
	ref.mustRun(policyTiers(ref, ""))
	ref.drop(day2...)
	ref.mustRun(policyTiers(ref, ""))
	ref.mustRun(policyTiers(ref, "amount > 5"))
	want := snap(t, ref, tables)

	// The recorded run: the same two days, with epoch 2's writes marked.
	rec := crashfs.New()
	lake := crashLake(t, rec, 0)
	lake.drop(day1...)
	lake.mustRun(policyTiers(lake, ""))
	lake.drop(day2...)
	mark := rec.Mark()
	lake.mustRun(policyTiers(lake, ""))
	end := rec.Len()
	t.Logf("epoch 2 wrote %d objects:\n%s", end-mark, rec.Trace(mark, end))

	for at := mark; at <= end; at++ {
		for _, model := range []crashfs.Model{crashfs.Kill, crashfs.PowerLoss} {
			name := nameAt(at-mark, model)
			t.Run(name, func(t *testing.T) {
				checkSuperseded(t, restartedLake(t, rec, rec.Image(at, model, false), 2), want, DecisionUnchanged)
			})
			t.Run(name+"_moved", func(t *testing.T) {
				checkSuperseded(t, crashLake(t, rec.Image(at, model, false), 2), want, DecisionRecompute)
			})
		}
	}
}

// checkSuperseded runs the changed definition on what a crash left, and
// compares the tables with those of a run without one. Where the crash was,
// only silver changed, and bronze keeps its rows. At another URL the source
// changed too, so bronze is recomputed.
func checkSuperseded(t *testing.T, crashed *lake, want map[string]map[string]int64, bronze Decision) {
	t.Helper()
	next, err := crashed.run(policyTiers(crashed, "amount > 5"))
	if err != nil {
		t.Fatalf("run after the crash: %v", err)
	}
	if got := decisionsOf(t, next, "tiers"); got["bronze"] != bronze || got["silver"] != DecisionNewDataOnly {
		t.Errorf("decisions %v, want bronze %s and silver %s", got, bronze, DecisionNewDataOnly)
	}
	for name, got := range snap(t, crashed, sortedKeys(want)) {
		if !maps.Equal(got, want[name]) {
			t.Errorf("%s after the crash = %v,\n want (no crash)        %v", name, sorted(got), sorted(want[name]))
		}
	}
}

func nameAt(offset int, model crashfs.Model) string {
	return "at_" + itoa(offset) + "_" + model.String()
}

func itoa(number int) string {
	if number == 0 {
		return "0"
	}
	var digits []byte
	for number > 0 {
		digits = append([]byte{byte('0' + number%10)}, digits...)
		number /= 10
	}
	return string(digits)
}
