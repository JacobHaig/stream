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
	pipeline.StreamingTable("silver", silver, dyn.Property(RefreshPolicy, PolicyNewDataOnly))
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
			t.Run(nameAt(at-mark, model), func(t *testing.T) {
				img := rec.Image(at, model, false)
				crashedLake := crashLake(t, img, 2)
				// The next process starts with the changed definition.
				if _, err := crashedLake.run(policyTiers(crashedLake, "amount > 5")); err != nil {
					t.Fatalf("run after the crash: %v", err)
				}
				got := snap(t, crashedLake, tables)
				for _, name := range tables {
					if !maps.Equal(got[name], want[name]) {
						t.Errorf("%s after the crash = %v,\n want (no crash)        %v",
							name, sorted(got[name]), sorted(want[name]))
					}
				}
			})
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
