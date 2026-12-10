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
func policyTiers(l *lake, where string) *dyn.Pipeline {
	p := dyn.NewPipeline("tiers", dyn.Storage(l.storage))
	p.StreamingTable("bronze", p.ReadFiles("raw", l.landing, dyn.JSON))
	silver := p.ReadTable("bronze").Select("id", "amount")
	if where != "" {
		silver = silver.Where(where)
	}
	p.StreamingTable("silver", silver, dyn.Property(RefreshPolicy, PolicyNewDataOnly))
	p.MaterializedView("gold", p.ReadTable("silver").GroupBy("amount").Agg(dyn.Count().As("n")))
	return p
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
	l := crashLake(t, rec, 0)
	l.drop(day1...)
	l.mustRun(policyTiers(l, ""))
	l.drop(day2...)
	mark := rec.Mark()
	l.mustRun(policyTiers(l, ""))
	end := rec.Len()
	t.Logf("epoch 2 wrote %d objects:\n%s", end-mark, rec.Trace(mark, end))

	for at := mark; at <= end; at++ {
		for _, m := range []crashfs.Model{crashfs.Kill, crashfs.PowerLoss} {
			t.Run(nameAt(at-mark, m), func(t *testing.T) {
				img := rec.Image(at, m, false)
				cl := crashLake(t, img, 2)
				// The next process starts with the changed definition.
				if _, err := cl.run(policyTiers(cl, "amount > 5")); err != nil {
					t.Fatalf("run after the crash: %v", err)
				}
				got := snap(t, cl, tables)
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

func nameAt(i int, m crashfs.Model) string {
	return "at_" + itoa(i) + "_" + m.String()
}

func itoa(i int) string {
	if i == 0 {
		return "0"
	}
	var b []byte
	for i > 0 {
		b = append([]byte{byte('0' + i%10)}, b...)
		i /= 10
	}
	return string(b)
}
