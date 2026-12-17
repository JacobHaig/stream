package engine

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"testing"

	dyn "github.com/uhstray-io/stream"
	"github.com/uhstray-io/stream/internal/crashfs"
	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/source/files"
	"github.com/uhstray-io/stream/zset"
)

// priorTable is a quarantine table that holds rows, and counts its reads.
type priorTable struct {
	tableWriter
	rows  zset.Batch[row.Row]
	reads int
}

func (prior *priorTable) EachBefore(_ context.Context, _ uint64, _ *row.Schema, visit func(zset.Batch[row.Row]) error) error {
	prior.reads++
	for index := range prior.rows { // equal rows come apart
		if err := visit(prior.rows[index : index+1]); err != nil {
			return err
		}
	}
	return nil
}

// TestOnlyWhatWasNeverHeldIsForgiven: for each row by itself, an epoch takes
// back at most what is there, and nothing but what it took back itself is
// forgiven.
func TestOnlyWhatWasNeverHeldIsForgiven(t *testing.T) {
	first, second := row.Make(row.Int(1)), row.Make(row.Int(2))
	type counts = map[row.Row]int64
	for _, testCase := range []struct {
		name                          string
		stored, change, released, end counts
		reads                         int
	}{
		{"all of it was held", counts{first: 2}, counts{first: -2}, counts{first: 2}, counts{first: -2}, 1},
		{"some of it was held", counts{first: 1}, counts{first: -3}, counts{first: 3}, counts{first: -1}, 1},
		{"none of it was held", nil, counts{first: -2}, counts{first: 2}, nil, 1},
		{"other rows do not make up for it", counts{second: 5}, counts{first: -1, second: 9}, counts{first: 1}, counts{second: 9}, 1},
		{"the epoch added it first", nil, counts{second: 1}, counts{first: 1}, counts{second: 1}, 0},
		{"a part was added by the epoch", nil, counts{first: -1}, counts{first: 3}, nil, 1},
		{"a weight the epoch did not take back stays", counts{second: 1}, counts{second: -2}, counts{first: 1}, counts{second: -2}, 0},
		{"and so does the part that is more", nil, counts{first: -5}, counts{first: 2}, counts{first: -3}, 1},
		{"and what the table lacks already", counts{first: -1}, counts{first: -1}, counts{first: 1}, nil, 1},
		{"nothing is taken back", counts{first: 1}, counts{first: 1}, nil, counts{first: 1}, 0},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			prior := &priorTable{}
			for content, weight := range testCase.stored {
				for range max(weight, -weight) {
					prior.rows = append(prior.rows, zset.Change[row.Row]{Row: content, Weight: weight / max(weight, -weight)})
				}
			}
			var change zset.Batch[row.Row]
			for content, weight := range testCase.change {
				change = append(change, zset.Change[row.Row]{Row: content, Weight: weight})
			}
			absent, err := released(testCase.released).neverHeld(t.Context(), "held", prior, 1, nil, func(visit func(zset.Batch[row.Row])) error {
				for index := range change {
					visit(change[index : index+1])
				}
				return nil
			})
			if err != nil {
				t.Fatal(err)
			}
			got := counts{}
			for _, one := range without(change, absent) {
				got[one.Row] = one.Weight
			}
			if !maps.Equal(got, testCase.end) {
				t.Errorf("the change is %v, want %v", got, testCase.end)
			}
			if prior.reads != testCase.reads {
				t.Errorf("the table was read %d times, want %d", prior.reads, testCase.reads)
			}
		})
	}
}

// releasePipeline has a view of one row for each user, without the user's
// name, so that equal rows come more than once. The rule comes to it with
// refresh_policy = new_data_only, if it is there.
func releasePipeline(testLake *lake, bound int64, rule ...dyn.TableOption) *dyn.Pipeline {
	pipeline := dyn.NewPipeline("release", dyn.Storage(testLake.storage))
	pipeline.StreamingTable("landed", pipeline.FromSource(files.Rows("raw", testLake.landing, files.JSON, files.MemoryBound(bound))))
	pipeline.MaterializedView("users", pipeline.ReadTable("landed").GroupBy("user", "city").Agg(dyn.Sum("amount").As("total")))
	pipeline.MaterializedView("totals", pipeline.ReadTable("users").Select("city", "total"),
		append(slices.Clone(rule), dyn.RefreshPolicy(dyn.RefreshNewDataOnly))...)
	pipeline.MaterializedView("cities", pipeline.ReadTable("totals").GroupBy("city").Agg(dyn.Count().As("n")))
	return pipeline
}

var releaseTables = []string{"totals", "totals_quarantine", "cities"}

func amounts(city string, amount any, users ...string) []string {
	var lines []string
	for _, user := range users {
		lines = append(lines, fmt.Sprintf(`{"user":%q,"city":%q,"amount":%v}`, user, city, amount))
	}
	return lines
}

// releaseDays: two users of rome have no amount before the rule is there,
// and one after. Then all three get one, while four of oslo come without.
// On the last day two of those get theirs.
func releaseDays() [][]string {
	return [][]string{
		append(amounts("rome", 1, "a"), amounts("rome", "null", "b", "c")...),
		amounts("rome", "null", "d"),
		append(amounts("rome", 2, "b", "c", "d"), amounts("oslo", "null", "f", "g", "h", "i")...),
		amounts("oslo", 3, "f", "g"),
	}
}

// releaseEnds is what the tables hold after each day from the second. The
// rows the table held before the rule stay in it: nobody may say that they
// were held back.
func releaseEnds(rule string) []map[string]map[string]int64 {
	held := func(city string) string { return "_rules=" + rule + ":string city=" + city + ":string" }
	count := func(city string, copies int) string { return fmt.Sprintf("city=%s:string n=%d:int", city, copies) }
	return []map[string]map[string]int64{
		{
			"totals":            {"city=rome:string total=1:int": 1, "city=rome:string": 2},
			"totals_quarantine": {held("rome"): 1},
			"cities":            {count("rome", 1): 1},
		}, {
			"totals":            {"city=rome:string total=1:int": 1, "city=rome:string": 2, "city=rome:string total=2:int": 3},
			"totals_quarantine": {held("oslo"): 4},
			"cities":            {count("rome", 4): 1},
		}, {
			"totals": {"city=rome:string total=1:int": 1, "city=rome:string": 2, "city=rome:string total=2:int": 3,
				"city=oslo:string total=3:int": 2},
			"totals_quarantine": {held("oslo"): 2},
			"cities":            {count("rome", 4): 1, count("oslo", 2): 1},
		},
	}
}

var releaseRules = map[string]struct {
	name    string
	options []dyn.TableOption
}{
	"expectation": {"total_known", []dyn.TableOption{dyn.Expect("total_known", "total IS NOT NULL", dyn.Quarantine)}},
	"contract":    {"contract.total", []dyn.TableOption{dyn.Contract(dyn.Column("total", dyn.Int).NotNull()), dyn.OnViolation(dyn.ContractQuarantine)}},
}

// TestARowThatWasNeverHeldCannotLeave goes through the days with new
// processes and with one, with an epoch that fails at each of its steps and
// is tried again, and with an epoch that memory holds and one read in
// pieces.
func TestARowThatWasNeverHeldCannotLeave(t *testing.T) {
	crash := errors.New("crash")
	for kind, rule := range releaseRules {
		ends := releaseEnds(rule.name)
		for _, bound := range admitBounds {
			for _, point := range []hookPoint{"", hookAfterExec, hookAfterTables, hookAfterState, hookAfterCommit} {
				for _, restarts := range []bool{true, false} {
					t.Run(fmt.Sprintf("%s_%d_%s_restarts_%v", kind, bound, point, restarts), func(t *testing.T) {
						testLake := newLake(t)
						testLake.drop(releaseDays()[0]...)
						testLake.mustRun(releasePipeline(testLake, bound))
						failed := point == ""
						fails := withHook(func(_ string, at hookPoint, epoch uint64) error {
							if failed || at != point || epoch != 3 {
								return nil
							}
							failed = true
							return crash
						})
						retries := Retries(1)
						if restarts {
							retries = Retries(0)
						}
						for index, day := range releaseDays()[1:] {
							testLake.drop(day...)
							before := failed
							_, err := testLake.run(releasePipeline(testLake, bound, rule.options...), retries, fails)
							if restarts && failed != before {
								if err == nil {
									t.Fatal("the run did not fail")
								}
								testLake.mustRun(releasePipeline(testLake, bound, rule.options...))
							} else if err != nil {
								t.Fatal(err)
							}
							if got := snap(t, testLake, releaseTables); !sameTables(got, ends[index]) {
								t.Fatalf("after day %d:%s\nwant:%s", index+2, showTables(got), showTables(ends[index]))
							}
							// The event counts the rows that came, not those that left.
							// A process that dies on its commit writes none.
							if point == hookAfterCommit && restarts {
								continue
							}
							for _, event := range lastCommit(t, testLake.ckpt, "release").Tables {
								if want := []int64{1, 4, 0}[index]; event.Name == "totals" && event.Quarantined != want {
									t.Fatalf("the event of day %d counts %d rows held back, want %d", index+2, event.Quarantined, want)
								}
							}
						}
						if !failed {
							t.Fatal("no epoch failed")
						}
					})
				}
			}
		}
	}
}

// TestNeverHeldCrashMatrix crashes the epoch that takes back more than is
// held at each of its writes, so also between the commit of the quarantine
// table and that of the table. The next process ends where a run without a
// crash does, and so does the epoch after.
func TestNeverHeldCrashMatrix(t *testing.T) {
	for kind, rule := range releaseRules {
		ends := releaseEnds(rule.name)
		for _, bound := range admitBounds {
			t.Run(fmt.Sprintf("%s_%d", kind, bound), func(t *testing.T) {
				t.Parallel()
				store := crashfs.New()
				recorded := crashLake(t, store, 0)
				recorded.drop(releaseDays()[0]...)
				recorded.mustRun(releasePipeline(recorded, bound))
				for _, day := range releaseDays()[1:3] {
					recorded.drop(day...)
					if recorded.files == 2 {
						recorded.mustRun(releasePipeline(recorded, bound, rule.options...))
					}
				}
				mark := store.Mark()
				recorded.mustRun(releasePipeline(recorded, bound, rule.options...))
				for at := mark; at <= store.Len(); at++ {
					for _, model := range []crashfs.Model{crashfs.Kill, crashfs.PowerLoss} {
						crashed := crashLake(t, store.Image(at, model, false), recorded.files)
						for index, end := range ends[1:] {
							if index > 0 {
								crashed.drop(releaseDays()[3]...)
							}
							crashed.mustRun(releasePipeline(crashed, bound, rule.options...))
							if got := snap(t, crashed, releaseTables); !sameTables(got, end) {
								t.Fatalf("crashed at write %d (%s), day %d:%s\nwant:%s", at-mark, model, index+3, showTables(got), showTables(end))
							}
						}
					}
				}
			})
		}
	}
}

// TestNeverHeldInAnEpochThatTakesThePlaceOfAnother: the epoch fails with its
// tables committed, and the next process has another definition. It reads
// the same input under a later epoch, and first takes back what the failed
// one left.
func TestNeverHeldInAnEpochThatTakesThePlaceOfAnother(t *testing.T) {
	for kind, rule := range releaseRules {
		end := releaseEnds(rule.name)[1]
		for _, bound := range admitBounds {
			t.Run(fmt.Sprintf("%s_%d", kind, bound), func(t *testing.T) {
				testLake := newLake(t)
				for index, day := range releaseDays()[:2] {
					testLake.drop(day...)
					testLake.mustRun(releasePipeline(testLake, bound, rule.options[:len(rule.options)*index]...))
				}
				testLake.drop(releaseDays()[2]...)
				if _, err := testLake.run(releasePipeline(testLake, bound, rule.options...), Retries(0), withHook(func(_ string, at hookPoint, _ uint64) error {
					if at == hookAfterTables {
						return errors.New("crash")
					}
					return nil
				})); err == nil {
					t.Fatal("the run did not fail")
				}
				committed := committedEpoch(t, testLake, "release")
				changed := func() *dyn.Pipeline {
					pipeline := releasePipeline(testLake, bound, rule.options...)
					pipeline.MaterializedView("all", pipeline.ReadTable("landed").GroupBy().Agg(dyn.Count().As("n")))
					return pipeline
				}
				for range 2 { // and once more with nothing to do
					testLake.mustRun(changed())
					if got := snap(t, testLake, releaseTables); !sameTables(got, end) {
						t.Fatalf("got:%s\nwant:%s", showTables(got), showTables(end))
					}
				}
				if now := committedEpoch(t, testLake, "release"); now < committed+2 {
					t.Errorf("epoch %d came after epoch %d, so it took the place of none", now, committed)
				}
			})
		}
	}
}
