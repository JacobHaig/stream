package engine

import (
	"bytes"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"testing"

	dyn "github.com/uhstray-io/stream"
	"github.com/uhstray-io/stream/internal/crashfs"
	"github.com/uhstray-io/stream/plan"
	"github.com/uhstray-io/stream/source/files"
)

var newDataOnly = dyn.RefreshPolicy(dyn.RefreshNewDataOnly)

// olderRules are the rules that keep a total that is NULL out of a table.
var olderRules = map[string][]dyn.TableOption{
	"expect_drop":         {dyn.Expect("total_known", "total IS NOT NULL", dyn.Drop)},
	"expect_quarantine":   {dyn.Expect("total_known", "total IS NOT NULL", dyn.Quarantine)},
	"contract_drop":       {dyn.Contract(dyn.Column("total", dyn.Int).NotNull()), dyn.OnViolation(dyn.ContractDrop)},
	"contract_quarantine": {dyn.Contract(dyn.Column("total", dyn.Int).NotNull()), dyn.OnViolation(dyn.ContractQuarantine)},
}

// rawFiles are the landed files, read in pieces of at most bound bytes.
func rawFiles(testLake *lake, bound int64) *files.RowsSource {
	return files.Rows("raw", testLake.landing, files.JSON, files.MemoryBound(bound))
}

// olderPipeline is a view of the users' totals with the options given, and
// tables that read it: one that stores its rows and one that counts them.
func olderPipeline(testLake *lake, bound int64, totals, below []dyn.TableOption) *dyn.Pipeline {
	pipeline := dyn.NewPipeline("older", dyn.Storage(testLake.storage))
	pipeline.StreamingTable("landed", pipeline.FromSource(rawFiles(testLake, bound)))
	pipeline.MaterializedView("users", pipeline.ReadTable("landed").GroupBy("user", "city").Agg(dyn.Sum("amount").As("total")))
	pipeline.MaterializedView("totals", pipeline.ReadTable("users").Select("city", "total"), totals...)
	pipeline.MaterializedView("copied", pipeline.ReadTable("totals").Select("*"), below...)
	pipeline.MaterializedView("cities", pipeline.ReadTable("totals").GroupBy("city").Agg(dyn.Count().As("n")), below...)
	return pipeline
}

// with returns options with more, in a slice of its own.
func with(options []dyn.TableOption, more ...dyn.TableOption) []dyn.TableOption {
	return append(slices.Clone(options), more...)
}

// olderDay is one day of the pipeline: its input, its definition, and what
// the tables hold at its end.
type olderDay struct {
	lines       []string
	rule        bool
	policy      bool
	totals, all map[string]int64 // what totals holds, and the tables below it
	cities      map[string]int64
}

func (day olderDay) options(rule []dyn.TableOption) []dyn.TableOption {
	var options []dyn.TableOption
	if day.rule {
		options = with(options, rule...)
	}
	if day.policy {
		options = with(options, newDataOnly)
	}
	return options
}

// olderDays: the rule keeps three users of rome out of totals. It is then
// removed with new_data_only, and the policy is removed the day after. As
// those users get an amount, the view takes back rows that totals never had,
// on the last day together with one that it has. The tables below have no
// policy. They are recomputed over the history, which has all of the rows.
func olderDays() []olderDay {
	const romeNull, osloNull = "city=rome:string", "city=oslo:string"
	rome := func(total int) string { return fmt.Sprintf("city=rome:string total=%d:int", total) }
	const osloThree = "city=oslo:string total=3:int"
	count := func(rome, oslo int) map[string]int64 {
		counts := map[string]int64{fmt.Sprintf("city=rome:string n=%d:int", rome): 1}
		if oslo > 0 {
			counts[fmt.Sprintf("city=oslo:string n=%d:int", oslo)] = 1
		}
		return counts
	}
	return []olderDay{{
		lines: append(amounts("rome", 1, "a"), amounts("rome", "null", "b", "c", "d")...), rule: true, policy: true,
		totals: map[string]int64{rome(1): 1}, all: map[string]int64{rome(1): 1}, cities: count(1, 0),
	}, {
		lines: append(amounts("rome", 2, "b"), amounts("oslo", "null", "e")...), policy: true,
		totals: map[string]int64{rome(1): 1, rome(2): 1, osloNull: 1},
		all:    map[string]int64{rome(1): 1, rome(2): 1, osloNull: 1, romeNull: 2}, cities: count(4, 1),
	}, {
		lines:  slices.Concat(amounts("rome", 2, "c"), amounts("oslo", 3, "e")),
		totals: map[string]int64{rome(1): 1, rome(2): 2, osloThree: 1},
		all:    map[string]int64{rome(1): 1, rome(2): 2, osloThree: 1, romeNull: 1}, cities: count(4, 1),
	}, {
		lines:  amounts("rome", "null", "f"),
		totals: map[string]int64{rome(1): 1, rome(2): 2, osloThree: 1, romeNull: 1},
		all:    map[string]int64{rome(1): 1, rome(2): 2, osloThree: 1, romeNull: 2}, cities: count(5, 1),
	}, {
		lines:  slices.Concat(amounts("rome", 2, "d", "f"), amounts("oslo", 3, "g", "h", "i", "j")),
		totals: map[string]int64{rome(1): 1, rome(2): 4, osloThree: 5},
		all:    map[string]int64{rome(1): 1, rome(2): 4, osloThree: 5}, cities: count(5, 5),
	}}
}

var olderTables = []string{"totals", "copied", "cities"}

func (day olderDay) check(t *testing.T, testLake *lake, what string) {
	t.Helper()
	want := map[string]map[string]int64{"totals": day.totals, "copied": day.all, "cities": day.cities}
	if got := snap(t, testLake, olderTables); !sameTables(got, want) {
		t.Fatalf("%s:%s\nwant:%s", what, showTables(got), showTables(want))
	}
}

// exported returns the pipeline with a sink on totals.
func exported(t *testing.T, pipeline *dyn.Pipeline, sink *deltaSink) Pipeline {
	t.Helper()
	built, err := pipeline.Plan()
	if err != nil {
		t.Fatal(err)
	}
	for _, info := range built.Tables {
		if info.Name == "totals" {
			info.Sinks = append(info.Sinks, sink)
		}
	}
	return FromPlan(built)
}

// sum adds up what a sink was given, and fails if a row is ever there less
// than no times.
func (sink *deltaSink) sum(t *testing.T) map[string]int64 {
	t.Helper()
	total := map[string]int64{}
	for _, epoch := range slices.Sorted(maps.Keys(sink.epochs)) {
		for text, weight := range sink.epochs[epoch] {
			switch total[text] += weight; {
			case total[text] < 0:
				t.Fatalf("epoch %d leaves the sink with %d of %s", epoch, total[text], text)
			case total[text] == 0:
				delete(total, text)
			}
		}
	}
	return total
}

// TestATableGivesUpOnlyWhatItHolds goes through the days, with an epoch of
// one of them failing at one of its steps and tried again by the same
// process or the next. The sink gets the change the table commits.
func TestATableGivesUpOnlyWhatItHolds(t *testing.T) {
	smallRecompute(t)
	for name, rule := range olderRules {
		for _, bound := range admitBounds {
			for _, point := range []hookPoint{hookAfterExec, hookAfterTables, hookAfterState, hookAfterCommit} {
				for _, restarts := range []bool{true, false} {
					for failing := 1; failing <= 4; failing++ {
						t.Run(fmt.Sprintf("%s_%d_%s_restarts_%v_day_%d", name, bound, point, restarts, failing+1), func(t *testing.T) {
							testLake, sink := newLake(t), &deltaSink{epochs: map[uint64]map[string]int64{}}
							for index, day := range olderDays() {
								testLake.drop(day.lines...)
								pipeline := exported(t, olderPipeline(testLake, bound, day.options(rule), nil), sink)
								failed := index != failing
								retries := 1
								if restarts {
									retries = 0
								}
								_, err := testLake.run(pipeline, Retries(retries), withHook(func(_ string, at hookPoint, _ uint64) error {
									if failed || at != point {
										return nil
									}
									failed = true
									return errCrash
								}))
								if !failed {
									t.Fatal("no epoch failed")
								}
								if index == failing && restarts {
									if err == nil {
										t.Fatal("the run did not fail")
									}
									testLake.mustRun(pipeline)
								} else if err != nil {
									t.Fatal(err)
								}
								day.check(t, testLake, fmt.Sprintf("after day %d", index+1))
								if got := sink.sum(t); !maps.Equal(got, day.totals) {
									t.Fatalf("after day %d the sink adds up to %v, want %v", index+1, got, day.totals)
								}
							}
						})
					}
				}
			}
		}
	}
}

// TestOlderRowsCrashMatrix crashes the epoch that removes the rule, and one
// after it, at each of their writes. The processes after that one end where a
// run without a crash does.
func TestOlderRowsCrashMatrix(t *testing.T) {
	days := olderDays()
	for _, name := range []string{"expect_drop", "contract_quarantine"} {
		for _, crashes := range []int{1, 4} {
			t.Run(fmt.Sprintf("%s_day_%d", name, crashes+1), func(t *testing.T) {
				t.Parallel()
				pipeline := func(testLake *lake, day int) *dyn.Pipeline {
					return olderPipeline(testLake, wholeBound, days[day].options(olderRules[name]), nil)
				}
				store := crashfs.New()
				recorded := crashLake(t, store, 0)
				for index := range crashes {
					recorded.drop(days[index].lines...)
					recorded.mustRun(pipeline(recorded, index))
				}
				recorded.drop(days[crashes].lines...)
				mark := store.Mark()
				recorded.mustRun(pipeline(recorded, crashes))
				for at := mark; at <= store.Len(); at++ {
					for _, model := range []crashfs.Model{crashfs.Kill, crashfs.PowerLoss} {
						crashed := crashLake(t, store.Image(at, model, false), recorded.files)
						for index := crashes; index < len(days); index++ {
							if index > crashes {
								crashed.drop(days[index].lines...)
							}
							crashed.mustRun(pipeline(crashed, index))
							days[index].check(t, crashed, fmt.Sprintf("crashed at write %d (%s), after day %d", at-mark, model, index+1))
						}
					}
				}
			})
		}
	}
}

// marked returns the tables that the last commit marks.
func marked(t *testing.T, testLake *lake, pipeline string) []string {
	t.Helper()
	commit, err := (checkpoints{ckptBucket(t, testLake.ckpt, pipeline)}).readCommit(t.Context(), committedEpoch(t, testLake, pipeline))
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for name, table := range commit.Tables {
		if table.OlderRows {
			names = append(names, name)
		}
	}
	slices.Sort(names)
	return names
}

// refresh runs the pipeline with a full refresh.
func refresh(t *testing.T, testLake *lake, pipeline Pipeline) {
	t.Helper()
	engine := New(testOpts(testLake.ckpt)...)
	if err := engine.Add(pipeline, Triggered(), FullRefresh()); err != nil {
		t.Fatal(err)
	}
	if err := engine.Run(t.Context()); err != nil {
		t.Fatal(err)
	}
}

// TestTheMarkOfOlderRows: it comes with the change and not with the policy,
// stays when the policy goes, and ends with a recompute or a full refresh.
func TestTheMarkOfOlderRows(t *testing.T) {
	smallRecompute(t)
	rule := olderRules["expect_drop"]
	for _, end := range []string{"recompute", "refresh"} {
		t.Run(end, func(t *testing.T) {
			testLake := newLake(t)
			wantMarked := func(what string, want ...string) {
				t.Helper()
				if got := marked(t, testLake, "older"); !slices.Equal(got, want) {
					t.Errorf("%s: marked %v, want %v", what, got, want)
				}
			}
			for index, day := range olderDays()[:4] {
				testLake.drop(day.lines...)
				testLake.mustRun(olderPipeline(testLake, wholeBound, day.options(rule), nil))
				if index == 0 {
					wantMarked("with the policy and no change")
				} else {
					wantMarked(fmt.Sprintf("after day %d", index+1), "totals")
				}
			}
			whole := olderDays()[3]
			whole.totals = whole.all
			if end == "refresh" {
				refresh(t, testLake, olderPipeline(testLake, wholeBound, nil, nil))
			} else {
				// A rule that keeps nothing out is another definition.
				testLake.mustRun(olderPipeline(testLake, wholeBound, []dyn.TableOption{dyn.Expect("a_city", "city IS NOT NULL", dyn.Drop)}, nil))
			}
			wantMarked("after the " + end)
			whole.check(t, testLake, "after the "+end)
		})
	}
}

// TestAWrongWeightInAnUnmarkedTableIsReported: only a marked table is spared
// what it does not hold. Any other table that is told to take out such a row
// is damaged for a reason this engine does not know, and must say so.
func TestAWrongWeightInAnUnmarkedTableIsReported(t *testing.T) {
	testLake := newLake(t)
	days := olderDays()
	for _, day := range days[:2] {
		testLake.drop(day.lines...)
		testLake.mustRun(olderPipeline(testLake, wholeBound, day.options(olderRules["expect_drop"]), nil))
	}
	bucket, epoch := ckptBucket(t, testLake.ckpt, "older"), committedEpoch(t, testLake, "older")
	commit, err := (checkpoints{bucket}).readCommit(t.Context(), epoch)
	if err != nil {
		t.Fatal(err)
	}
	table := commit.Tables["totals"]
	table.OlderRows = false
	commit.Tables["totals"] = table
	content, err := json.Marshal(commit)
	if err != nil {
		t.Fatal(err)
	}
	if err := bucket.Put(t.Context(), epochKey(commitsDir, epoch, ".json"), bytes.NewReader(content)); err != nil {
		t.Fatal(err)
	}
	testLake.drop(days[2].lines...)
	testLake.mustRun(olderPipeline(testLake, wholeBound, nil, nil))
	_, _, err = defaultTables.snapshot(t.Context(), plan.TableLocation(testLake.storage, "totals"))
	wants(t, errorText(t, err, "a table that gave up what it did not hold"), "negative total weight")
}

// TestCheckpointsOfOtherVersions: a checkpoint without the mark, of version
// 2, is read and goes on. One of a later version is refused, as this one is
// by a build that knows version 2 only.
func TestCheckpointsOfOtherVersions(t *testing.T) {
	for version, readable := range map[int]bool{1: false, 2: true, 3: true, 4: false} {
		testLake := newLake(t)
		day := olderDays()[0]
		testLake.drop(day.lines...)
		testLake.mustRun(olderPipeline(testLake, wholeBound, nil, nil))
		bucket, epoch := ckptBucket(t, testLake.ckpt, "older"), committedEpoch(t, testLake, "older")
		commit, err := (checkpoints{bucket}).readCommit(t.Context(), epoch)
		if err != nil {
			t.Fatal(err)
		}
		if commit.State.Version != 3 {
			t.Fatalf("a commit is written with version %d, want 3", commit.State.Version)
		}
		commit.State.Version = version
		content, err := json.Marshal(commit)
		if err != nil {
			t.Fatal(err)
		}
		if err := bucket.Put(t.Context(), epochKey(commitsDir, epoch, ".json"), bytes.NewReader(content)); err != nil {
			t.Fatal(err)
		}
		testLake.drop(amounts("oslo", 1, "z")...)
		_, err = testLake.run(olderPipeline(testLake, wholeBound, nil, nil))
		if readable && err != nil {
			t.Errorf("version %d: %v", version, err)
		}
		if !readable {
			wants(t, errorText(t, err, fmt.Sprintf("version %d", version)), "reads versions 2 to 3", "full refresh")
		}
	}
}

// guardCase is a change of definition that keeps rows or state. before and
// after build the pipeline on a lake.
type guardCase struct {
	name          string
	before, after func(testLake *lake) *dyn.Pipeline
	refused       []string // what the error says, nil if the change is fine
	ways          map[string]func(testLake *lake) *dyn.Pipeline
}

// guardPipeline has the view of olderPipeline, with one thing more.
func guardPipeline(testLake *lake, totals, below []dyn.TableOption, more func(pipeline *dyn.Pipeline)) *dyn.Pipeline {
	pipeline := olderPipeline(testLake, wholeBound, totals, below)
	if more != nil {
		more(pipeline)
	}
	return pipeline
}

func guardCases() []guardCase {
	rule := olderRules["expect_drop"]
	policy := []dyn.TableOption{newDataOnly}
	build := func(totals, below []dyn.TableOption, more func(*dyn.Pipeline)) func(*lake) *dyn.Pipeline {
		return func(testLake *lake) *dyn.Pipeline { return guardPipeline(testLake, totals, below, more) }
	}
	gate := dyn.Gate("rows", "row_count() >= 0", dyn.Warn)
	busy := func(condition, from string) func(*dyn.Pipeline) {
		return func(pipeline *dyn.Pipeline) {
			pipeline.MaterializedView("busy", pipeline.ReadTable(from).Where(condition).GroupBy("city").Agg(dyn.Count().As("n")), newDataOnly)
		}
	}
	return []guardCase{
		{name: "a count below keeps its state", before: build(with(rule, newDataOnly), policy, nil), after: build(policy, policy, nil),
			refused: []string{"table totals", "state of table cities", "new_data_only", "Nothing was written"},
			ways: map[string]func(*lake) *dyn.Pipeline{
				"undo it":                    build(with(rule, newDataOnly), policy, nil),
				"recompute the tables below": build(policy, nil, nil),
			}},
		{name: "the table's own gate follows what it holds",
			before: func(testLake *lake) *dyn.Pipeline { return releaseShape(testLake, with(rule, newDataOnly, gate)) },
			after:  func(testLake *lake) *dyn.Pipeline { return releaseShape(testLake, with(policy, gate)) }},
		{name: "its own count over rows that can be taken back", before: build(nil, nil, busy("total > 5", "users")), after: build(nil, nil, busy("total > 0", "users")),
			refused: []string{"state of table busy"}},
		{name: "its own count over rows that only come", before: build(nil, nil, busy("amount > 5", "landed")), after: build(nil, nil, busy("amount > 0", "landed"))},
		{name: "a rule that comes", before: build(policy, policy, nil), after: build(with(rule, newDataOnly), policy, nil)},
		{name: "a rule that holds what it dropped", before: build(with(rule, newDataOnly), policy, nil),
			after: build(with(olderRules["expect_quarantine"], newDataOnly), policy, nil)},
		{name: "nothing below keeps state", before: func(testLake *lake) *dyn.Pipeline {
			return releaseShape(testLake, with(rule, newDataOnly))
		}, after: func(testLake *lake) *dyn.Pipeline { return releaseShape(testLake, policy) }},
		{name: "a table beside it has the policy and keeps its state", before: build(with(rule, newDataOnly), nil, busy("amount > 0", "landed")),
			after: build(policy, nil, busy("amount > 0", "landed"))},
		{name: "a table that only gains rows", before: func(testLake *lake) *dyn.Pipeline { return gainPipeline(testLake, "amount > 5") },
			after: func(testLake *lake) *dyn.Pipeline { return gainPipeline(testLake, "amount > 0") }},
	}
}

// releaseShape is a view and a table that stores its rows, both with
// new_data_only, and nothing that keeps state about them.
func releaseShape(testLake *lake, totals []dyn.TableOption) *dyn.Pipeline {
	pipeline := dyn.NewPipeline("older", dyn.Storage(testLake.storage))
	pipeline.StreamingTable("landed", pipeline.FromSource(files.Rows("raw", testLake.landing, files.JSON)))
	pipeline.MaterializedView("users", pipeline.ReadTable("landed").GroupBy("user", "city").Agg(dyn.Sum("amount").As("total")))
	pipeline.MaterializedView("totals", pipeline.ReadTable("users").Select("city", "total"), totals...)
	pipeline.MaterializedView("copied", pipeline.ReadTable("totals").Select("*"), newDataOnly)
	pipeline.MaterializedView("cities", pipeline.ReadTable("users").GroupBy("city").Agg(dyn.Count().As("n")), newDataOnly)
	return pipeline
}

// gainPipeline filters a stream and counts what is left, all with the policy.
func gainPipeline(testLake *lake, condition string) *dyn.Pipeline {
	pipeline := dyn.NewPipeline("older", dyn.Storage(testLake.storage))
	pipeline.StreamingTable("totals", pipeline.FromSource(files.Rows("raw", testLake.landing, files.JSON)).Where(condition), newDataOnly)
	pipeline.StreamingTable("copied", pipeline.ReadTable("totals").Select("*"), newDataOnly)
	pipeline.MaterializedView("cities", pipeline.ReadTable("totals").GroupBy("city").Agg(dyn.Count().As("n")), newDataOnly)
	return pipeline
}

// TestAChangeThatTheStateCannotFollowIsRefused: before anything is written,
// and only for the tables it is about.
func TestAChangeThatTheStateCannotFollowIsRefused(t *testing.T) {
	smallRecompute(t)
	days := olderDays()
	for _, testCase := range guardCases() {
		start := func(t *testing.T) *lake {
			testLake := newLake(t)
			testLake.drop(days[0].lines...)
			testLake.mustRun(testCase.before(testLake))
			testLake.drop(days[1].lines...)
			return testLake
		}
		t.Run(testCase.name, func(t *testing.T) {
			testLake := start(t)
			if testCase.refused == nil {
				for _, day := range days[2:] {
					testLake.mustRun(testCase.after(testLake))
					snap(t, testLake, olderTables) // fails if one cannot be read
					testLake.drop(day.lines...)
				}
				return
			}
			before, epoch := snap(t, testLake, olderTables), committedEpoch(t, testLake, "older")
			for range 2 {
				_, err := testLake.run(testCase.after(testLake))
				wants(t, errorText(t, err, "a change the state cannot follow"), testCase.refused...)
				if got := snap(t, testLake, olderTables); !sameTables(got, before) || committedEpoch(t, testLake, "older") != epoch {
					t.Fatalf("the refused run left epoch %d and:%s\nwant epoch %d and:%s",
						committedEpoch(t, testLake, "older"), showTables(got), epoch, showTables(before))
				}
			}
		})
		for way, build := range testCase.ways {
			t.Run(testCase.name+"_"+way, func(t *testing.T) {
				testLake := start(t)
				if _, err := testLake.run(testCase.after(testLake)); err == nil {
					t.Fatal("the change was not refused")
				}
				testLake.mustRun(build(testLake))
				snap(t, testLake, olderTables)
			})
		}
	}
	t.Run("a full refresh", func(t *testing.T) {
		testCase := guardCases()[0]
		testLake := newLake(t)
		testLake.drop(days[0].lines...)
		testLake.mustRun(testCase.before(testLake))
		testLake.drop(days[1].lines...)
		refresh(t, testLake, testCase.after(testLake))
		day := days[1]
		day.totals = day.all
		day.check(t, testLake, "after the full refresh")
	})
}

// TestAReaderOfATableWithOlderRows: once a table has them, a view that counts
// its rows cannot be computed from what it holds. A view that stores them
// can, and is then spared the same rows. A view of another table is free.
func TestAReaderOfATableWithOlderRows(t *testing.T) {
	smallRecompute(t)
	days, rule := olderDays(), olderRules["contract_drop"]
	start := func(t *testing.T) *lake {
		testLake := newLake(t)
		for _, day := range days[:2] {
			testLake.drop(day.lines...)
			testLake.mustRun(olderPipeline(testLake, wholeBound, day.options(rule), nil))
		}
		return testLake
	}
	extra := func(testLake *lake, add func(*dyn.Pipeline)) *dyn.Pipeline {
		return guardPipeline(testLake, nil, nil, add)
	}
	t.Run("counts", func(t *testing.T) {
		testLake := start(t)
		before := snap(t, testLake, olderTables)
		testLake.drop(days[2].lines...)
		_, err := testLake.run(extra(testLake, func(pipeline *dyn.Pipeline) {
			pipeline.MaterializedView("sum", pipeline.ReadTable("totals").GroupBy().Agg(dyn.Count().As("n")))
		}))
		wants(t, errorText(t, err, "a count of older rows"), "table sum", "stored rows of table totals", "Nothing was written", "full refresh")
		if got := snap(t, testLake, olderTables); !sameTables(got, before) {
			t.Errorf("the refused run left:%s\nwant:%s", showTables(got), showTables(before))
		}
		testLake.mustRun(olderPipeline(testLake, wholeBound, nil, nil)) // undone
		days[2].check(t, testLake, "after the change was undone")
	})
	t.Run("stores", func(t *testing.T) {
		testLake := start(t)
		more := func(pipeline *dyn.Pipeline) {
			pipeline.MaterializedView("stored", pipeline.ReadTable("totals").Select("*"))
			pipeline.MaterializedView("beside", pipeline.ReadTable("users").GroupBy("city").Agg(dyn.Count().As("n")))
		}
		testLake.mustRun(extra(testLake, more))
		if got := marked(t, testLake, "older"); !slices.Equal(got, []string{"stored", "totals"}) {
			t.Errorf("marked %v, want stored and totals", got)
		}
		for index, day := range days[2:] {
			testLake.drop(day.lines...)
			testLake.mustRun(extra(testLake, more))
			day.check(t, testLake, fmt.Sprintf("after day %d", index+3))
			got := snap(t, testLake, []string{"stored", "beside"})
			if want := map[string]map[string]int64{"stored": day.totals, "beside": day.cities}; !sameTables(got, want) {
				t.Fatalf("after day %d:%s\nwant:%s", index+3, showTables(got), showTables(want))
			}
		}
	})
}

// TestAChangedFilterBesideARecompute: a count with another filter keeps its
// rows, while another table is recomputed. The state is then built from the
// history, so the count takes back a row it never stored. The row it did
// store stays beside the new one until a full refresh.
func TestAChangedFilterBesideARecompute(t *testing.T) {
	for _, bound := range admitBounds {
		testLake := newLake(t)
		build := func(condition string) *dyn.Pipeline {
			pipeline := dyn.NewPipeline("older", dyn.Storage(testLake.storage))
			pipeline.StreamingTable("landed", pipeline.FromSource(rawFiles(testLake, bound)))
			counted := pipeline.ReadTable("landed").Where(condition).GroupBy("city").Agg(dyn.Count().As("n"))
			pipeline.MaterializedView("kept", counted, newDataOnly)
			pipeline.MaterializedView("recomputed", counted)
			return pipeline
		}
		testLake.drop(amounts("rome", 1, "a", "b")...)
		testLake.drop(amounts("rome", 5, "c")...)
		testLake.mustRun(build("amount > 2"))
		for day, want := range []string{"city=rome:string n=4:int", "city=rome:string n=5:int"} {
			testLake.drop(amounts("rome", 6, "d")...)
			testLake.mustRun(build("amount > 0"))
			got := snap(t, testLake, []string{"kept", "recomputed"})
			if want := map[string]map[string]int64{"kept": {"city=rome:string n=1:int": 1, want: 1}, "recomputed": {want: 1}}; !sameTables(got, want) {
				t.Fatalf("bound %d, day %d:%s\nwant:%s", bound, day+2, showTables(got), showTables(want))
			}
		}
	}
}
