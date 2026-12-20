package engine

import (
	"fmt"
	"strings"
	"sync/atomic"
	"testing"

	dyn "github.com/uhstray-io/stream"
	"github.com/uhstray-io/stream/internal/crashfs"
	"github.com/uhstray-io/stream/plan"
	"github.com/uhstray-io/stream/source/files"
	"github.com/uhstray-io/stream/storage"
	"github.com/uhstray-io/stream/table"
)

// A crash in the middle of one large file. The recorded epoch of these
// cases reads a file of many times the memory bound, so it runs through the
// graph a piece at a time and stages every table's output as it goes. They
// are held to the crash matrix of acid_test.go as it stands: at every write
// of the epoch, under a process kill, a power loss and a power loss that
// cuts a write in half, every table holds the whole file or nothing of it,
// and the run after the crash ends with the tables of a clean run.

// largeBound is the memory bound of these cases. The large file of
// largeDays is about six times as much, and one epoch of it is a few dozen
// writes, each of which the matrix replays three times.
const largeBound = 1 << 10

// largeDays are the files of the three runs: a small one, the large one the
// matrix records, and a small one for the epoch after. The first has every
// kind of value the second has: a column that widens in a later epoch makes
// that epoch a recompute, which reads its sources whole.
func largeDays() [][]string {
	return [][]string{
		largeRecords(1, 9),
		largeRecords(10, 60),
		{largeRecord(90, 2), largeRecord(91, 13)},
	}
}

// largeRecord is one record. Every seventh has no user, every ninth a
// fraction in its amount, and the same few people come back through the
// whole file, so that an update late in it replaces what an early piece
// wrote.
func largeRecord(number, turn int) string {
	user := fmt.Sprintf(`"user":"u%d",`, turn%5)
	if turn%7 == 6 {
		user = ""
	}
	amount := fmt.Sprint(turn % 11)
	if turn%9 == 8 {
		amount += ".5"
	}
	return fmt.Sprintf(`{"id":%d,%s"person":%d,"amount":%s,"note":"%s"}`, number, user, turn%6, amount, strings.Repeat("x", 50))
}

func largeRecords(first, count int) []string {
	lines := make([]string, count)
	for index := range lines {
		lines[index] = largeRecord(first+index, index)
	}
	return lines
}

// withoutAmounts puts a record with no amount behind each tenth record, and
// one at the end of each day.
func withoutAmounts(days [][]string) [][]string {
	for day, lines := range days {
		var more []string
		for index, line := range lines {
			more = append(more, line)
			if index%10 == 9 || index == len(lines)-1 {
				from, upto := strings.Index(line, `"amount"`), strings.Index(line, `"note"`)
				more = append(more, strings.Replace(line[:from]+line[upto:], `"id":`, `"id":9`, 1))
			}
		}
		days[day] = more
	}
	return days
}

// largePipeline reads the landing folder under a memory bound and puts
// every way a table can take a large epoch into one pipeline: a table whose
// rows pass straight through and are partly quarantined, one under a gate
// on the whole epoch, aggregates that retract, a table that keeps the
// latest row of a key, and a join.
func largePipeline(lake *lake, bound int64, bronze ...dyn.TableOption) *dyn.Pipeline {
	pipeline := dyn.NewPipeline("large", dyn.Storage(lake.storage))
	source := files.Rows("raw", lake.landing, files.JSON, files.MemoryBound(bound))
	bronze = append([]dyn.TableOption{dyn.Expect("has_user", "user IS NOT NULL", dyn.Quarantine)}, bronze...)
	pipeline.StreamingTable("bronze", pipeline.FromSource(source), bronze...)
	pipeline.StreamingTable("silver", pipeline.ReadTable("bronze").Select("id", "user", "person", "amount"),
		dyn.Gate("one_per_id", "unique(id)", dyn.FailUpdate))
	pipeline.MaterializedView("gold", pipeline.ReadTable("silver").GroupBy("user").
		Agg(dyn.Sum("amount").As("total"), dyn.Count().As("n")))
	pipeline.AutoCDC("people", pipeline.ReadTable("bronze").Select("person", "id", "user"),
		dyn.Keys("person"), dyn.SequenceBy("id"))
	latest := pipeline.ReadTable("people").SelectExpr("person", "user AS lives_with")
	pipeline.MaterializedView("joined", pipeline.ReadTable("gold").Join(latest, "user = lives_with"))
	return pipeline
}

var largeTables = []string{"bronze", "bronze_quarantine", "silver", "gold", "people", "joined"}

// TestLargeFileCrashMatrix is the crash matrix over one large-file epoch.
func TestLargeFileCrashMatrix(t *testing.T) {
	contract := []dyn.TableOption{
		dyn.Contract(dyn.Column("id", dyn.Int).NotNull(), dyn.Column("user", dyn.String), dyn.Column("person", dyn.Int),
			dyn.Column("amount", dyn.Float), dyn.Column("note", dyn.String)),
		dyn.ContractKeys("id"),
	}
	for _, testCase := range []acidCase{{
		name: "large_file",
		def:  func(lake *lake, _ int) *dyn.Pipeline { return largePipeline(lake, largeBound) },
	}, {
		// The audit reads every staged file back before the commit.
		name: "large_file_contract",
		def:  func(lake *lake, _ int) *dyn.Pipeline { return largePipeline(lake, largeBound, contract...) },
	}, {
		// The contract holds rows back as they come, beside a rule that does.
		name: "large_file_contract_quarantine",
		days: withoutAmounts(largeDays()),
		def: func(lake *lake, _ int) *dyn.Pipeline {
			return largePipeline(lake, largeBound, dyn.OnViolation(dyn.ContractQuarantine),
				dyn.Contract(dyn.Column("id", dyn.Int).NotNull(), dyn.Column("user", dyn.String), dyn.Column("person", dyn.Int),
					dyn.Column("amount", dyn.Float).NotNull(), dyn.Column("note", dyn.String)))
		},
	}, {
		// Maintenance after the epoch, with no retention at all: an
		// optimize, a log cleanup and a vacuum of what the epoch replaced.
		name:  "large_file_managed",
		def:   func(lake *lake, _ int) *dyn.Pipeline { return largePipeline(lake, largeBound) },
		eopts: []Option{ManagedTables(acidPolicy())},
	}} {
		t.Run(testCase.name, func(t *testing.T) {
			t.Parallel()
			testCase.tables = largeTables
			if testCase.days == nil {
				testCase.days = largeDays()
			}
			var rounds roundCounter
			testCase.eopts = append(testCase.eopts, rounds.count())
			runCrashMatrix(t, testCase)
			// Without this the matrix could pass on the fast path.
			if most := rounds.most.Load(); most < 6 {
				t.Fatalf("no epoch took more than %d rounds, so the large file was not read in pieces", most)
			}
		})
	}
}

// TestLargeEpochIsFlushedOnce: however many files an epoch stages, it waits
// for the disk no more often than one that reads its file whole. Its data
// files and markers are deferred writes, which one later ordered write
// makes safe (ADR-0011), and only the epoch's last writes are waited for.
// TestEpochSyncs counts the flushes themselves, on macOS.
func TestLargeEpochIsFlushedOnce(t *testing.T) {
	waited := map[int64]int{}
	for _, bound := range []int64{wholeBound, largeBound} {
		store := crashfs.New()
		testLake := crashLake(t, store, 0)
		testLake.drop(largeRecords(1, 9)...)
		testLake.mustRun(largePipeline(testLake, bound))
		testLake.drop(largeRecords(10, 60)...)
		mark := store.Mark()
		testLake.mustRun(largePipeline(testLake, bound))
		staged := 0
		for _, write := range store.Ops()[mark:] {
			isData := strings.Contains(write.Key, "/data/") || strings.Contains(write.Key, "/_staging/")
			switch {
			case write.Mode == storage.WriteDurable:
				waited[bound]++
			case isData && write.Kind == crashfs.OpPut:
				staged++
				if write.Mode != storage.WriteDeferred {
					t.Errorf("%s is written %s, want deferred", write.Key, write.Mode)
				}
			}
			if isData && write.Mode == storage.WriteDurable {
				t.Errorf("the epoch waits for %s", write.Key)
			}
		}
		if bound == largeBound && staged < 20 {
			t.Fatalf("the large file staged %d objects, so it was not read in pieces", staged)
		}
	}
	if waited[largeBound] != waited[wholeBound] {
		t.Errorf("read in pieces the epoch waits for %d writes, read whole for %d", waited[largeBound], waited[wholeBound])
	}
}

// roundCounter counts the rounds of each epoch, and keeps the most any
// epoch took.
type roundCounter struct{ current, most atomic.Int64 }

func (counter *roundCounter) count() Option {
	return withHook(func(_ string, point hookPoint, _ uint64) error {
		switch point {
		case hookAfterPiece:
			counter.most.Store(max(counter.most.Load(), counter.current.Add(1)))
		case hookAfterExec:
			counter.current.Store(0)
		}
		return nil
	})
}

// After a crash the files an epoch staged are named by nothing. The run
// after it takes away the marker that protected them, and a vacuum then
// deletes them, so a crash in a large epoch leaks no space for good.
func TestCrashedLargeEpochLeavesNothingBehind(t *testing.T) {
	testLake := newLake(t)
	testLake.drop(largeRecords(10, 60)...)
	// A crash, unlike a failure, leaves what it staged: the hook copies the
	// tables as they are in the middle of the epoch.
	copied := memURL("crashed")
	rounds := 0
	testLake.mustRun(largePipeline(testLake, largeBound), withHook(func(_ string, point hookPoint, _ uint64) error {
		if point == hookAfterPiece {
			if rounds++; rounds == 4 {
				for _, name := range largeTables {
					copyObjects(t, plan.TableLocation(testLake.storage, name), plan.TableLocation(copied, name))
				}
			}
		}
		return nil
	}))
	want := snap(t, testLake, largeTables)

	crashed := &lake{t: t, landing: testLake.landing, storage: copied, ckpt: memURL("ckpt"), files: testLake.files}
	location := plan.TableLocation(copied, "bronze")
	if staged := countObjects(t, location, "data/"); staged < 3 {
		t.Fatalf("the crash left %d staged files, want one a round", staged)
	}
	crashed.mustRun(largePipeline(crashed, largeBound))
	if got := snap(t, crashed, largeTables); !sameTables(got, want) {
		t.Fatalf("after recovery:%s\nwant:%s", showTables(got), showTables(want))
	}
	if markers := countObjects(t, location, "_staging/"); markers != 0 {
		t.Fatalf("%d staging markers are left", markers)
	}
	if _, err := table.Vacuum(t.Context(), location, table.Retention(1), table.AllowShortRetention()); err != nil {
		t.Fatal(err)
	}
	commits, err := table.Log(t.Context(), location)
	if err != nil || len(commits) != 1 {
		t.Fatalf("bronze has %d versions, %v; want the epoch's one", len(commits), err)
	}
	if files := countObjects(t, location, "data/"); files != len(commits[0].Adds) {
		t.Fatalf("%d data files are left after a vacuum, want the %d the log names", files, len(commits[0].Adds))
	}
}
