package engine

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

	dyn "github.com/uhstray-io/stream"
	"github.com/uhstray-io/stream/format"
	"github.com/uhstray-io/stream/plan"
	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/source/files"
	"github.com/uhstray-io/stream/table"
	"github.com/uhstray-io/stream/typed"
	"github.com/uhstray-io/stream/zset"
)

// What judges an epoch read in pieces, and what else takes it: gates,
// contracts, auditors, sinks and typed pipelines. See largefile_test.go
// for the tables themselves.

// ruledPipeline is bronze over the landing files with the given options,
// and silver over bronze.
func ruledPipeline(testLake *lake, bound int64, bronze ...dyn.TableOption) *dyn.Pipeline {
	pipeline := dyn.NewPipeline("ruled", dyn.Storage(testLake.storage))
	source := files.Rows("raw", testLake.landing, files.JSON, files.MemoryBound(bound))
	pipeline.StreamingTable("bronze", pipeline.FromSource(source), bronze...)
	pipeline.StreamingTable("silver", pipeline.ReadTable("bronze").Select("*"))
	return pipeline
}

// recordContract promises an id in every record, and declares the rest.
func recordContract(options ...dyn.TableOption) []dyn.TableOption {
	return append([]dyn.TableOption{dyn.Contract(dyn.Column("id", dyn.Int).NotNull(), dyn.Column("user", dyn.String),
		dyn.Column("person", dyn.Int), dyn.Column("amount", dyn.Float), dyn.Column("note", dyn.String))}, options...)
}

// recordWithoutID breaks recordContract.
func recordWithoutID() string { return strings.Replace(largeRecord(5, 1), `"id":5,`, "", 1) }

// TestRulesJudgeTheWholeLargeEpoch: a gate and a contract give the verdict,
// the error text and the tables of the same file read whole. Each case is
// one that a verdict on a single piece would get wrong.
func TestRulesJudgeTheWholeLargeEpoch(t *testing.T) {
	plain := largeRecords(0, 80)
	repeated := append(slices.Clone(plain), largeRecord(0, 3)) // the same id in the first piece and in the last
	broken := slices.Concat(plain[:1], []string{recordWithoutID()}, plain[1:], []string{recordWithoutID()})
	for _, testCase := range []struct {
		name    string
		lines   []string
		options []dyn.TableOption
		refusal string // "" if the epoch commits
	}{
		{"gate_met_only_by_the_whole", plain, []dyn.TableOption{dyn.Gate("full", "row_count() >= 80", dyn.FailUpdate)}, ""},
		{"gate_broken_only_by_the_whole", plain, []dyn.TableOption{dyn.Gate("few", "row_count() <= 79", dyn.FailUpdate)}, "few"},
		{"gate_unique_across_pieces", repeated, []dyn.TableOption{dyn.Gate("once", "unique(id)", dyn.FailUpdate)}, "once"},
		{"gate_warn", repeated, []dyn.TableOption{dyn.Gate("once", "unique(id)")}, ""},
		{"contract_met", plain, recordContract(dyn.ContractKeys("id")), ""},
		{"contract_key_across_pieces", repeated, recordContract(dyn.ContractKeys("id")), "declared key"},
		{"contract_key_under_drop", repeated, recordContract(dyn.ContractKeys("id"), dyn.OnViolation(dyn.ContractDrop)), "declared key"},
		{"contract_fail", broken, recordContract(), "1 more contract violation"},
		{"contract_drop", broken, recordContract(dyn.OnViolation(dyn.ContractDrop)), ""},
		{"contract_quarantine", broken, recordContract(dyn.OnViolation(dyn.ContractQuarantine)), ""},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			tables := []string{"bronze", "bronze_quarantine", "silver"}
			whole, pieces := largeLake(t, testCase.lines), largeLake(t, testCase.lines)
			_, wholeErr := whole.run(ruledPipeline(whole, wholeBound, testCase.options...))
			_, piecesErr := pieces.run(ruledPipeline(pieces, largeBound, testCase.options...))
			if fmt.Sprint(piecesErr) != fmt.Sprint(wholeErr) {
				t.Fatalf("read in pieces: %v\nread whole: %v", piecesErr, wholeErr)
			}
			refused := testCase.refusal != ""
			if refused != (piecesErr != nil) || refused && !strings.Contains(piecesErr.Error(), testCase.refusal) {
				t.Fatalf("the epoch ended with %v, want %q", piecesErr, testCase.refusal)
			}
			got, want := snap(t, pieces, tables), snap(t, whole, tables)
			if !sameTables(got, want) {
				t.Fatalf("read in pieces:%s\nread whole:%s", showTables(got), showTables(want))
			}
			if refused != (len(got["bronze"]) == 0) {
				t.Fatalf("bronze holds %d rows after the verdict %v", len(got["bronze"]), piecesErr)
			}
			if refused {
				for _, name := range tables {
					if left := countObjects(t, plan.TableLocation(pieces.storage, name), ""); left != 0 {
						t.Errorf("the refused epoch left %d objects of %s", left, name)
					}
				}
			}
			if testCase.name == "contract_quarantine" && len(got["bronze_quarantine"]) == 0 {
				t.Fatal("nothing was quarantined")
			}
		})
	}
}

// epochAuditor records what it is shown of each table, and refuses one of
// them when told to.
type epochAuditor struct {
	refuse  string
	visible func() int // how many rows of the tables can be read by now
	early   int        // the sum of visible over the audits
	calls   map[string]int
	parts   map[string]int
	rows    map[string]map[row.Row]int64
}

func (auditor *epochAuditor) Name() string { return "epoch" }

func (auditor *epochAuditor) Audit(ctx context.Context, staged *Staged) error {
	auditor.calls[staged.Table]++
	auditor.early += auditor.visible()
	weights := map[row.Row]int64{}
	auditor.rows[staged.Table] = weights
	if err := staged.Each(ctx, func(rows zset.Batch[row.Row]) error {
		auditor.parts[staged.Table]++
		for _, change := range rows {
			if _, again := weights[change.Row]; again {
				return fmt.Errorf("row %v is shown twice", change.Row)
			}
			weights[change.Row] = change.Weight
		}
		return nil
	}); err != nil {
		return err
	}
	if staged.Table == auditor.refuse {
		return errors.New("refused by the test")
	}
	return nil
}

// TestAuditorSeesTheSettledEpoch: an Auditor runs once a table for the
// whole file, before any of it can be read, and is shown each row once with
// its net weight: a total that an early piece gave and a later one replaced
// is not there.
func TestAuditorSeesTheSettledEpoch(t *testing.T) {
	for _, refuse := range []string{"", "gold"} {
		testLake := largeLake(t, largeRecords(0, 80))
		auditor := &epochAuditor{refuse: refuse, calls: map[string]int{}, parts: map[string]int{}, rows: map[string]map[row.Row]int64{}}
		auditor.visible = func() int { return len(snap(t, testLake, []string{"bronze"})["bronze"]) }
		_, err := testLake.run(largePipeline(testLake, largeBound), Audit(auditor))
		if (err != nil) != (refuse != "") {
			t.Fatalf("refusing %q: %v", refuse, err)
		}
		if auditor.early != 0 {
			t.Error("the table could be read before the audit was over")
		}
		tables := snap(t, testLake, largeTables)
		for _, name := range []string{"bronze", "silver", "gold", "people", "joined"} {
			if auditor.calls[name] != 1 {
				t.Errorf("%s was audited %d times, want once", name, auditor.calls[name])
			}
			for content, weight := range auditor.rows[name] {
				if weight != 1 {
					t.Errorf("%s: the audit saw %v with weight %d in a first epoch", name, content, weight)
				}
			}
			want := len(auditor.rows[name])
			if refuse != "" {
				want = 0
			}
			if len(tables[name]) != want {
				t.Errorf("%s holds %d rows, want %d after refusing %q", name, len(tables[name]), want, refuse)
			}
		}
		if auditor.parts["bronze"] < 6 {
			t.Errorf("bronze was shown in %d parts, want one for each staged file", auditor.parts["bronze"])
		}
	}
}

// countingSink is a sink that cannot stage an epoch.
type countingSink struct {
	epochs []uint64
	rows   []int
}

func (sink *countingSink) Name() string { return "counting" }

func (sink *countingSink) Commit(_ context.Context, epoch uint64, delta plan.Batch) error {
	sink.epochs = append(sink.epochs, epoch)
	sink.rows = append(sink.rows, delta.Len())
	return nil
}

// TestLargeEpochFeedsSinks: an extra sink takes the epoch in one commit,
// with what the audit left of it, whether it can stage or not, and an epoch
// that is replayed after its tables committed adds nothing to it.
func TestLargeEpochFeedsSinks(t *testing.T) {
	testLake := largeLake(t, append(largeRecords(0, 80), recordWithoutID()))
	export := memURL("export")
	plain := &countingSink{}
	logical, err := ruledPipeline(testLake, largeBound, recordContract(dyn.OnViolation(dyn.ContractDrop))...).Plan()
	if err != nil {
		t.Fatal(err)
	}
	for _, node := range logical.Tables {
		if node.Name == "bronze" {
			node.Sinks = []plan.Sink{table.RowSink(export, table.WriterID{Pipeline: "ruled", Table: "export"}), plain}
		}
	}
	testLake.mustRun(FromPlan(logical), Retries(1), hookAt(hookAfterTables, errCrash))
	bronze, _ := testLake.rows("bronze")
	exported, _ := readRows(t, export)
	if len(bronze) != 80 {
		t.Fatalf("bronze holds %d rows, want 80", len(bronze))
	}
	equalMaps(t, "the export", exported, bronze)
	if commits, err := table.Log(t.Context(), export); err != nil || len(commits) != 1 {
		t.Fatalf("the export has %d commits (%v), want 1", len(commits), err)
	}
	if !slices.Equal(plain.epochs, []uint64{1, 1}) || !slices.Equal(plain.rows, []int{80, 80}) {
		t.Fatalf("the sink that cannot stage got epochs %v with %v rows, want the whole epoch once an attempt", plain.epochs, plain.rows)
	}
}

// TestTypedLargeFileIsOneEpoch: a typed source over a large file takes the
// same path, with its sinks, and is replayed after a failure.
func TestTypedLargeFileIsOneEpoch(t *testing.T) {
	lines := make([]string, 400)
	want := map[Order]int64{}
	totals := map[int64]int64{}
	for index := range lines {
		order := Order{ID: int64(index), Customer: int64(index % 7), Amount: int64(index % 13)}
		lines[index] = fmt.Sprintf(`{"id":%d,"customer":%d,"amount":%d}`, order.ID, order.Customer, order.Amount)
		want[order] = 1
		totals[order.Customer] += order.Amount
	}
	spend := map[typed.KV[int64, int64]]int64{}
	for customer, total := range totals {
		spend[typed.KV[int64, int64]{Key: customer, Value: total}] = 1
	}
	testLake := largeLake(t, lines)
	export := memURL("export")
	pipeline := typed.NewPipeline("typed", typed.Storage(testLake.storage))
	source := files.Source("raw", testLake.landing, format.JSONLines[Order](), files.MemoryBound(largeBound))
	orders := pipeline.StreamingTable("orders", pipeline.Read(source),
		typed.ExportTo[Order](table.Sink[Order](export, table.WriterID{Pipeline: "typed", Table: "export"})))
	pipeline.MaterializedView("spend", orders.GroupBy(orderCustomer).Sum(orderAmount))

	rounds, failed := 0, false
	testLake.mustRun(pipeline, Retries(1), withHook(func(_ string, point hookPoint, _ uint64) error {
		if point == hookAfterPiece {
			rounds++
		}
		if point == hookAfterTables && !failed {
			failed = true
			return errCrash
		}
		return nil
	}))
	if rounds < 12 || !failed {
		t.Fatalf("two attempts took %d rounds, want several each", rounds)
	}
	equalMaps(t, "orders", contents[Order](t, loc(testLake.storage, "orders")), want)
	equalMaps(t, "export", contents[Order](t, export), want)
	equalMaps(t, "spend", contents[typed.KV[int64, int64]](t, loc(testLake.storage, "spend")), spend)
	for _, location := range []string{loc(testLake.storage, "orders"), export, loc(testLake.storage, "spend")} {
		if commits, err := table.Log(t.Context(), location); err != nil || len(commits) != 1 {
			t.Errorf("%s has %d commits (%v), want 1", location, len(commits), err)
		}
	}
}
