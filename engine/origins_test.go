package engine

import (
	"context"
	"fmt"
	"io"
	"maps"
	"slices"
	"strings"
	"testing"

	dyn "github.com/uhstray-io/stream"
	"github.com/uhstray-io/stream/internal/dataflow"
	"github.com/uhstray-io/stream/plan"
	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/source/files"
	"github.com/uhstray-io/stream/storage"
	"github.com/uhstray-io/stream/table"
	"github.com/uhstray-io/stream/zset"
)

// heldAt is how quarantineRows shows a row read from a landing file.
func heldAt(rules string, day, offset int, values string) string {
	return fmt.Sprintf("_rules=%s:string _source=raw:string _source_file=day-%03d.json:string _source_offset=%d:int %s", rules, day, offset, values)
}

func readFile(t *testing.T, location, key string) string {
	t.Helper()
	bucket, err := storage.Open(t.Context(), location)
	if err != nil {
		t.Fatal(err)
	}
	reader, err := bucket.Open(t.Context(), key)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	content, err := io.ReadAll(reader)
	if err != nil {
		t.Fatal(err)
	}
	return string(content)
}

// changesAt shows what each epoch changed in a table's quarantine table.
func changesAt(t *testing.T, testLake *lake, pipeline, name string) map[uint64]map[string]int64 {
	t.Helper()
	changed := map[uint64]map[string]int64{}
	writer := table.WriterID{Pipeline: pipeline, Table: QuarantineName(name)}
	location := QuarantineLocation(plan.TableLocation(testLake.storage, name))
	for batch, err := range table.Changes[row.Row](t.Context(), location, 0, table.AtEpoch(writer, committedEpoch(t, testLake, pipeline))) {
		if err != nil {
			t.Fatal(err)
		}
		if changed[batch.Commit.Epoch] == nil {
			changed[batch.Commit.Epoch] = map[string]int64{}
		}
		for _, change := range batch.Delta {
			changed[batch.Commit.Epoch][render(batch.Schema, change.Row)] += change.Weight
		}
	}
	return changed
}

// TestHeldRowsPointAtTheirBytes reads each held row's record back from the
// landing file with the three columns alone. The files hold equal records,
// blank lines, text of several bytes a letter, and a CSV record of two
// lines. Read in pieces, the answer is the same.
func TestHeldRowsPointAtTheirBytes(t *testing.T) {
	for _, testCase := range []struct {
		name    string
		format  files.Format
		content map[string]string
		// records are the held ones as they are in the files.
		records []string
	}{{
		name: "json", format: files.JSON,
		content: map[string]string{
			"one.json": "{\"id\":1,\"note\":\"é\"}\n\n{\"id\":-1}\n{\"id\":-1}\r\n  {\"id\":2}\n{\"id\":-2,\"note\":\"ü\"}",
			"two.json": "{\"id\":-1}\n{\"id\":3}\n",
		},
		records: []string{`{"id":-1}`, `{"id":-1}`, `{"id":-1}`, `{"id":-2,"note":"ü"}`},
	}, {
		name: "csv", format: files.CSV,
		content: map[string]string{
			"one.csv": "id,note\n1,é\n-1,\"two\nlines\"\n\n-2,plain\n",
			"two.csv": "note,id\nplain,-2\nok,4\n",
		},
		records: []string{"-1,\"two\nlines\"", "-2,plain", "plain,-2"},
	}} {
		t.Run(testCase.name, func(t *testing.T) {
			var tables []map[string]int64
			for _, bound := range []int64{wholeBound, 32} {
				testLake := newLake(t)
				for key, content := range testCase.content {
					putFile(t, testLake.landing, key, content)
				}
				pipeline := dyn.NewPipeline("shop", dyn.Storage(testLake.storage))
				source := files.Rows("raw", testLake.landing, testCase.format, files.MemoryBound(bound))
				pipeline.StreamingTable("bronze", pipeline.FromSource(source), dyn.Expect("positive", "id > 0", dyn.Quarantine))
				var rounds roundCounter
				testLake.mustRun(pipeline, rounds.count())
				if inPieces := rounds.most.Load() > 2; inPieces != (bound != wholeBound) {
					t.Fatalf("the bound %d gave %d rounds", bound, rounds.most.Load())
				}

				snapshot, err := table.Read(t.Context(), QuarantineLocation(plan.TableLocation(testLake.storage, "bronze")))
				if err != nil {
					t.Fatal(err)
				}
				var records []string
				for _, change := range snapshot.Rows {
					if change.Weight != 1 || change.Row.Get(1).Str() != "raw" {
						t.Errorf("held %v with weight %d, want one row of the source raw", change.Row, change.Weight)
					}
					content := readFile(t, testLake.landing, change.Row.Get(2).Str())
					rest := content[change.Row.Get(3).Int():]
					index := slices.IndexFunc(testCase.records, func(record string) bool { return strings.HasPrefix(rest, record) })
					if index < 0 {
						t.Fatalf("row %v points at %q, which is no held record", change.Row, rest)
					}
					records = append(records, testCase.records[index])
				}
				slices.Sort(records)
				if !slices.Equal(records, testCase.records) {
					t.Errorf("the held rows point at %q, want %q", records, testCase.records)
				}
				tables = append(tables, quarantineRows(t, testLake, "bronze"))
			}
			if !maps.Equal(tables[0], tables[1]) {
				t.Errorf("under a small memory bound %v, want %v", tables[1], tables[0])
			}
		})
	}
}

// TestRecomputeReleasesOnlyTheRowsTheRuleFrees is the example of the plan.
// A and B are each held back, in one epoch or in two. A new rule frees A.
// Both runs end with the same table, whose epoch of change is in its log:
// B has no entry there for the recompute.
func TestRecomputeReleasesOnlyTheRowsTheRuleFrees(t *testing.T) {
	rows := []string{heldAt("valid", 1, 0, "id=0:int"), heldAt("valid", 2, 0, "id=-5:int")}
	var ends []map[string]int64
	for _, together := range []bool{true, false} {
		testLake := newLake(t)
		build := func(condition string) *dyn.Pipeline {
			return bronzeOnly(testLake, dyn.Expect("valid", condition, dyn.Quarantine))
		}
		testLake.drop(`{"id":0}`)
		want := map[uint64]map[string]int64{1: {rows[0]: 1, rows[1]: 1}}
		if !together {
			testLake.mustRun(build("id > 0"))
			want = map[uint64]map[string]int64{1: {rows[0]: 1}, 2: {rows[1]: 1}}
		}
		testLake.drop(`{"id":-5}`)
		testLake.mustRun(build("id > 0"))
		testLake.mustRun(build("id >= 0"))
		want[uint64(len(want)+1)] = map[string]int64{rows[0]: -1}
		if got := changesAt(t, testLake, "shop", "bronze"); fmt.Sprint(got) != fmt.Sprint(want) {
			t.Errorf("together %v: the quarantine table changed by %v, want %v", together, got, want)
		}

		// A condition written another way holds the same rows back, so the
		// recompute has nothing to write.
		location := QuarantineLocation(plan.TableLocation(testLake.storage, "bronze"))
		before := tableVersion(t, location)
		testLake.mustRun(build("id > -1"))
		if after := tableVersion(t, location); after != before {
			t.Errorf("together %v: a recompute that changes no row wrote version %d", together, after)
		}
		ends = append(ends, quarantineRows(t, testLake, "bronze"))

		// Another name for the rule is another reason for each row.
		testLake.mustRun(bronzeOnly(testLake, dyn.Expect("not_negative", "id > -1", dyn.Quarantine)))
		renamed := map[string]int64{heldAt("not_negative", 2, 0, "id=-5:int"): 1}
		if got := quarantineRows(t, testLake, "bronze"); !maps.Equal(got, renamed) {
			t.Errorf("together %v: after the rule's new name %v, want %v", together, got, renamed)
		}
		// With no rule left, no row is held back.
		testLake.mustRun(bronzeOnly(testLake))
		if got := quarantineRows(t, testLake, "bronze"); len(got) != 0 {
			t.Errorf("together %v: with no rule %v is still held back", together, got)
		}
	}
	if want := map[string]int64{rows[1]: 1}; !maps.Equal(ends[0], want) || !maps.Equal(ends[1], want) {
		t.Errorf("the quarantine tables are %v, want %v both", ends, want)
	}
}

// TestHeldRowsAfterAFullRefreshAndNewDataOnly: a full refresh finds the
// same places again, and a rule for new data only leaves the held rows.
func TestHeldRowsAfterAFullRefreshAndNewDataOnly(t *testing.T) {
	testLake := newLake(t)
	rule := func(condition string, more ...dyn.TableOption) *dyn.Pipeline {
		return bronzeOnly(testLake, append(more, dyn.Expect("valid", condition, dyn.Quarantine))...)
	}
	testLake.drop(`{"id":0}`, `{"id":1}`)
	testLake.mustRun(rule("id > 0"))
	testLake.drop(`{"id":2}`, `{"id":0}`)
	testLake.mustRun(rule("id > 2", dyn.RefreshPolicy(dyn.RefreshNewDataOnly)))
	want := map[string]int64{
		heldAt("valid", 1, 0, "id=0:int"): 1,
		heldAt("valid", 2, 0, "id=2:int"): 1,
		heldAt("valid", 2, 9, "id=0:int"): 1,
	}
	if got := quarantineRows(t, testLake, "bronze"); !maps.Equal(got, want) {
		t.Fatalf("with a rule for new data only %v, want %v", got, want)
	}

	engine := New(testOpts(testLake.ckpt)...)
	if err := engine.Add(rule("id > 0"), Triggered(), FullRefresh()); err != nil {
		t.Fatal(err)
	}
	if err := engine.Run(t.Context()); err != nil {
		t.Fatal(err)
	}
	delete(want, heldAt("valid", 2, 0, "id=2:int"))
	if got := quarantineRows(t, testLake, "bronze"); !maps.Equal(got, want) {
		t.Fatalf("after a full refresh %v, want %v", got, want)
	}
}

// TestHeldEventsAndWidenedRowsKeepTheirPlace: an AUTO CDC table holds back
// the change events themselves, and a column that widens in a later file has
// all the rows read again, which are at the places they were.
func TestHeldEventsAndWidenedRowsKeepTheirPlace(t *testing.T) {
	testLake := newLake(t)
	build := func() *dyn.Pipeline {
		pipeline := dyn.NewPipeline("shop", dyn.Storage(testLake.storage))
		pipeline.AutoCDC("people", pipeline.ReadFiles("raw", testLake.landing, dyn.JSON),
			dyn.Keys("id"), dyn.SequenceBy("turn"), dyn.Expect("aged", "age > 0", dyn.Quarantine))
		return pipeline
	}
	testLake.drop(`{"id":1,"turn":1,"age":30}`, `{"id":1,"turn":2,"age":-1}`, `{"id":1,"turn":2,"age":-1}`)
	testLake.mustRun(build())
	want := map[string]int64{
		heldAt("aged", 1, 27, "id=1:int turn=2:int age=-1:int"): 1,
		heldAt("aged", 1, 54, "id=1:int turn=2:int age=-1:int"): 1,
	}
	if got := quarantineRows(t, testLake, "people"); !maps.Equal(got, want) {
		t.Errorf("the table holds %v back, want %v", got, want)
	}

	testLake.drop(`{"id":2,"turn":1,"age":0.5}`, `{"id":2,"turn":2,"age":-0.5}`)
	testLake.mustRun(build())
	want = map[string]int64{
		heldAt("aged", 1, 27, "id=1:int turn=2:int age=-1.0:float"): 1,
		heldAt("aged", 1, 54, "id=1:int turn=2:int age=-1.0:float"): 1,
		heldAt("aged", 2, 28, "id=2:int turn=2:int age=-0.5:float"): 1,
	}
	if got := quarantineRows(t, testLake, "people"); !maps.Equal(got, want) {
		t.Errorf("after the column widened the table holds %v back, want %v", got, want)
	}
}

// TestComputedRowsHaveNoPlace: a row that is not one record of a file says
// so with NULLs, also beside rows of the same table that are.
func TestComputedRowsHaveNoPlace(t *testing.T) {
	testLake := newLake(t)
	testLake.drop(`{"id":-1,"user":"a"}`, `{"id":-1,"user":"a"}`, `{"id":2,"user":"b"}`)
	pipeline := dyn.NewPipeline("shop", dyn.Storage(testLake.storage))
	positive := dyn.Expect("positive", "id > 0", dyn.Quarantine)
	raw := pipeline.ReadFiles("raw", testLake.landing, dyn.JSON).Select("id", "user")
	pipeline.StreamingTable("plain", raw)
	pipeline.StreamingTable("from_a_table", pipeline.ReadTable("plain").Select("*"), positive)
	pipeline.MaterializedView("unique_rows", raw.Distinct(), positive)
	pipeline.MaterializedView("joined", raw.Join(pipeline.ReadTable("plain").SelectExpr("id AS other"), "id = other").Select("id"), positive)
	pipeline.MaterializedView("summed", raw.GroupBy("user").Agg(dyn.Sum("id").As("id")), positive)
	pipeline.MaterializedView("mixed", raw.Where("user = 'a'").Union(raw.Distinct()), positive)
	testLake.mustRun(pipeline)

	for name, want := range map[string]map[string]int64{
		"from_a_table": {"_rules=positive:string id=-1:int user=a:string": 2},
		"unique_rows":  {"_rules=positive:string id=-1:int user=a:string": 1},
		"joined":       {"_rules=positive:string id=-1:int": 4},
		"summed":       {"_rules=positive:string user=a:string id=-2:int": 1},
		"mixed": {
			heldAt("positive", 1, 0, "id=-1:int user=a:string"):  1,
			heldAt("positive", 1, 21, "id=-1:int user=a:string"): 1,
			"_rules=positive:string id=-1:int user=a:string":     1,
		},
	} {
		if got := quarantineRows(t, testLake, name); !maps.Equal(got, want) {
			t.Errorf("%s holds %v back, want %v", name, got, want)
		}
	}
}

// TestContractQuarantineSaysWhere: a contract holds rows back with their
// places as a rule of the table does, whether the epoch is read whole or in
// pieces, and also rows a view stores added up.
func TestContractQuarantineSaysWhere(t *testing.T) {
	broken, plain := recordWithoutID(), largeRecords(0, 80)
	lines := slices.Concat(plain[:1], []string{broken}, plain[1:], []string{broken})
	size := 0
	for _, line := range plain {
		size += len(line) + 1
	}
	places := []int{len(plain[0]) + 1, size + len(broken) + 1}
	for _, view := range []bool{false, true} {
		for _, bound := range []int64{wholeBound, largeBound} {
			t.Run(fmt.Sprintf("view_%v_bound_%d", view, bound), func(t *testing.T) {
				testLake := largeLake(t, lines)
				pipeline := dyn.NewPipeline("ruled", dyn.Storage(testLake.storage))
				source := pipeline.FromSource(files.Rows("raw", testLake.landing, files.JSON, files.MemoryBound(bound)))
				options := recordContract(dyn.OnViolation(dyn.ContractQuarantine))
				if view {
					pipeline.MaterializedView("bronze", source, options...)
				} else {
					pipeline.StreamingTable("bronze", source, options...)
				}
				testLake.mustRun(pipeline)

				var got []int
				snapshot, err := table.Read(t.Context(), QuarantineLocation(plan.TableLocation(testLake.storage, "bronze")))
				if err != nil {
					t.Fatal(err)
				}
				for _, change := range snapshot.Rows {
					if change.Weight != 1 || change.Row.Get(0).Str() != "contract.id" || change.Row.Get(3).IsNull() {
						t.Fatalf("held %v with weight %d", change.Row, change.Weight)
					}
					got = append(got, int(change.Row.Get(3).Int()))
				}
				slices.Sort(got)
				if !slices.Equal(got, places) {
					t.Errorf("the held rows are at %v, want %v", got, places)
				}
				if stored, _ := testLake.rows("bronze"); len(stored) != len(plain) {
					t.Errorf("the table stores %d rows, want %d", len(stored), len(plain))
				}
				for _, event := range lastCommit(t, testLake.ckpt, "ruled").Tables {
					if event.Quarantined != 2 || event.Rows != len(plain) {
						t.Errorf("the event says %d rows and %d quarantined, want %d and 2", event.Rows, event.Quarantined, len(plain))
					}
				}
			})
		}
	}
}

// TestANewContractTakesStoredRowsOut: a table that gets a contract lets go
// of the rows it stored that break it, and its quarantine table gets them.
func TestANewContractTakesStoredRowsOut(t *testing.T) {
	testLake := newLake(t)
	testLake.drop(`{"id":1,"amount":10}`, `{"amount":3}`)
	testLake.mustRun(contracted(testLake))
	quarantining := append(orderContract(), dyn.OnViolation(dyn.ContractQuarantine))
	testLake.mustRun(contracted(testLake, quarantining...))
	stored, _ := testLake.rows("bronze")
	if want := map[string]int64{"id=1:int amount=10:int": 1}; !maps.Equal(stored, want) {
		t.Errorf("bronze %v, want %v", stored, want)
	}
	want := map[string]int64{heldAt("contract.id", 1, 21, "amount=3:int"): 1}
	if got := quarantineRows(t, testLake, "bronze"); !maps.Equal(got, want) {
		t.Errorf("quarantine %v, want %v", got, want)
	}
	// The next epoch adds to both.
	testLake.drop(`{"amount":4}`, `{"id":2,"amount":5}`)
	testLake.mustRun(contracted(testLake, quarantining...))
	want[heldAt("contract.id", 2, 0, "amount=4:int")] = 1
	if got := quarantineRows(t, testLake, "bronze"); !maps.Equal(got, want) {
		t.Errorf("after one more epoch the quarantine is %v, want %v", got, want)
	}
}

// TestAnOldQuarantineTableIsRefused: the columns of a stored table are found
// by their position, so one from before the source columns would be read
// wrong. The pipeline stops before it changes anything, says what to do,
// and a full refresh does it.
func TestAnOldQuarantineTableIsRefused(t *testing.T) {
	testLake := newLake(t)
	testLake.drop(`{"id":0}`)
	build := func() *dyn.Pipeline { return bronzeOnly(testLake, dyn.Expect("valid", "id > 0", dyn.Quarantine)) }
	testLake.mustRun(build())

	location := QuarantineLocation(plan.TableLocation(testLake.storage, "bronze"))
	if err := table.Drop(t.Context(), location); err != nil {
		t.Fatal(err)
	}
	writer, err := table.OpenWriter(t.Context(), location, table.WriterID{Pipeline: "shop", Table: QuarantineName("bronze")})
	if err != nil {
		t.Fatal(err)
	}
	old := row.MustSchema(row.Column{Name: QuarantineRulesColumn, Kind: row.KindString}, row.Column{Name: "id", Kind: row.KindInt})
	if _, _, err := writer.CommitRows(t.Context(), 1, old, zset.Batch[row.Row]{{Row: row.Make(row.String("valid"), row.Int(0)), Weight: 1}}); err != nil {
		t.Fatal(err)
	}

	testLake.drop(`{"id":1}`)
	before := stored(t, testLake.storage)
	_, err = testLake.run(build())
	wants(t, errorText(t, err, "a quarantine table without the source columns"), "bronze_quarantine", "full refresh")
	if after := stored(t, testLake.storage); !maps.Equal(after, before) {
		t.Error("the refused run changed the tables")
	}

	engine := New(testOpts(testLake.ckpt)...)
	if err := engine.Add(build(), Triggered(), FullRefresh()); err != nil {
		t.Fatal(err)
	}
	if err := engine.Run(t.Context()); err != nil {
		t.Fatalf("the full refresh failed: %v", err)
	}
	if got, want := quarantineRows(t, testLake, "bronze"), map[string]int64{heldAt("valid", 1, 0, "id=0:int"): 1}; !maps.Equal(got, want) {
		t.Errorf("after the full refresh %v, want %v", got, want)
	}
}

// TestAColumnOfTheQuarantineTableIsTaken: a table with a column of that name
// is refused if it can hold rows back, and left alone if not.
func TestAColumnOfTheQuarantineTableIsTaken(t *testing.T) {
	for _, added := range quarantineColumns {
		testLake := newLake(t)
		testLake.drop(fmt.Sprintf(`{"id":1,%q:"x"}`, added.Name))
		_, err := testLake.run(bronzeOnly(testLake, dyn.Expect("valid", "id > 0", dyn.Quarantine)))
		wants(t, errorText(t, err, "a column "+added.Name), "bronze", "column named "+added.Name, "rename it")
		if written(t, plan.TableLocation(testLake.storage, "bronze")) {
			t.Error("the refused run wrote the table")
		}
		testLake.mustRun(bronzeOnly(testLake, dyn.Expect("valid", "id > 0", dyn.Drop)))
	}
}

// TestOriginsOfAChangedBatchAreUnknown: a source that gives other rows than
// the file source inside it read does not give them false places.
func TestOriginsOfAChangedBatchAreUnknown(t *testing.T) {
	reader := &originReader{wanted: true}
	rows := zset.Batch[row.Row]{{Row: row.Make(row.Int(1)), Weight: 1}, {Row: row.Make(row.Int(2)), Weight: 1}}
	read := func(count int) dataflow.RowBatch {
		given := make([]files.Origin, count)
		for index := range given {
			given[index] = files.Origin{Source: "raw", File: "one.json", Offset: int64(index)}
		}
		reader.given = given
		return reader.attach(dataflow.RowBatch{Rows: rows}).(dataflow.RowBatch)
	}
	for _, count := range []int{0, 1, 3} {
		if batch := read(count); batch.Origins != nil {
			t.Errorf("%d origins for 2 rows gave %v", count, batch.Origins)
		}
	}
	if batch := read(2); len(batch.Origins) != 2 || batch.Origins[0].File != batch.Origins[1].File || batch.Origins[1].Offset != 1 {
		t.Errorf("got the origins %v", batch.Origins)
	}
	if ctx := context.Background(); (&originReader{}).reading(ctx) != ctx || (&originReader{}).planning(ctx) != ctx {
		t.Error("a source is asked for origins nothing needs")
	}
}
