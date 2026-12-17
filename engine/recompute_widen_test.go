package engine

import (
	"errors"
	"fmt"
	"maps"
	"strings"
	"testing"

	dyn "github.com/uhstray-io/stream"
	"github.com/uhstray-io/stream/internal/dataflow"
	"github.com/uhstray-io/stream/plan"
	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/source/files"
	"github.com/uhstray-io/stream/table"
	"github.com/uhstray-io/stream/zset"
)

// A source whose schema grows in the epoch that also gives a table a new
// definition for new data only.
//
// Such a recompute runs over the history and then over the new data
// (runNewDataApart in recompute.go). The history is read with the schema it
// ended with, and the graph is compiled for the one the new data brings.
// The tables must end as if the source had had the later schema all along,
// and the table with the new definition must keep the rows it had.

// growth is how the source's schema grows with its second file.
type growth struct {
	name string
	// first and later finish the lines of the first file and of those after
	// it. grown finishes the first file's as if the schema were the later
	// one from the start: the same data with nothing to grow. A held row is
	// stored with the byte its record starts at, so a line of first has to
	// be as long as its line of grown. The spaces at the end of first do
	// that. Without them the two files differ in every offset but the first,
	// and the tables would rightly differ too.
	first, later, grown func(index int) string
}

func amount(format string) func(index int) string {
	return func(index int) string { return fmt.Sprintf(format, index%11) }
}

var growths = []growth{
	{"widened", amount(`"amount":%d  `), amount(`"amount":%d.5`), amount(`"amount":%d.0`)},
	{"appended", amount(`"amount":%d             `), amount(`"amount":%d,"extra":"later"`), amount(`"amount":%d,"extra":null`)},
	{"widened_and_appended", amount(`"amount":%d               `), amount(`"amount":%d.5,"extra":7`), amount(`"amount":%d.0,"extra":null`)},
}

// grownLines are the lines of a file. One in seven has no user.
func grownLines(first, count int, finish func(index int) string) []string {
	lines := make([]string, count)
	for index := range lines {
		user := fmt.Sprintf(`"u%d"`, index%5)
		if index%7 == 6 {
			user = "null"
		}
		lines[index] = fmt.Sprintf(`{"id":%d,"user":%s,"person":%d,"note":"%s",%s}`,
			first+index, user, index%6, strings.Repeat("x", 50), finish(index))
	}
	return lines
}

// days are the files of three epochs.
func (grows growth) days() [][]string {
	return [][]string{grownLines(1, 20, grows.first), grownLines(21, 40, grows.later), grownLines(61, 15, grows.later)}
}

// silverLast is revisedPipeline without the tables below silver. Under
// keptRevised nothing but the source then needs a recompute.
func silverLast(testLake *lake, bound int64, revised revision) *dyn.Pipeline {
	pipeline := dyn.NewPipeline("revised", dyn.Storage(testLake.storage))
	source := files.Rows("raw", testLake.landing, files.JSON, files.MemoryBound(bound))
	pipeline.StreamingTable("bronze", pipeline.FromSource(source), dyn.Expect("good", revised.rule, dyn.Quarantine))
	options := []dyn.TableOption{dyn.Expect("small", revised.small, dyn.Quarantine)}
	if revised.keeps {
		options = append(options, dyn.RefreshPolicy(dyn.RefreshNewDataOnly))
	}
	pipeline.StreamingTable("silver", pipeline.ReadTable("bronze").Select("id", "user", "amount").Where(revised.where), options...)
	return pipeline
}

// keptShapes are the pipelines these tests run: one in which the new
// definition has a table below it recomputed, and one in which it does not.
var keptShapes = []struct {
	name   string
	define func(testLake *lake, bound int64, revised revision) *dyn.Pipeline
	tables []string
}{
	{"with_tables_below", revisedPipeline, revisedTables},
	{"last_table", silverLast, []string{"bronze", "bronze_quarantine", "silver", "silver_quarantine"}},
}

// asFloats writes the amounts of rows as the floats they became.
func asFloats(rows map[string]int64) map[string]int64 {
	floats := map[string]int64{}
	for text, weight := range rows {
		words := strings.Fields(text)
		for index, word := range words {
			if number, whole := strings.CutSuffix(word, ":int"); whole && strings.HasPrefix(word, "amount=") {
				words[index] = number + ".0:float"
			}
		}
		floats[strings.Join(words, " ")] += weight
	}
	return floats
}

// rowsUpTo returns the rows whose id is at most last.
func rowsUpTo(t *testing.T, rows map[string]int64, last int) map[string]int64 {
	t.Helper()
	found := map[string]int64{}
	for text, weight := range rows {
		_, after, has := strings.Cut(text, "id=")
		number := 0
		if _, err := fmt.Sscanf(after, "%d:", &number); !has || err != nil {
			t.Fatalf("a row has no id: %s", text)
		}
		if number <= last {
			found[text] = weight
		}
	}
	return found
}

// TestNewDataOnlyWhileTheSourceGrows is the plain case, read whole and in
// pieces, and the epoch after it, by a new process and by the same one.
func TestNewDataOnlyWhileTheSourceGrows(t *testing.T) {
	smallRecompute(t)
	for _, shape := range keptShapes {
		for _, grows := range growths {
			// What the tables hold after each epoch when nothing grows.
			days := grows.days()
			var want []map[string]map[string]int64
			reference := newLake(t)
			for index, day := range [][]string{grownLines(1, 20, grows.grown), days[1], days[2]} {
				reference.drop(day...)
				revised := keptRevised
				if index == 0 {
					revised = firstRevision
				}
				reference.mustRun(shape.define(reference, wholeBound, revised))
				want = append(want, snap(t, reference, shape.tables))
			}
			for _, bound := range []int64{wholeBound, largeBound} {
				for _, restarts := range []bool{true, false} {
					t.Run(fmt.Sprintf("%s_%s_%d_restarts_%v", shape.name, grows.name, bound, restarts), func(t *testing.T) {
						testLake := newLake(t)
						testLake.drop(days[0]...)
						testLake.mustRun(shape.define(testLake, bound, firstRevision))
						past := snap(t, testLake, shape.tables)

						testLake.drop(days[1]...)
						running := New(testOpts(testLake.ckpt)...)
						if err := running.Add(shape.define(testLake, bound, keptRevised), Triggered()); err != nil {
							t.Fatal(err)
						}
						step := func() {
							t.Helper()
							if restarts {
								testLake.mustRun(shape.define(testLake, bound, keptRevised))
							} else if _, err := running.RunPipeline(t.Context(), "revised", RunOptions{}); err != nil {
								t.Fatal(err)
							}
						}
						step()
						got := snap(t, testLake, shape.tables)
						if !sameTables(got, want[1]) {
							t.Fatalf("after the epoch:%s\nwant:%s", showTables(got), showTables(want[1]))
						}
						for _, name := range []string{"silver", "silver_quarantine"} {
							before := past[name]
							if grows.name != "appended" {
								before = asFloats(before)
							}
							if kept := rowsUpTo(t, got[name], 20); len(kept) == 0 || !maps.Equal(kept, before) {
								t.Errorf("%s had %v,\nand now has %v", name, sorted(before), sorted(kept))
							}
						}

						testLake.drop(days[2]...)
						step()
						if got := snap(t, testLake, shape.tables); !sameTables(got, want[2]) {
							t.Fatalf("after one more epoch:%s\nwant:%s", showTables(got), showTables(want[2]))
						}
						if event := lastCommit(t, testLake.ckpt, "revised"); event.Cause == CauseRecompute {
							t.Error("the epoch after the recompute is one too")
						}
					})
				}
			}
		}
	}
}

// TestGrownRowsPointAtTheirBytes: the rows of an older schema are given as
// those of the later one, and still say where their record is. Each held row
// is looked up in the landing files by its file and offset alone, so this
// depends on no other run. The lines of a file differ in length.
func TestGrownRowsPointAtTheirBytes(t *testing.T) {
	smallRecompute(t)
	for _, grows := range growths {
		for _, bound := range []int64{wholeBound, largeBound} {
			t.Run(fmt.Sprintf("%s_%d", grows.name, bound), func(t *testing.T) {
				testLake := newLake(t)
				held := map[string]string{} // the id of each record to hold, by its file and offset
				for day, lines := range grows.days() {
					offset := 0
					for index, line := range lines {
						lines[index] = strings.Replace(line, strings.Repeat("x", 50), strings.Repeat("x", 30+index%9), 1)
						if id, _, _ := strings.Cut(strings.TrimPrefix(line, `{"id":`), ","); strings.Contains(line, `"user":null`) {
							held[fmt.Sprintf("day-%03d.json@%d", day+1, offset)] = id
						}
						offset += len(lines[index]) + 1
					}
					testLake.drop(lines...)
					revised := keptRevised
					if day == 0 {
						revised = firstRevision
					}
					testLake.mustRun(silverLast(testLake, bound, revised))

					snapshot, err := table.Read(t.Context(), QuarantineLocation(plan.TableLocation(testLake.storage, "bronze")))
					if err != nil {
						t.Fatal(err)
					}
					if len(snapshot.Rows) != len(held) {
						t.Fatalf("after day %d %d rows are held, want %d", day+1, len(snapshot.Rows), len(held))
					}
					for _, change := range snapshot.Rows {
						if change.Weight != 1 || change.Row.Get(2).IsNull() || change.Row.Get(3).IsNull() {
							t.Fatalf("after day %d row %v has weight %d or no place", day+1, change.Row, change.Weight)
						}
						key, place := change.Row.Get(2).Str(), change.Row.Get(3).Int()
						id := fmt.Sprint(change.Row.Get(len(quarantineColumns)))
						if held[fmt.Sprintf("%s@%d", key, place)] != id {
							t.Errorf("after day %d row %v is at %s %d, where record %q starts", day+1, change.Row, key, place, held[fmt.Sprintf("%s@%d", key, place)])
						}
						if rest := readFile(t, testLake.landing, key)[place:]; !strings.HasPrefix(rest, `{"id":`+id+`,"user":null`) {
							t.Errorf("after day %d row %v points at %.40q", day+1, change.Row, rest)
						}
					}
				}
			})
		}
	}
}

// TestNewDataOnlyWhileTheSourceGrowsFails: the epoch fails at each of its
// steps and is tried again, by the same process and by the next. It ends as
// if it had not failed, and so does the epoch after it.
func TestNewDataOnlyWhileTheSourceGrowsFails(t *testing.T) {
	smallRecompute(t)
	days := growths[0].days()
	for _, shape := range keptShapes {
		clean := newLake(t)
		clean.drop(days[0]...)
		clean.mustRun(shape.define(clean, largeBound, firstRevision))
		clean.drop(days[1]...)
		clean.mustRun(shape.define(clean, largeBound, keptRevised))
		want := snap(t, clean, shape.tables)
		clean.drop(days[2]...)
		clean.mustRun(shape.define(clean, largeBound, keptRevised))
		next := snap(t, clean, shape.tables)

		for _, point := range []hookPoint{hookAfterOffsets, hookAfterPiece, hookAfterExec, hookAfterTables, hookAfterNodes, hookAfterState, hookAfterCommit} {
			for _, retries := range []int{0, 1} {
				t.Run(fmt.Sprintf("%s_%s_%d_retries", shape.name, point, retries), func(t *testing.T) {
					testLake := newLake(t)
					testLake.drop(days[0]...)
					testLake.mustRun(shape.define(testLake, largeBound, firstRevision))
					testLake.drop(days[1]...)
					failed := false
					_, err := testLake.run(shape.define(testLake, largeBound, keptRevised), Retries(retries),
						withHook(func(_ string, passed hookPoint, _ uint64) error {
							if failed || passed != point {
								return nil
							}
							failed = true
							return errCrash
						}))
					if !failed || (retries == 0 && !errors.Is(err, errCrash)) || (err != nil && !errors.Is(err, errCrash)) {
						t.Fatalf("failed is %v, and the run ended with %v", failed, err)
					}
					if err != nil {
						testLake.mustRun(shape.define(testLake, largeBound, keptRevised))
					}
					if got := snap(t, testLake, shape.tables); !sameTables(got, want) {
						t.Fatalf("after the retry:%s\nwant:%s", showTables(got), showTables(want))
					}
					for _, name := range shape.tables {
						onlyOnce(t, testLake, name)
					}
					testLake.drop(days[2]...)
					testLake.mustRun(shape.define(testLake, largeBound, keptRevised))
					if got := snap(t, testLake, shape.tables); !sameTables(got, next) {
						t.Fatalf("after one more epoch:%s\nwant:%s", showTables(got), showTables(next))
					}
				})
			}
		}
	}
}

// TestASinkOfNewDataOnlyWhileTheSourceGrows: the sink of the table is given
// the epoch's new rows and none of those the table had, also when it fails
// once, after the table has committed.
func TestASinkOfNewDataOnlyWhileTheSourceGrows(t *testing.T) {
	smallRecompute(t)
	days := growths[0].days()
	for _, shape := range keptShapes {
		for _, fails := range []bool{false, true} {
			for _, retries := range []int{0, 1} {
				t.Run(fmt.Sprintf("%s_fails_%v_%d_retries", shape.name, fails, retries), func(t *testing.T) {
					testLake, sink := newLake(t), &deltaSink{epochs: map[uint64]map[string]int64{}}
					exported := func(revised revision) Pipeline {
						built, err := shape.define(testLake, largeBound, revised).Plan()
						if err != nil {
							t.Fatal(err)
						}
						for _, info := range built.Tables {
							if info.Name == "silver" {
								info.Sinks = append(info.Sinks, sink)
							}
						}
						return FromPlan(built)
					}
					testLake.drop(days[0]...)
					testLake.mustRun(exported(firstRevision))
					testLake.drop(days[1]...)
					sink.fails = fails
					if _, err := testLake.run(exported(keptRevised), Retries(retries)); err != nil {
						if !fails || retries > 0 || !errors.Is(err, errCrash) {
							t.Fatal(err)
						}
						testLake.mustRun(exported(keptRevised))
					}
					want, _ := testLake.rows("silver")
					for text := range rowsUpTo(t, want, 20) {
						delete(want, text)
					}
					if got := sink.epochs[2]; sink.fails || len(want) == 0 || !maps.Equal(got, want) {
						t.Errorf("the sink was given %v,\nwant %v", sorted(got), sorted(want))
					}
				})
			}
		}
	}
}

// TestNewDataOnlyWhileTheSourceGrowsCrashMatrix cuts the epoch off at each
// of its writes.
func TestNewDataOnlyWhileTheSourceGrowsCrashMatrix(t *testing.T) {
	setRecompute(t, 20, 6<<10)
	for _, shape := range keptShapes {
		t.Run(shape.name, func(t *testing.T) {
			recomputeMatrix{define: shape.define, tables: shape.tables, days: growths[0].days()}.run(t, keptRevised, keptRevised)
		})
	}
}

// TestGrown: only a batch of an earlier form of the schema is changed, and
// the source's own rows never are.
func TestGrown(t *testing.T) {
	column := func(name string, kind row.Kind) row.Column { return row.Column{Name: name, Kind: kind, Nullable: true} }
	given := row.MustSchema(column("id", row.KindInt), column("amount", row.KindInt))
	for _, test := range []struct {
		name  string
		bound *row.Schema
		want  row.Row // the zero Row: the batch is left for the graph to check
	}{
		{"widened", row.MustSchema(column("id", row.KindInt), column("amount", row.KindFloat)), row.Make(row.Int(1), row.Float(2))},
		{"appended", row.MustSchema(column("id", row.KindInt), column("amount", row.KindInt), column("extra", row.KindString)), row.Make(row.Int(1), row.Int(2))},
		{"same", row.MustSchema(column("id", row.KindInt), column("amount", row.KindInt)), row.Row{}},
		{"another_kind", row.MustSchema(column("id", row.KindInt), column("amount", row.KindString)), row.Row{}},
		{"another_kind_beside_a_wider_one", row.MustSchema(column("id", row.KindString), column("amount", row.KindFloat)), row.Row{}},
		{"another_name", row.MustSchema(column("id", row.KindInt), column("price", row.KindFloat)), row.Row{}},
		{"dropped", row.MustSchema(column("id", row.KindInt)), row.Row{}},
		{"unknown", nil, row.Row{}},
	} {
		t.Run(test.name, func(t *testing.T) {
			original := row.Make(row.Int(1), row.Int(2))
			batch := dataflow.RowBatch{Schema: given, Rows: zset.Batch[row.Row]{{Row: original, Weight: 3}}}
			got := grown(batch, test.bound)
			schema, want := test.bound, test.want
			if want == (row.Row{}) {
				schema, want = given, original
			}
			if got.Schema != schema || len(got.Rows) != 1 || got.Rows[0].Row != want || got.Rows[0].Weight != 3 {
				t.Errorf("got %v with %v, want %v with %v", got.Rows, got.Schema, want, schema)
			}
			if batch.Schema != given || batch.Rows[0].Row != original {
				t.Errorf("the source's batch became %v", batch)
			}
		})
	}
}
