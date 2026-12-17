package table_test

import (
	"context"
	"fmt"
	"io"
	"maps"
	"math/rand/v2"
	"net/url"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/storage"
	"github.com/uhstray-io/stream/table"
	"github.com/uhstray-io/stream/zset"
)

// A staged epoch can give a table's new contents instead of a change to
// them (Staged.Replace), and read what the table will hold while it is
// still staged (Staged.Contents). Both have to give at any HoldAtMost what
// they give when everything fits.

// pieceHold is a limit every test below is far past.
const pieceHold = 2 << 10

func textRow(number int64) row.Row {
	return row.Make(row.Int(number), row.Float(float64(number%7)))
}

// committedFiles returns the changes of the latest version, one map per
// data file.
func committedFiles(t *testing.T, loc string) []map[row.Row]int64 {
	t.Helper()
	log, err := table.Log(t.Context(), loc)
	if err != nil {
		t.Fatal(err)
	}
	var files []map[row.Row]int64
	for _, file := range log[len(log)-1].Adds {
		held := map[row.Row]int64{}
		for _, change := range readDataFile(t, loc, file) {
			if _, twice := held[change.Row]; twice {
				t.Fatalf("%v is in one file twice", change.Row)
			}
			held[change.Row] = change.Weight
		}
		files = append(files, held)
	}
	return files
}

// Property: whatever the table held and however the new contents are cut
// up, the commit holds exactly the difference, each row once, and leaves no
// other file behind.
func TestReplaceCommitsOnlyTheDifference(t *testing.T) {
	random := rand.New(rand.NewPCG(3, 5))
	for round := range 90 {
		// Far past the limit, around it, so that some parts are held and
		// some are not, and far below it.
		hold := []int64{pieceHold, 4<<10 + random.Int64N(40<<10), 1 << 30}[round%3]
		loc := fmt.Sprintf("mem://replace-%d", round)
		writer := mustOpen(t, loc, writerA)
		stored, wanted := map[row.Row]int64{}, map[row.Row]int64{}
		var before zset.Batch[row.Row]
		for range random.IntN(600) {
			content := textRow(random.Int64N(400))
			stored[content]++
			before = append(before, zset.Change[row.Row]{Row: content, Weight: 1})
		}
		commitRows(t, writer, 1, stagedSchema, before)
		// A second version takes rows out, so the table holds removals.
		var removed zset.Batch[row.Row]
		for content, weight := range stored {
			if random.IntN(5) == 0 {
				removed = append(removed, zset.Change[row.Row]{Row: content, Weight: -weight})
				delete(stored, content)
			}
		}
		commitRows(t, writer, 2, stagedSchema, removed)

		staged := mustStage(t, writer, 3)
		staged.HoldAtMost(hold)
		staged.Replace()
		for range 1 + random.IntN(6) {
			var piece zset.Batch[row.Row]
			for range random.IntN(200) {
				content := textRow(random.Int64N(400))
				wanted[content]++
				piece = append(piece, zset.Change[row.Row]{Row: content, Weight: 1})
				if random.IntN(4) == 0 { // and one that a later piece takes out
					gone := textRow(1000 + random.Int64N(50))
					piece = append(piece, zset.Change[row.Row]{Row: gone, Weight: 1})
					wanted[gone]++
				}
			}
			mustAddRows(t, staged, stagedSchema, piece)
		}
		var undo zset.Batch[row.Row]
		for content, weight := range wanted {
			if content.Get(0).Int() >= 1000 {
				undo = append(undo, zset.Change[row.Row]{Row: content, Weight: -weight})
				delete(wanted, content)
			}
		}
		mustAddRows(t, staged, stagedSchema, undo)
		if err := staged.Settle(t.Context()); err != nil {
			t.Fatal(err)
		}
		if staged.Distinct() != int64(len(wanted)) {
			t.Fatalf("round %d: %d different rows, want %d", round, staged.Distinct(), len(wanted))
		}
		difference := maps.Clone(wanted)
		for content, weight := range stored {
			if difference[content] -= weight; difference[content] == 0 {
				delete(difference, content)
			}
		}
		mustFinish(t, staged)

		if _, got := rowSnapshot(t, loc); !maps.Equal(got, wanted) {
			t.Fatalf("round %d: the table holds %d rows, want %d", round, len(got), len(wanted))
		}
		committed := map[row.Row]int64{}
		files := committedFiles(t, loc)
		for _, file := range files {
			for content, weight := range file {
				if _, twice := committed[content]; twice {
					t.Fatalf("round %d: %v is in the commit twice", round, content)
				}
				committed[content] = weight
			}
		}
		if !maps.Equal(committed, difference) {
			t.Fatalf("round %d: committed %v, want %v", round, committed, difference)
		}
		log, err := table.Log(t.Context(), loc)
		if err != nil {
			t.Fatal(err)
		}
		named := 0
		for _, commit := range log {
			named += len(commit.Adds)
		}
		if left := len(dataKeys(t, loc)); left != named || len(stagingKeys(t, loc)) != 0 {
			t.Fatalf("round %d: %d data files of which %d are named, and markers %v", round, left, named, stagingKeys(t, loc))
		}
	}
}

// The same contents give the same files in the same order, and nothing to
// commit the second time.
func TestReplaceWithTheSameContents(t *testing.T) {
	for _, hold := range []int64{pieceHold, 1 << 30} {
		loc := t.TempDir()
		writer := mustOpen(t, loc, writerA)
		var contents zset.Batch[row.Row]
		for number := range int64(500) {
			contents = append(contents, zset.Change[row.Row]{Row: textRow(number), Weight: 1 + number%3})
		}
		for epoch := uint64(1); epoch <= 2; epoch++ {
			staged := mustStage(t, writer, epoch)
			staged.HoldAtMost(hold)
			staged.Replace()
			mustAddRows(t, staged, stagedSchema, contents[:123])
			mustAddRows(t, staged, stagedSchema, contents[123:])
			if err := staged.Settle(t.Context()); err != nil {
				t.Fatal(err)
			}
			changes, _, _ := staged.Counts()
			if want := len(contents) * int(2-epoch); changes != want {
				t.Fatalf("epoch %d under %d bytes stages %d changes, want %d", epoch, hold, changes, want)
			}
			if err := staged.AddRows(t.Context(), stagedSchema, contents[:1]); err == nil {
				t.Fatal("a piece was added after the difference was taken")
			}
			if epoch == 1 {
				mustFinish(t, staged)
			} else {
				staged.Discard(t.Context())
			}
		}
	}
}

// A row that comes many times, and rows that mostly repeat, take the room
// of the different ones: nothing is written while those fit. (Skew is the
// other way for parts to be uneven; here every row would be in one part.)
func TestReplaceAddsRepeatedRowsUpInMemory(t *testing.T) {
	loc, counter := countedLocation(t, "repeats")
	writer := mustOpen(t, loc, writerA)
	staged := mustStage(t, writer, 1)
	staged.HoldAtMost(pieceHold)
	staged.Replace()
	repeated := make(zset.Batch[row.Row], 5000)
	for index := range repeated {
		repeated[index] = zset.Change[row.Row]{Row: textRow(int64(index % 3)), Weight: 1}
	}
	for range 10 {
		mustAddRows(t, staged, stagedSchema, repeated)
	}
	if puts := counter.puts.Load(); puts != 0 {
		t.Fatalf("%d objects were written for three different rows", puts)
	}
	mustFinish(t, staged)
	if _, got := rowSnapshot(t, loc); len(got) != 3 || got[textRow(0)]+got[textRow(1)]+got[textRow(2)] != 50_000 {
		t.Fatalf("the table holds %v", got)
	}
}

// replaceWith stages contents in place of what the table holds, under a
// limit, and returns the bytes written to find the difference.
func replaceWith(t *testing.T, writer *table.Writer, counter *countedBucket, epoch uint64, hold int64, contents zset.Batch[row.Row]) (staged *table.Staged, written int64) {
	t.Helper()
	staged = mustStage(t, writer, epoch)
	staged.HoldAtMost(hold)
	staged.Replace()
	before := counter.bytes.Load()
	for first := 0; first < len(contents); first += 500 {
		mustAddRows(t, staged, stagedSchema, contents[first:min(first+500, len(contents))])
	}
	if err := staged.Settle(t.Context()); err != nil {
		t.Fatal(err)
	}
	return staged, counter.bytes.Load() - before
}

// numbered returns count different rows, and the bytes a merger reckons
// they take.
func numbered(first, count int64) (rows zset.Batch[row.Row], size int64) {
	for number := first; number < first+count; number++ {
		content := textRow(number)
		rows = append(rows, zset.Change[row.Row]{Row: content, Weight: 1})
		size += int64(len(content.Encoding())) + 48
	}
	return rows, size
}

// Comparing a table with new contents that fit writes the difference and
// nothing else: the stored rows take no room beside them. Holding both sides
// is what made a recompute write everything twice over.
func TestReplaceComparesInMemoryWhatFits(t *testing.T) {
	loc, counter := countedLocation(t, "fits")
	writer := mustOpen(t, loc, writerA)
	contents, size := numbered(0, 10_000)
	commitRows(t, writer, 1, stagedSchema, contents)

	puts := counter.puts.Load()
	staged, _ := replaceWith(t, writer, counter, 2, size+size/20, contents)
	if wrote := counter.puts.Load() - puts; wrote != 0 {
		t.Fatalf("%d objects were written to find that nothing changed", wrote)
	}
	if changes, _, _ := staged.Counts(); changes != 0 || staged.Distinct() != 10_000 {
		t.Fatalf("%d changes of %d different rows, want none of 10,000", changes, staged.Distinct())
	}
	staged.Discard(t.Context())

	// A tenth of the rows go and as many come, which still fits once rows
	// that are in both have made room.
	moved, _ := numbered(1000, 10_000)
	puts = counter.puts.Load()
	staged, _ = replaceWith(t, writer, counter, 2, size+size/20, moved)
	if wrote := counter.puts.Load() - puts; wrote != 2 {
		t.Fatalf("%d objects were written for one difference, want its file and the marker", wrote)
	}
	if changes, added, removed := staged.Counts(); changes != 2000 || added != 1000 || removed != 1000 || staged.Distinct() != 10_000 {
		t.Fatalf("%d changes, %d added and %d removed of %d different rows", changes, added, removed, staged.Distinct())
	}
	mustFinish(t, staged)
	if _, got := rowSnapshot(t, loc); !maps.Equal(got, zset.ToMap(moved)) {
		t.Fatalf("the table holds %d rows, want %d", len(got), len(moved))
	}
}

// Contents a little over the limit write the parts that do not fit. Writing
// both sides whole, however little was too much, takes twice the table.
func TestReplaceWritesOnlyWhatDoesNotFit(t *testing.T) {
	loc, counter := countedLocation(t, "over")
	writer := mustOpen(t, loc, writerA)
	contents, size := numbered(0, 20_000)
	commitRows(t, writer, 1, stagedSchema, contents)
	whole := counter.bytes.Load()
	staged, written := replaceWith(t, writer, counter, 2, size-size/10, contents)
	defer staged.Discard(t.Context())
	if changes, _, _ := staged.Counts(); changes != 0 || staged.Distinct() != int64(len(contents)) {
		t.Fatalf("%d changes of %d different rows", changes, staged.Distinct())
	}
	t.Logf("%d bytes written to compare a table of %d", written, whole)
	if written == 0 || written > whole*3/2 {
		t.Fatalf("comparing a table of %d bytes wrote %d, for a tenth that did not fit", whole, written)
	}
}

// The rows and their order in the commit do not depend on the number of
// cores, whether the comparison fits or not. (Not parallel: it sets
// GOMAXPROCS.)
func TestReplaceIsTheSameAtAnyGOMAXPROCS(t *testing.T) {
	previous := runtime.GOMAXPROCS(0)
	t.Cleanup(func() { runtime.GOMAXPROCS(previous) })
	stored, size := numbered(0, 12_000)
	wanted, _ := numbered(3000, 12_000)
	for name, hold := range map[string]int64{"fits": 2 * size, "some": size * 3 / 4, "little": size / 20} {
		var outputs [2][]zset.Change[row.Row]
		for index, cores := range []int{1, 4} {
			runtime.GOMAXPROCS(cores)
			loc, counter := countedLocation(t, fmt.Sprintf("%s-%d", name, cores))
			writer := mustOpen(t, loc, writerA)
			commitRows(t, writer, 1, stagedSchema, stored)
			staged, _ := replaceWith(t, writer, counter, 2, hold, wanted)
			if err := staged.Review(t.Context(), func(changes zset.Batch[row.Row]) (zset.Batch[row.Row], error) {
				outputs[index] = append(outputs[index], changes...)
				return changes, nil
			}); err != nil {
				t.Fatal(err)
			}
			staged.Discard(t.Context())
		}
		if len(outputs[0]) != 6000 || !slices.Equal(outputs[0], outputs[1]) {
			t.Errorf("%s: %d changes at one core and %d at four, or in another order", name, len(outputs[0]), len(outputs[1]))
		}
	}
}

// countedBucket counts the objects and bytes written to a bucket.
type countedBucket struct {
	storage.Bucket
	puts, bytes atomic.Int64
}

var (
	countedBuckets  sync.Map // by host
	registerCounted sync.Once
)

// countedLocation returns a location in memory that counts its writes.
func countedLocation(t *testing.T, name string) (string, *countedBucket) {
	t.Helper()
	registerCounted.Do(func() {
		storage.Register("counted", func(_ context.Context, location *url.URL) (storage.Bucket, error) {
			bucket, found := countedBuckets.Load(location.Host)
			if !found {
				return nil, fmt.Errorf("no counted bucket %s", location.Host)
			}
			return bucket.(*countedBucket), nil
		})
	})
	host := strings.ToLower(t.Name()) + "-" + name
	inner, err := storage.Open(t.Context(), "mem://"+host)
	if err != nil {
		t.Fatal(err)
	}
	bucket := &countedBucket{Bucket: inner}
	countedBuckets.Store(host, bucket)
	return "counted://" + host, bucket
}

func (bucket *countedBucket) Put(ctx context.Context, key string, body io.Reader) error {
	bucket.puts.Add(1)
	return bucket.Bucket.Put(ctx, key, io.TeeReader(body, bucket))
}

func (bucket *countedBucket) Write(content []byte) (int, error) {
	bucket.bytes.Add(int64(len(content)))
	return len(content), nil
}

// Splitting writes each row once a level. Sixteen times the rows may take
// one level more, and not sixteen times the work for each row, which is
// what reading every file once for every part took.
func TestMergeWorkGrowsWithTheRows(t *testing.T) {
	written := func(rows int64) float64 {
		loc, counter := countedLocation(t, fmt.Sprint(rows))
		writer := mustOpen(t, loc, writerA)
		staged := mustStage(t, writer, 1)
		staged.HoldAtMost(64 << 10)
		staged.Replace()
		for first := int64(0); first < rows; first += 500 {
			var piece zset.Batch[row.Row]
			for number := first; number < first+500; number++ {
				piece = append(piece, zset.Change[row.Row]{Row: textRow(number), Weight: 1})
			}
			mustAddRows(t, staged, stagedSchema, piece)
		}
		mustFinish(t, staged)
		return float64(counter.bytes.Load()) / float64(rows)
	}
	small, large := written(8_000), written(128_000)
	t.Logf("%.1f bytes written a row for 8,000 rows, %.1f for 128,000", small, large)
	if large > 2*small {
		t.Fatalf("%.1f bytes were written a row for 128,000 rows and %.1f for 8,000", large, small)
	}
}

// A table ahead of its pipeline: epoch 2 committed here and its pipeline
// never finished it. The epoch that replaces it holds the same rows again,
// so it is compared with what the table held at epoch 1.
func TestReplaceSinceCountsTheLostEpochOnce(t *testing.T) {
	for _, hold := range []int64{pieceHold, 1 << 30} {
		t.Run(fmt.Sprint(hold), func(t *testing.T) {
			loc := t.TempDir()
			writer := mustOpen(t, loc, writerA)
			piece := func(first, count int64) zset.Batch[row.Row] {
				var rows zset.Batch[row.Row]
				for number := range count {
					rows = append(rows, zset.Change[row.Row]{Row: textRow(first + number), Weight: 1})
				}
				return rows
			}
			commitRows(t, writer, 1, stagedSchema, piece(0, 300))
			lost := append(piece(300, 100), zset.Change[row.Row]{Row: textRow(0), Weight: -1})
			commitRows(t, writer, 2, stagedSchema, lost)

			staged := mustStage(t, writer, 3)
			staged.HoldAtMost(hold)
			if err := staged.ReplaceSince(t.Context(), 1); err != nil {
				t.Fatal(err)
			}
			// The new epoch read the same rows and fifty more, and does not
			// take row 0 out.
			mustAddRows(t, staged, stagedSchema, piece(300, 100))
			mustAddRows(t, staged, stagedSchema, piece(400, 50))
			if err := staged.Settle(t.Context()); err != nil {
				t.Fatal(err)
			}
			if changes, added, removed := staged.Counts(); changes != 51 || added != 51 || removed != 0 {
				t.Fatalf("the difference is %d changes, %d added and %d removed; want the fifty new rows and row 0", changes, added, removed)
			}
			want := zset.ToMap(piece(0, 450))
			seen := map[row.Row]int64{}
			if err := staged.Contents(t.Context(), 64, func(_ *row.Schema, rows zset.Batch[row.Row]) error {
				for _, change := range rows {
					seen[change.Row] += change.Weight
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			if !maps.Equal(seen, want) {
				t.Fatalf("a reader inside the epoch sees %d rows, want %d", len(seen), len(want))
			}
			mustFinish(t, staged)
			if _, got := rowSnapshot(t, loc); !maps.Equal(got, want) {
				t.Fatalf("the table holds %d rows, want %d", len(got), len(want))
			}
		})
	}
}

// The epoch that is replaced added a column, and the one that replaces it
// does not have it. The rows with the column are taken out, whether the
// pieces are the new contents or a change to the old ones.
func TestReplaceRowsWithMoreColumns(t *testing.T) {
	wider := row.MustSchema(append(stagedSchema.Columns(), row.Column{Name: "extra", Kind: row.KindInt})...)
	wide := func(number int64) row.Row { return row.Make(row.Int(number), row.Float(0), row.Int(number)) }
	for _, hold := range []int64{1, 1 << 30} {
		for _, whole := range []bool{true, false} {
			loc := t.TempDir()
			writer := mustOpen(t, loc, writerA)
			commitRows(t, writer, 1, stagedSchema, zset.Insert(textRow(1), textRow(2)))
			commitRows(t, writer, 2, wider, zset.Insert(wide(3), wide(4)))
			staged := mustStage(t, writer, 3)
			staged.HoldAtMost(hold)
			if whole {
				staged.Replace()
				mustAddRows(t, staged, stagedSchema, zset.Insert(textRow(1), textRow(2)))
			} else if err := staged.ReplaceSince(t.Context(), 1); err != nil {
				t.Fatal(err)
			}
			mustAddRows(t, staged, stagedSchema, zset.Insert(textRow(5)))
			mustFinish(t, staged)
			if _, got := rowSnapshot(t, loc); !maps.Equal(got, map[row.Row]int64{textRow(1): 1, textRow(2): 1, textRow(5): 1}) {
				t.Fatalf("whole contents %v under %d bytes: the table holds %v", whole, hold, got)
			}
		}
	}
}

// An epoch the table has already is staged again for a sink that missed it
// or a rule that judges it. Both need the difference it made, not the one
// with what the table holds now, which is none. Nothing is committed twice.
func TestReplaceAgainGivesTheSameDifference(t *testing.T) {
	for _, hold := range []int64{pieceHold, 1 << 30} {
		for _, since := range []bool{false, true} {
			loc := t.TempDir()
			writer := mustOpen(t, loc, writerA)
			rows := func(first, count int64) zset.Batch[row.Row] {
				var batch zset.Batch[row.Row]
				for number := range count {
					batch = append(batch, zset.Change[row.Row]{Row: textRow(first + number), Weight: 1})
				}
				return batch
			}
			commitRows(t, writer, 1, stagedSchema, rows(0, 200))
			commitRows(t, writer, 2, stagedSchema, rows(200, 50))
			var differences [2]map[row.Row]int64
			for attempt := range differences {
				staged, isNew, err := writer.Stage(t.Context(), 3)
				if err != nil || isNew != (attempt == 0) {
					t.Fatalf("attempt %d: Stage = %v, %v", attempt, isNew, err)
				}
				staged.HoldAtMost(hold)
				if since {
					if err := staged.ReplaceSince(t.Context(), 1); err != nil {
						t.Fatal(err)
					}
					mustAddRows(t, staged, stagedSchema, rows(220, 200))
				} else {
					staged.Replace()
					mustAddRows(t, staged, stagedSchema, rows(100, 320))
				}
				if err := staged.Settle(t.Context()); err != nil {
					t.Fatal(err)
				}
				differences[attempt] = map[row.Row]int64{}
				if err := staged.Review(t.Context(), func(changes zset.Batch[row.Row]) (zset.Batch[row.Row], error) {
					for _, change := range changes {
						differences[attempt][change.Row] += change.Weight
					}
					return changes, nil
				}); err != nil {
					t.Fatal(err)
				}
				if _, committed, err := staged.Commit(t.Context()); err != nil || committed != (attempt == 0) {
					t.Fatalf("attempt %d: Commit = %v, %v", attempt, committed, err)
				}
			}
			if len(differences[0]) == 0 || !maps.Equal(differences[0], differences[1]) {
				t.Fatalf("the second attempt differs by %d rows, the first by %d", len(differences[1]), len(differences[0]))
			}
			want := zset.ToMap(rows(100, 320))
			if since {
				want = zset.ToMap(append(rows(0, 200), rows(220, 200)...))
			}
			if _, got := rowSnapshot(t, loc); !maps.Equal(got, want) {
				t.Fatalf("the table holds %d rows, want %d", len(got), len(want))
			}
		}
	}
}

// What the table held at the epoch can be gone from the log. Guessing would
// store rows twice, so the epoch is refused.
func TestReplaceSinceFailsWithoutTheEpoch(t *testing.T) {
	loc := t.TempDir()
	writer := mustOpen(t, loc, writerA)
	for epoch := uint64(5); epoch <= 8; epoch++ {
		commitRows(t, writer, epoch, stagedSchema, zset.Insert(textRow(int64(epoch))))
	}
	if _, err := table.Checkpoint(t.Context(), loc); err != nil {
		t.Fatal(err)
	}
	if _, err := table.CleanLog(t.Context(), loc, table.Retention(0), table.AllowShortRetention()); err != nil {
		t.Fatal(err)
	}
	staged := mustStage(t, writer, 9)
	defer staged.Discard(t.Context())
	err := staged.ReplaceSince(t.Context(), 6)
	if err == nil || !strings.Contains(err.Error(), "older than the retention period") {
		t.Fatalf("ReplaceSince with the log gone: %v", err)
	}
}

// Contents is what a reader sees after the commit, in batches no larger
// than asked for, with no weight below one, whether or not rows were taken
// out of the table.
func TestStagedContents(t *testing.T) {
	for _, testCase := range []struct {
		name    string
		removes bool
	}{{"only_adds", false}, {"removals", true}} {
		for _, hold := range []int64{pieceHold, 1 << 30} {
			t.Run(fmt.Sprintf("%s_%d", testCase.name, hold), func(t *testing.T) {
				loc := t.TempDir()
				writer := mustOpen(t, loc, writerA)
				var base, piece zset.Batch[row.Row]
				for number := range int64(300) {
					base = append(base, zset.Change[row.Row]{Row: textRow(number), Weight: 2})
					piece = append(piece, zset.Change[row.Row]{Row: textRow(number + 300), Weight: 1})
					if testCase.removes && number%4 == 0 {
						piece = append(piece, zset.Change[row.Row]{Row: textRow(number), Weight: -2})
					}
				}
				commitRows(t, writer, 1, stagedSchema, base)
				staged := mustStage(t, writer, 2)
				staged.HoldAtMost(hold)
				mustAddRows(t, staged, stagedSchema, piece[:150])
				mustAddRows(t, staged, stagedSchema, piece[150:])
				seen := map[row.Row]int64{}
				read := func() {
					clear(seen)
					if err := staged.Contents(t.Context(), 40, func(schema *row.Schema, rows zset.Batch[row.Row]) error {
						if len(rows) > 40 || !schema.Equal(stagedSchema) {
							return fmt.Errorf("a batch of %d rows with schema %v", len(rows), schema)
						}
						for _, change := range rows {
							if change.Weight < 1 {
								return fmt.Errorf("%v has weight %d", change.Row, change.Weight)
							}
							seen[change.Row] += change.Weight
						}
						return nil
					}); err != nil {
						t.Fatal(err)
					}
				}
				read()
				mustFinish(t, staged)
				if _, want := rowSnapshot(t, loc); !maps.Equal(seen, want) {
					t.Fatalf("Contents gave %d rows, the commit left %d", len(seen), len(want))
				}

				// Staged again, the epoch is in the table already, and its
				// rows are not counted a second time.
				again, isNew, err := writer.Stage(t.Context(), 2)
				if err != nil || isNew {
					t.Fatalf("Stage again = %v, %v", isNew, err)
				}
				defer again.Discard(t.Context())
				again.HoldAtMost(hold)
				mustAddRows(t, again, stagedSchema, piece)
				staged = again
				read()
				if _, want := rowSnapshot(t, loc); !maps.Equal(seen, want) {
					t.Fatalf("staged again, Contents gave %d rows, want %d", len(seen), len(want))
				}
			})
		}
	}
}
