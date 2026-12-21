package deltacopy

import (
	"context"
	"encoding/json"
	"io"
	"iter"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/uhstray-io/stream/internal/dataflow"
	"github.com/uhstray-io/stream/internal/parquet"
	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/storage"
	"github.com/uhstray-io/stream/table"
	"github.com/uhstray-io/stream/zset"
)

// The round trip through outside readers is tested in source/delta (this
// repo's own Delta reader) and by scripts/test-delta-readers.sh (DuckDB
// and delta-rs). These tests hold the log the copy writes: which files a
// commit adds and removes, the txn action, and what a replay does.

var testSchema = row.MustSchema(
	row.Column{Name: "id", Kind: row.KindInt},
	row.Column{Name: "name", Kind: row.KindString, Nullable: true},
)

func line(key int64, name string) row.Row { return row.Make(row.Int(key), row.String(name)) }

var testWriter = table.WriterID{Pipeline: "shop", Table: "orders"}

// copied is a table and its copy, written as the engine writes them: the
// table's commit of an epoch, then the sink's.
type copied struct {
	test   *testing.T
	writer *table.Writer
	sink   *Sink
	config Config
}

func newCopied(t *testing.T, config Config) *copied {
	t.Helper()
	folder := t.TempDir()
	if config.Table == "" {
		config.Table = filepath.Join(folder, "orders")
	}
	if config.Location == "" {
		config.Location = Beside(config.Table)
	}
	config.Writer = testWriter
	writer, err := table.OpenWriter(t.Context(), config.Table, testWriter)
	if err != nil {
		t.Fatal(err)
	}
	return &copied{test: t, writer: writer, sink: New(config), config: config}
}

func (pair *copied) commit(epoch uint64, changes ...zset.Change[row.Row]) {
	pair.test.Helper()
	if _, _, err := pair.writer.CommitRows(pair.test.Context(), epoch, testSchema, changes); err != nil {
		pair.test.Fatal(err)
	}
	if err := pair.sink.Commit(pair.test.Context(), epoch, dataflow.RowBatch{Schema: testSchema, Rows: changes}); err != nil {
		pair.test.Fatal(err)
	}
}

// entry is one Delta log entry, as the tests look at it.
type entry struct {
	adds, removes []string
	txn           *int64
	metadata      bool
	state         savedState
}

func (pair *copied) log() []entry {
	pair.test.Helper()
	return readLog(pair.test, pair.config.Location)
}

func readLog(t *testing.T, location string) []entry {
	t.Helper()
	bucket, err := storage.Open(t.Context(), location)
	if err != nil {
		t.Fatal(err)
	}
	var entries []entry
	for info, err := range bucket.List(t.Context(), logPrefix) {
		if err != nil {
			t.Fatal(err)
		}
		if _, isCommit := parseLogKey(info.Key); !isCommit {
			continue // a checkpoint or _last_checkpoint
		}
		if want := logKey(int64(len(entries))); info.Key != want {
			t.Fatalf("log key %s, want %s", info.Key, want)
		}
		reader, err := bucket.Open(t.Context(), info.Key)
		if err != nil {
			t.Fatal(err)
		}
		data, err := io.ReadAll(reader)
		reader.Close()
		if err != nil {
			t.Fatal(err)
		}
		var read entry
		for text := range strings.Lines(string(data)) {
			var action struct {
				Add        *struct{ Path string } `json:"add"`
				Remove     *struct{ Path string } `json:"remove"`
				Txn        *struct{ Version int64 }
				MetaData   *json.RawMessage `json:"metaData"`
				CommitInfo *struct {
					Stream savedState `json:"stream"`
				} `json:"commitInfo"`
			}
			if err := json.Unmarshal([]byte(text), &action); err != nil {
				t.Fatal(err)
			}
			switch {
			case action.Add != nil:
				read.adds = append(read.adds, action.Add.Path)
			case action.Remove != nil:
				read.removes = append(read.removes, action.Remove.Path)
			case action.Txn != nil:
				read.txn = &action.Txn.Version
			case action.MetaData != nil:
				read.metadata = true
			case action.CommitInfo != nil:
				read.state = action.CommitInfo.Stream
			}
		}
		entries = append(entries, read)
	}
	return entries
}

// live replays the log the way a Delta reader does and returns the live
// files.
func live(entries []entry) []string {
	files := map[string]bool{}
	for _, read := range entries {
		for _, path := range read.removes {
			delete(files, path)
		}
		for _, path := range read.adds {
			files[path] = true
		}
	}
	return slices.Sorted(func(yield func(string) bool) {
		for path := range files {
			if !yield(path) {
				return
			}
		}
	})
}

func TestBeside(t *testing.T) {
	for _, test := range []struct{ table, want string }{
		{"/lake/orders", "/lake/orders_delta"},
		{"/lake/orders/", "/lake/orders_delta"},
		{"s3://bucket/lake/orders?region=eu-west-1", "s3://bucket/lake/orders_delta?region=eu-west-1"},
	} {
		if got := Beside(test.table); got != test.want {
			t.Errorf("Beside(%q) = %q, want %q", test.table, got, test.want)
		}
	}
}

func TestCheckColumns(t *testing.T) {
	for _, test := range []struct {
		names   []string
		weights Weights
		problem string
	}{
		{[]string{"id", "amount_total", "Ünïcode"}, Rows, ""},
		{[]string{"id", "sum(amount)"}, Rows, "name it with AS"},
		{[]string{"id", "first name"}, Rows, `" "`},
		{[]string{"a=b"}, Rows, `"="`},
		{[]string{"Id", "id"}, Rows, "differ only in case"},
		{[]string{"id", "_weight"}, Column, "keeps weights"},
		{[]string{"id", "_weight"}, Rows, ""},
	} {
		err := checkNames(test.names, test.weights)
		switch {
		case test.problem == "" && err != nil:
			t.Errorf("%v: %v", test.names, err)
		case test.problem != "" && (err == nil || !strings.Contains(err.Error(), test.problem)):
			t.Errorf("%v: got %v, want an error with %q", test.names, err, test.problem)
		}
	}
}

// A kind without a Delta type is refused, never written as another type:
// a reader would read the wrong type and not know it.
func TestAKindWithoutADeltaTypeIsRefused(t *testing.T) {
	known := []parquet.Column{{Name: "id", Kind: row.KindInt}, {Name: "nothing", Kind: row.KindNull}, {Name: "price", Kind: row.KindDecimal, Precision: 10, Scale: 2}}
	if _, err := schemaString(known); err != nil {
		t.Fatal(err)
	}
	unknown := append(known, parquet.Column{Name: "tags", Kind: row.Kind(99)})
	if _, err := schemaString(unknown); err == nil || !strings.Contains(err.Error(), `column "tags" is of type kind(99), which a Delta copy cannot hold`) {
		t.Fatalf("got %v", err)
	}
	if name, hasType := DeltaType(row.Kind(99), 0, 0); hasType || name != "" {
		t.Fatalf("DeltaType of an unknown kind: %q %v", name, hasType)
	}
}

// The first commit creates the Delta table: protocol, metaData, a txn
// action with the epoch, and the files.
func TestTheFirstCommitCreatesTheTable(t *testing.T) {
	pair := newCopied(t, Config{})
	pair.commit(1, zset.Change[row.Row]{Row: line(1, "a"), Weight: 1}, zset.Change[row.Row]{Row: line(2, "b"), Weight: 2})
	entries := pair.log()
	if len(entries) != 1 {
		t.Fatalf("%d log entries, want 1", len(entries))
	}
	first := entries[0]
	if !first.metadata || first.txn == nil || *first.txn != 1 || len(first.adds) != 1 || len(first.removes) != 0 {
		t.Fatalf("the first entry: %+v", first)
	}
	if first.state.Epoch != 1 || first.state.TableVersion != 1 || first.state.Files[0].Rows != 3 {
		t.Errorf("the state: %+v; want epoch 1, table version 1 and 3 rows (b twice)", first.state)
	}
	status, err := Latest(t.Context(), pair.config.Location)
	if err != nil || !status.Found || status.DeltaVersion != 0 || status.Epoch != 1 || status.Rows != 3 || status.Files != 1 {
		t.Fatalf("Latest: %+v, %v", status, err)
	}
	if epoch, found, err := pair.sink.LastEpoch(t.Context()); err != nil || !found || epoch != 1 {
		t.Fatalf("LastEpoch: %d %v %v", epoch, found, err)
	}
}

// A copy that is not there yet reads as not found.
func TestNoCopyYet(t *testing.T) {
	location := filepath.Join(t.TempDir(), "nothing")
	status, err := Latest(t.Context(), location)
	if err != nil || status.Found {
		t.Fatalf("Latest of no copy: %+v, %v", status, err)
	}
	if _, found, err := New(Config{Location: location, Writer: testWriter}).LastEpoch(t.Context()); err != nil || found {
		t.Fatalf("LastEpoch of no copy: %v %v", found, err)
	}
}

// An update or a delete removes the file of each bucket it touches and
// adds that bucket's new file. The files of the other buckets stay.
func TestAChangeRewritesOnlyTheFilesItTouches(t *testing.T) {
	pair := newCopied(t, Config{FileRows: 4})
	var first []zset.Change[row.Row]
	for key := range int64(40) {
		first = append(first, zset.Change[row.Row]{Row: line(key, "x"), Weight: 1})
	}
	pair.commit(1, first...)
	before := pair.log()[0]
	if before.state.Buckets < 8 || len(before.adds) < 6 {
		t.Fatalf("40 rows at 4 rows a file: %d buckets and %d files", before.state.Buckets, len(before.adds))
	}
	// An update of row 7 and a delete of row 8.
	pair.commit(2,
		zset.Change[row.Row]{Row: line(7, "x"), Weight: -1}, zset.Change[row.Row]{Row: line(7, "y"), Weight: 1},
		zset.Change[row.Row]{Row: line(8, "x"), Weight: -1})
	entries := pair.log()
	if len(entries) != 2 {
		t.Fatalf("%d entries, want 2", len(entries))
	}
	second := entries[1]
	if len(second.removes) == 0 || len(second.removes) > 3 || len(second.adds) > 3 || second.metadata {
		t.Fatalf("the second commit removes %d files and adds %d (metaData %v); want at most 3 of each, at least one removed, no metaData",
			len(second.removes), len(second.adds), second.metadata)
	}
	for _, path := range second.removes {
		if !slices.Contains(before.adds, path) {
			t.Errorf("the second commit removes %s, which was not live", path)
		}
	}
	if kept := len(live(entries)) - len(second.adds); kept < len(before.adds)-3 {
		t.Errorf("only %d of %d files stayed", kept, len(before.adds))
	}
	var rows int64
	for _, file := range second.state.Files {
		rows += file.Rows
	}
	if rows != 39 {
		t.Errorf("the copy holds %d rows, want 39", rows)
	}
	if got, want := live(entries), pathsOf(second.state.Files); !slices.Equal(got, want) {
		t.Errorf("a reader's live files %v differ from the state's %v", got, want)
	}
}

func pathsOf(files []liveFile) []string {
	var paths []string
	for _, file := range files {
		paths = append(paths, file.Path)
	}
	slices.Sort(paths)
	return paths
}

// An epoch that does not change the table writes nothing, and neither
// does a replay of an epoch the copy holds.
func TestNothingToCopyWritesNothing(t *testing.T) {
	pair := newCopied(t, Config{})
	pair.commit(1, zset.Change[row.Row]{Row: line(1, "a"), Weight: 1})
	pair.commit(2)
	if err := pair.sink.Commit(t.Context(), 1, dataflow.RowBatch{Schema: testSchema, Rows: zset.Batch[row.Row]{{Row: line(1, "a"), Weight: 1}}}); err != nil {
		t.Fatal(err)
	}
	// A new sink, as after a restart, reads the log and does the same.
	again := New(pair.config)
	if err := again.Commit(t.Context(), 1, dataflow.RowBatch{Schema: testSchema, Rows: zset.Batch[row.Row]{{Row: line(1, "a"), Weight: 1}}}); err != nil {
		t.Fatal(err)
	}
	if entries := pair.log(); len(entries) != 1 {
		t.Fatalf("%d log entries, want 1", len(entries))
	}
	// An epoch whose rows cancel out in the table reads the table, finds
	// the same rows, and writes nothing either.
	pair.commit(3, zset.Change[row.Row]{Row: line(2, "b"), Weight: 1}, zset.Change[row.Row]{Row: line(2, "b"), Weight: -1})
	if entries := pair.log(); len(entries) != 1 {
		t.Fatalf("%d log entries after an epoch that changed nothing, want 1", len(entries))
	}
}

// The first epoch the sink sees copies the whole table, also when that
// epoch did not change it: the copy was turned on for a table that
// already has rows.
func TestTurningTheCopyOnCopiesTheTable(t *testing.T) {
	pair := newCopied(t, Config{})
	if _, _, err := pair.writer.CommitRows(t.Context(), 1, testSchema, zset.Batch[row.Row]{{Row: line(1, "a"), Weight: 1}}); err != nil {
		t.Fatal(err)
	}
	pair.commit(2)
	entries := pair.log()
	if len(entries) != 1 || len(entries[0].adds) != 1 || entries[0].state.Epoch != 2 {
		t.Fatalf("the copy after it was turned on: %+v", entries)
	}
}

// lateList hides the log entries from Delta version hideFrom on. It
// stands for a run that read the log before another run's commit landed.
type lateList struct {
	storage.Bucket
	hideFrom int64
}

func (bucket lateList) List(ctx context.Context, prefix string) iter.Seq2[storage.ObjectInfo, error] {
	return func(yield func(storage.ObjectInfo, error) bool) {
		for info, err := range bucket.Bucket.List(ctx, prefix) {
			if version, isLog := parseLogKey(info.Key); err == nil && isLog && version >= bucket.hideFrom {
				continue
			}
			if !yield(info, err) {
				return
			}
		}
	}
}

// A run of an epoch whose commit landed, but whose caller never saw it,
// finds the same commit at its Delta version and succeeds as that commit.
// A commit that is not its own makes it read the log again.
func TestAReplayFindsItsOwnCommit(t *testing.T) {
	pair := newCopied(t, Config{})
	pair.commit(1, zset.Change[row.Row]{Row: line(1, "a"), Weight: 1})
	pair.commit(2, zset.Change[row.Row]{Row: line(2, "b"), Weight: 1})
	bucket, err := storage.Open(t.Context(), pair.config.Location)
	if err != nil {
		t.Fatal(err)
	}
	// The replay of epoch 2 lists only version 0, so it builds epoch 2
	// again and finds version 1 taken by the same commit.
	replay := New(pair.config)
	earlier, err := readState(t.Context(), lateList{Bucket: bucket, hideFrom: 1})
	if err != nil {
		t.Fatal(err)
	}
	version, done, err := replay.write(t.Context(), bucket, 2, earlier)
	if err != nil || !done || version != 1 {
		t.Fatalf("the replay: version %d, done %v, %v", version, done, err)
	}
	// A run of epoch 3 that read the log at version 0 finds version 1
	// taken by another commit; it is told to read the log again.
	pair.writer.CommitRows(t.Context(), 3, testSchema, zset.Batch[row.Row]{{Row: line(3, "c"), Weight: 1}})
	version, done, err = replay.write(t.Context(), bucket, 3, earlier)
	if err != nil || done || version != 1 {
		t.Fatalf("a run behind the log: version %d, done %v, %v; want version 1 taken", version, done, err)
	}
	// Through Commit, it reads the log again and lands at version 2.
	stale := New(pair.config)
	stale.known = &earlier
	if err := stale.Commit(t.Context(), 3, dataflow.RowBatch{Schema: testSchema, Rows: zset.Batch[row.Row]{{Row: line(3, "c"), Weight: 1}}}); err != nil {
		t.Fatal(err)
	}
	entries := pair.log()
	if len(entries) != 3 || entries[2].state.Epoch != 3 || len(live(entries)) != 1 {
		t.Fatalf("the log after the stale run: %d entries, last %+v", len(entries), entries[len(entries)-1].state)
	}
}

// A full refresh resets the sink: one commit removes every file, the
// epoch stays, and a second reset does nothing. The next epoch copies the
// table again.
func TestReset(t *testing.T) {
	pair := newCopied(t, Config{FileRows: 1})
	pair.commit(1, zset.Change[row.Row]{Row: line(1, "a"), Weight: 1}, zset.Change[row.Row]{Row: line(2, "b"), Weight: 1},
		zset.Change[row.Row]{Row: line(3, "c"), Weight: 1})
	other := New(pair.config) // the engine resets through another sink of the table
	for range 2 {
		if err := other.Reset(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	entries := pair.log()
	if len(entries) != 2 || len(live(entries)) != 0 || len(entries[1].removes) != len(entries[0].adds) {
		t.Fatalf("after the reset: %d entries, %d live files", len(entries), len(live(entries)))
	}
	if epoch, found, err := other.LastEpoch(t.Context()); err != nil || !found || epoch != 1 {
		t.Fatalf("LastEpoch after the reset: %d %v %v", epoch, found, err)
	}
	// The refresh drops the table and writes it again from a later epoch.
	if err := table.Drop(t.Context(), pair.config.Table); err != nil {
		t.Fatal(err)
	}
	writer, err := table.OpenWriter(t.Context(), pair.config.Table, testWriter)
	if err != nil {
		t.Fatal(err)
	}
	pair.writer = writer
	// The sink that committed before knows a state the reset moved on
	// from: it finds its Delta version taken and reads the log again.
	pair.commit(5, zset.Change[row.Row]{Row: line(1, "a"), Weight: 1})
	entries = pair.log()
	if len(entries) != 3 || len(live(entries)) != 1 || entries[2].state.Epoch != 5 {
		t.Fatalf("after the refresh: %d entries, %d live files, state %+v", len(entries), len(live(entries)), entries[len(entries)-1].state)
	}
}

// The buckets double while the files would hold more than FileRows rows,
// and never shrink.
func TestTheBucketsGrow(t *testing.T) {
	pair := newCopied(t, Config{FileRows: 3})
	pair.commit(1, zset.Change[row.Row]{Row: line(1, "a"), Weight: 2})
	if buckets := pair.log()[0].state.Buckets; buckets != 1 {
		t.Fatalf("%d buckets for 2 rows, want 1", buckets)
	}
	pair.commit(2, zset.Change[row.Row]{Row: line(2, "b"), Weight: 10})
	if buckets := pair.log()[1].state.Buckets; buckets != 4 {
		t.Fatalf("%d buckets for 12 rows at 3 a file, want 4", buckets)
	}
	pair.commit(3, zset.Change[row.Row]{Row: line(2, "b"), Weight: -10})
	if buckets := pair.log()[2].state.Buckets; buckets != 4 {
		t.Fatalf("%d buckets after a delete, want 4: they never shrink", buckets)
	}
}

// In Column mode a row is written once with its weight; the schema has
// _weight at the end. A change of mode writes the metaData again and
// rewrites every file.
func TestWeightsModes(t *testing.T) {
	pair := newCopied(t, Config{Weights: Column})
	pair.commit(1, zset.Change[row.Row]{Row: line(1, "a"), Weight: 3})
	first := pair.log()[0]
	if first.state.Weights != "column" || first.state.Files[0].Rows != 1 {
		t.Fatalf("column mode: %+v", first.state)
	}
	rowsMode := New(Config{Table: pair.config.Table, Writer: testWriter, Location: pair.config.Location, Weights: Rows})
	if _, _, err := pair.writer.CommitRows(t.Context(), 2, testSchema, nil); err != nil {
		t.Fatal(err)
	}
	if err := rowsMode.Commit(t.Context(), 2, dataflow.RowBatch{Schema: testSchema}); err != nil {
		t.Fatal(err)
	}
	second := pair.log()[1]
	if !second.metadata || second.state.Weights != "rows" || second.state.Files[0].Rows != 3 || len(second.removes) != 1 {
		t.Fatalf("after the change to rows: %+v", second)
	}
}

// A schema change writes the metaData again and rewrites every file,
// also in an epoch with no rows.
func TestASchemaChangeRewritesTheFiles(t *testing.T) {
	pair := newCopied(t, Config{})
	pair.commit(1, zset.Change[row.Row]{Row: line(1, "a"), Weight: 1})
	wider := row.MustSchema(append(testSchema.Columns(), row.Column{Name: "city", Kind: row.KindString, Nullable: true})...)
	if _, _, err := pair.writer.CommitRows(t.Context(), 2, wider, nil); err != nil {
		t.Fatal(err)
	}
	if err := pair.sink.Commit(t.Context(), 2, dataflow.RowBatch{Schema: wider}); err != nil {
		t.Fatal(err)
	}
	entries := pair.log()
	if len(entries) != 2 || !entries[1].metadata || len(entries[1].adds) != 1 || len(entries[1].removes) != 1 {
		t.Fatalf("after the new column: %+v", entries)
	}
}

// A staged epoch keeps none of its pieces and copies the table at commit.
func TestAStagedEpoch(t *testing.T) {
	pair := newCopied(t, Config{})
	changes := zset.Batch[row.Row]{{Row: line(1, "a"), Weight: 1}}
	if _, _, err := pair.writer.CommitRows(t.Context(), 1, testSchema, changes); err != nil {
		t.Fatal(err)
	}
	staged, err := pair.sink.StageEpoch(t.Context(), 1)
	if err != nil {
		t.Fatal(err)
	}
	for _, piece := range []dataflow.RowBatch{{Schema: testSchema}, {Schema: testSchema, Rows: changes}} {
		if err := staged.Add(t.Context(), piece); err != nil {
			t.Fatal(err)
		}
	}
	if err := staged.Commit(t.Context()); err != nil {
		t.Fatal(err)
	}
	if entries := pair.log(); len(entries) != 1 || len(entries[0].adds) != 1 {
		t.Fatalf("the staged epoch: %+v", entries)
	}
}

// A location that holds a Delta table stream did not write, or the copy
// of another table, is refused with an error that says what to do.
func TestALocationThatIsNotThisCopyIsRefused(t *testing.T) {
	pair := newCopied(t, Config{})
	pair.commit(1, zset.Change[row.Row]{Row: line(1, "a"), Weight: 1})
	other := New(Config{Table: pair.config.Table, Location: pair.config.Location, Writer: table.WriterID{Pipeline: "shop", Table: "refunds"}})
	if _, _, err := other.LastEpoch(t.Context()); err == nil || !strings.Contains(err.Error(), "another delta.copy location") {
		t.Fatalf("the copy of another table: %v", err)
	}

	foreign := filepath.Join(t.TempDir(), "foreign")
	bucket, err := storage.Open(t.Context(), foreign)
	if err != nil {
		t.Fatal(err)
	}
	commitText := `{"commitInfo":{"timestamp":1,"operation":"WRITE"}}` + "\n"
	if err := bucket.Put(t.Context(), logKey(0), strings.NewReader(commitText)); err != nil {
		t.Fatal(err)
	}
	if _, err := Latest(t.Context(), foreign); err == nil || !strings.Contains(err.Error(), "not written by stream") {
		t.Fatalf("a Delta table stream did not write: %v", err)
	}
	newer := `{"commitInfo":{"timestamp":1,"stream":{"format":99}}}` + "\n"
	if err := bucket.Put(t.Context(), logKey(1), strings.NewReader(newer)); err != nil {
		t.Fatal(err)
	}
	if _, err := Latest(t.Context(), foreign); err == nil || !strings.Contains(err.Error(), "format 99") {
		t.Fatalf("a state of another format: %v", err)
	}
}

// The same rows give the same files and the same names on every run, in
// any order of the table's rows: a replay needs it.
func TestTheFilesDoNotDependOnTheOrderOfTheRows(t *testing.T) {
	var rows zset.Batch[row.Row]
	for key := range int64(30) {
		rows = append(rows, zset.Change[row.Row]{Row: line(key, strings.Repeat("v", int(key%4))), Weight: key%3 + 1})
	}
	reversed := slices.Clone(rows)
	slices.Reverse(reversed)
	names := func(input zset.Batch[row.Row]) []string {
		groups, buckets := spread(input, Rows, 1, 8)
		var out []string
		for index, group := range groups {
			out = append(out, groupHash("schema", Rows, group)+"/"+string(rune('a'+index)))
		}
		return append(out, string(rune('0'+buckets)))
	}
	if left, right := names(rows), names(reversed); !slices.Equal(left, right) {
		t.Fatalf("the buckets depend on the order of the rows:\n%v\n%v", left, right)
	}
}

func TestNestedDeltaSchema(t *testing.T) {
	schema := row.MustSchema(row.Column{Name: "items", Kind: row.KindArray, Nested: "array<struct<cost:decimal(12,2),attrs:map<string,array<int>>>>"})
	got, err := schemaString(columnsOf(schema, Rows))
	if err != nil {
		t.Fatal(err)
	}
	const want = `{"type":"struct","fields":[
 {"name":"items","nullable":true,"metadata":{},"type":{
   "type":"array","containsNull":true,"elementType":{"type":"struct","fields":[
     {"name":"cost","nullable":true,"metadata":{},"type":"decimal(12,2)"},
     {"name":"attrs","nullable":true,"metadata":{},"type":{
       "type":"map","keyType":"string","valueContainsNull":true,
       "valueType":{"type":"array","containsNull":true,"elementType":"long"}
     }}
   ]}
 }}
 ]}`
	var actual, expected any
	if err := json.Unmarshal([]byte(got), &actual); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal([]byte(want), &expected); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(actual, expected) {
		t.Fatalf("got %s, want %s", got, want)
	}
}

func TestNestedDeltaSchemaChecksEveryStruct(t *testing.T) {
	for _, test := range []struct{ nested, problem string }{
		{"array<struct<>>", "empty struct"},
		{"array<struct<tag:int,Tag:int>>", "differ only in case"},
		{"array<map<string,struct<`bad name`:int>>>", "does not allow"},
	} {
		schema := row.MustSchema(row.Column{Name: "items", Kind: row.KindArray, Nested: test.nested})
		if err := CheckSchema(schema, Rows); err == nil || !strings.Contains(err.Error(), test.problem) || !strings.Contains(err.Error(), "items") {
			t.Errorf("%s: %v", test.nested, err)
		}
	}
}
