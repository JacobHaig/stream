package table_test

import (
	"context"
	"maps"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/uhstray-io/stream/internal/dataflow"
	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/storage/s3/s3test"
	"github.com/uhstray-io/stream/table"
	"github.com/uhstray-io/stream/zset"
)

func col(name string, k row.Kind) row.Column { return row.Column{Name: name, Kind: k, Nullable: true} }

func commitRows(t *testing.T, w *table.Writer, epoch uint64, s *row.Schema, b zset.Batch[row.Row]) int64 {
	t.Helper()
	v, _, err := w.CommitRows(t.Context(), epoch, s, b)
	if err != nil {
		t.Fatalf("commit rows epoch %d: %v", epoch, err)
	}
	return v
}

func rowSnapshot(t *testing.T, loc string) (*row.Schema, map[row.Row]int64) {
	t.Helper()
	s, b, err := table.RowSnapshot(t.Context(), loc)
	if err != nil {
		t.Fatal(err)
	}
	return s, zset.ToMap(b)
}

// Every kind of value survives a write and a read with its identity: the
// row read back is == the row written, except that an Int in a Float column
// is the Float of the same number.
func TestRowRoundTrip(t *testing.T) {
	eachLocation(t, func(t *testing.T, loc string) {
		schema := row.MustSchema(col("b", row.KindBool), col("i", row.KindInt), col("f", row.KindFloat),
			col("s", row.KindString), col("y", row.KindBytes), col("ts", row.KindTimestamp), col("d", row.KindDate), col("n", row.KindNull))
		ts := time.Date(2026, 12, 7, 10, 11, 12, 123456000, time.UTC)
		rows := []row.Row{
			row.Make(row.Bool(true), row.Int(42), row.Float(1.5), row.String("hé \"<x>\"\n"), row.Bytes([]byte{0, 1, 255}), row.Timestamp(ts), row.Date(20000)),
			row.Make(row.Bool(false), row.Int(math.MinInt64), row.Float(3), row.String(""), row.Bytes(nil), row.TimestampMicros(-1), row.Date(-5)),
			row.Make(row.Null(), row.Int(math.MaxInt64), row.Float(1e21)),
			row.Make(row.Null(), row.Null(), row.Float(math.NaN()), row.String("\xff\xfe invalid utf-8")),
			row.Make(row.Null(), row.Null(), row.Float(math.Inf(1))),
			row.Make(row.Null(), row.Null(), row.Float(math.Inf(-1))),
			row.Make(row.Null(), row.Null(), row.Float(math.Copysign(0, -1))),
			row.Make(row.Null(), row.Null(), row.Int(7)), // an Int fits a Float column, and is stored as a Float
			row.Make(row.Null(), row.Int(0), row.Float(-2.5e-300)),
			row.Make(), // all NULL
		}
		w := mustOpen(t, loc, writerA)
		commitRows(t, w, 1, schema, zset.Insert(rows...))
		gotSchema, got := rowSnapshot(t, loc)
		if gotSchema.Fingerprint() != schema.Fingerprint() {
			t.Fatalf("schema = %v, want %v", gotSchema, schema)
		}
		rows[7] = row.Make(row.Null(), row.Null(), row.Float(7))
		want := zset.ToMap(zset.Insert(rows...))
		if !maps.Equal(got, want) {
			t.Fatalf("rows read back differ:\n got %v\nwant %v", got, want)
		}
	})
}

// The user's scenario at the table level: a day-1 schema without seq, then a
// day-2 schema with seq. The table schema grows, old rows read seq as NULL,
// and their identities do not change.
func TestSchemaGrowth(t *testing.T) {
	eachLocation(t, func(t *testing.T, loc string) {
		ctx := t.Context()
		day1 := row.MustSchema(col("id", row.KindInt), col("page", row.KindString))
		day2, changes, err := day1.Evolve(row.MustSchema(col("seq", row.KindInt)), row.AddNewColumns)
		if err != nil || len(changes) != 1 {
			t.Fatal(changes, err)
		}
		old := row.Make(row.Int(1), row.String("home"))
		fresh := row.Make(row.Int(2), row.String("cart"), row.Int(10))

		w := mustOpen(t, loc, writerA)
		v1 := commitRows(t, w, 1, day1, zset.Insert(old))
		src := table.Rows("bronze_feed", loc)
		off1, err := src.Latest(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		v2 := commitRows(t, w, 2, day2, zset.Insert(fresh))
		// The same schema again records no new schema version.
		commitRows(t, w, 3, day2, zset.Insert(row.Make(row.Int(3), row.String("pay"), row.Int(11))))

		s, got := rowSnapshot(t, loc)
		if s.Len() != 3 || s.Column(2).Name != "seq" {
			t.Fatalf("schema = %v, want id, page, seq", s)
		}
		if got[old] != 1 || got[fresh] != 1 {
			t.Fatalf("snapshot = %v: old and new rows must keep their identity", got)
		}
		if !old.Get(2).IsNull() {
			t.Fatal("old row must read seq as NULL")
		}

		hist, err := table.SchemaHistory(ctx, loc)
		if err != nil {
			t.Fatal(err)
		}
		if len(hist) != 2 || hist[0].Version != v1 || hist[1].Version != v2 || hist[1].SchemaVersion != 2 {
			t.Fatalf("history = %+v", hist)
		}
		if c := hist[1].Changes; len(c) != 1 || c[0].Op != row.AddColumn || c[0].Column != "seq" || c[0].Impact != row.ImpactAppend {
			t.Fatalf("day-2 changes = %v", c)
		}
		if len(hist[0].Changes) != 2 || hist[0].Timestamp.IsZero() {
			t.Fatalf("first history entry = %+v", hist[0])
		}

		// The change feed pins the schema to each offset.
		b1, err := src.Read(ctx, nil, off1)
		if err != nil || b1.Schema.Len() != 2 || !zset.Equal(b1.Rows, zset.Insert(old)) {
			t.Fatalf("epoch 1 batch = %v %v, %v", b1.Schema, b1.Rows, err)
		}
		if sa, err := src.SchemaAt(ctx, off1); err != nil || sa.Len() != 2 {
			t.Fatalf("SchemaAt(epoch 1) = %v, %v", sa, err)
		}
		off2, err := src.Latest(ctx, off1)
		if err != nil {
			t.Fatal(err)
		}
		b2, err := src.Read(ctx, off1, off2)
		if err != nil || b2.Schema.Len() != 3 || len(b2.Rows) != 2 {
			t.Fatalf("epoch 2 batch = %v %v, %v", b2.Schema, b2.Rows, err)
		}
		// A replay is identical; a fresh source (no cache) agrees.
		again, err := table.Rows("bronze_feed", loc).Read(ctx, off1, off2)
		if err != nil || again.Schema.Fingerprint() != b2.Schema.Fingerprint() || !slices.Equal(again.Rows, b2.Rows) {
			t.Fatalf("replay = %v %v, %v", again.Schema, again.Rows, err)
		}
		if ch, err := src.SchemaChanges(ctx, off1, off2); err != nil || len(ch) != 1 || ch[0].Column != "seq" {
			t.Fatalf("SchemaChanges = %v, %v", ch, err)
		}
		if ls, err := src.Schema(ctx); err != nil || ls.Len() != 3 {
			t.Fatalf("Schema() = %v, %v", ls, err)
		}
		// One read of everything carries the newest schema.
		all, err := table.Rows("other", loc).Read(ctx, nil, off2)
		if err != nil || all.Schema.Len() != 3 || len(all.Rows) != 3 {
			t.Fatalf("full read = %v %v, %v", all.Schema, all.Rows, err)
		}
	})
}

func TestSchemaWidenAndBreaking(t *testing.T) {
	eachLocation(t, func(t *testing.T, loc string) {
		ctx := t.Context()
		ints := row.MustSchema(col("amount", row.KindInt), col("note", row.KindNull))
		floats, changes, err := ints.Evolve(row.MustSchema(col("amount", row.KindFloat), col("note", row.KindString)), row.AddNewColumns)
		if err != nil || len(changes) != 2 {
			t.Fatal(changes, err)
		}
		w := mustOpen(t, loc, writerA)
		commitRows(t, w, 1, ints, zset.Insert(row.Make(row.Int(5))))
		commitRows(t, w, 2, floats, zset.Insert(row.Make(row.Float(5.5), row.String("x"))))
		hist, err := table.SchemaHistory(ctx, loc)
		if err != nil || len(hist) != 2 {
			t.Fatalf("history = %+v, %v", hist, err)
		}
		impacts := map[string]row.Impact{}
		for _, c := range hist[1].Changes {
			impacts[c.Column] = c.Impact
		}
		if impacts["amount"] != row.ImpactWiden || impacts["note"] != row.ImpactAppend {
			t.Fatalf("widen changes = %v", hist[1].Changes)
		}
		// The old Int row reads as the Float it now is, however it is
		// read, so 5 and 5.0 are one row.
		want := map[row.Row]int64{row.Make(row.Float(5)): 1, row.Make(row.Float(5.5), row.String("x")): 1}
		if _, got := rowSnapshot(t, loc); !maps.Equal(got, want) {
			t.Fatalf("snapshot = %v, want %v", got, want)
		}
		if got := readAllRows(t, loc); !maps.Equal(got, want) {
			t.Fatalf("change feed = %v, want %v", got, want)
		}

		// A writer whose input is behind (the table grew since) commits
		// under the table's schema.
		w2 := mustOpen(t, loc, table.WriterID{Pipeline: "p", Table: "late"})
		commitRows(t, w2, 1, ints, zset.Insert(row.Make(row.Int(6))))
		if hist, _ := table.SchemaHistory(ctx, loc); len(hist) != 2 {
			t.Fatalf("a behind writer recorded a schema: %+v", hist)
		}

		// A rename is breaking.
		renamed := row.MustSchema(col("total", row.KindFloat), col("note", row.KindString))
		if _, _, err := w.CommitRows(ctx, 3, renamed, zset.Insert(row.Make(row.Float(1)))); err == nil || !strings.Contains(err.Error(), "full refresh") {
			t.Fatalf("rename: err = %v, want a breaking change error", err)
		}
		// A row that does not fit its schema is refused.
		if _, _, err := w.CommitRows(ctx, 3, floats, zset.Insert(row.Make(row.Bool(true)))); err == nil {
			t.Fatal("bool in a float column: want error")
		}
		if _, _, err := w.CommitRows(ctx, 3, floats, zset.Insert(row.Make(row.Null(), row.Null(), row.Int(1)))); err == nil {
			t.Fatal("row wider than the schema: want error")
		}
	})
}

// Typed and dynamic tables do not mix.
func TestTypedAndDynamicDoNotMix(t *testing.T) {
	eachLocation(t, func(t *testing.T, loc string) {
		ctx := t.Context()
		dyn, typed := loc+"/dyn", loc+"/typed"
		mustCommit(t, mustOpen(t, typed, writerA), 1, zset.Insert(row1))
		commitRows(t, mustOpen(t, dyn, writerA), 1, row.MustSchema(col("a", row.KindInt)), zset.Insert(row.Make(row.Int(1))))

		if _, _, err := mustOpen(t, dyn, writerA).Commit(ctx, 2, changes(zset.Insert(row1))); err == nil {
			t.Fatal("typed commit on a dynamic table: want error")
		}
		if _, _, err := mustOpen(t, typed, writerA).CommitRows(ctx, 2, row.MustSchema(col("a", row.KindInt)), nil); err == nil {
			t.Fatal("row commit on a typed table: want error")
		}
		if _, err := table.SnapshotBatch[rec](ctx, dyn); err == nil {
			t.Fatal("typed snapshot of a dynamic table: want error")
		}
		if _, _, err := table.RowSnapshot(ctx, typed); err == nil {
			t.Fatal("row snapshot of a typed table: want error")
		}
		src := table.Source[rec]("t", dyn)
		to, _ := src.Latest(ctx, nil)
		if _, err := src.Read(ctx, nil, to); err == nil {
			t.Fatal("typed feed of a dynamic table: want error")
		}
		rs := table.Rows("r", typed)
		to, _ = rs.Latest(ctx, nil)
		if _, err := rs.Read(ctx, nil, to); err == nil {
			t.Fatal("row feed of a typed table: want error")
		}
	})
}

var row1 = rec{1, "a"}

// Compaction merges rows written under different schema versions, keeps the
// latest schema in the checkpoint, and leaves snapshot and change feed
// unchanged.
func TestCompactAcrossSchemaVersions(t *testing.T) {
	eachLocation(t, func(t *testing.T, loc string) {
		ctx := t.Context()
		s1 := row.MustSchema(col("id", row.KindInt))
		s2, _, _ := s1.Evolve(row.MustSchema(col("seq", row.KindInt)), row.AddNewColumns)
		s3, _, _ := s2.Evolve(row.MustSchema(col("seq", row.KindFloat)), row.AddNewColumns)
		a, b, c := row.Make(row.Int(1)), row.Make(row.Int(2), row.Int(20)), row.Make(row.Int(3), row.Float(3.5))
		w := mustOpen(t, loc, writerA)
		commitRows(t, w, 1, s1, zset.Insert(a, a))
		commitRows(t, w, 2, s2, zset.Batch[row.Row]{{Row: a, Weight: -1}, {Row: b, Weight: 1}})
		commitRows(t, w, 3, s3, zset.Insert(c))
		feedBefore := readAllRows(t, loc)
		_, before := rowSnapshot(t, loc)

		if err := table.Compact(ctx, loc); err != nil {
			t.Fatal(err)
		}
		log, _ := table.Log(ctx, loc)
		last := log[len(log)-1]
		if !last.Checkpoint || last.SchemaVersion != 3 || last.Schema == nil || last.Schema.Fingerprint() != s3.Fingerprint() || last.Adds[0].Rows != 3 {
			t.Fatalf("checkpoint = %+v", last)
		}
		s, after := rowSnapshot(t, loc)
		if !maps.Equal(after, before) || s.Fingerprint() != s3.Fingerprint() {
			t.Fatalf("after compaction: %v %v, want %v", s, after, before)
		}
		b = row.Make(row.Int(2), row.Float(20)) // seq has widened since
		want := map[row.Row]int64{a: 1, b: 1, c: 1}
		if !maps.Equal(after, want) {
			t.Fatalf("snapshot = %v, want %v", after, want)
		}
		if got := readAllRows(t, loc); !maps.Equal(got, feedBefore) {
			t.Fatalf("change feed after compaction = %v, want %v", got, feedBefore)
		}
		// A writer opened after compaction finds the schema in the
		// checkpoint: the same schema records no new version.
		commitRows(t, mustOpen(t, loc, writerA), 4, s3, zset.Delete(a))
		if hist, _ := table.SchemaHistory(ctx, loc); len(hist) != 3 {
			t.Fatalf("history after compaction = %d entries, want 3", len(hist))
		}
		if err := table.Compact(ctx, loc); err != nil {
			t.Fatal(err)
		}
		if _, got := rowSnapshot(t, loc); !maps.Equal(got, map[row.Row]int64{b: 1, c: 1}) {
			t.Fatalf("snapshot after second compaction = %v", got)
		}
	})
}

func readAllRows(t *testing.T, loc string) map[row.Row]int64 {
	t.Helper()
	src := table.Rows("all", loc)
	to, err := src.Latest(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}
	b, err := src.Read(t.Context(), nil, to)
	if err != nil {
		t.Fatal(err)
	}
	return zset.ToMap(b.Rows)
}

func TestRowSinkReset(t *testing.T) {
	eachLocation(t, func(t *testing.T, loc string) {
		ctx := t.Context()
		s := row.MustSchema(col("id", row.KindInt))
		sink := table.RowSink(loc, writerA)
		for e := uint64(1); e <= 2; e++ {
			if err := sink.Commit(ctx, e, batch(s, zset.Insert(row.Make(row.Int(int64(e)))))); err != nil {
				t.Fatal(err)
			}
		}
		if err := sink.Reset(ctx); err != nil {
			t.Fatal(err)
		}
		if err := sink.Commit(ctx, 1, batch(s, zset.Insert(row.Make(row.Int(9))))); err != nil {
			t.Fatal(err)
		}
		if _, got := rowSnapshot(t, loc); !maps.Equal(got, map[row.Row]int64{row.Make(row.Int(9)): 1}) {
			t.Fatalf("snapshot after reset = %v", got)
		}
	})
}

func TestRowsS3(t *testing.T) {
	srv := s3test.NewServer(t)
	srv.SetEnv(t)
	loc := srv.URL("lake", "tables/bronze")
	s1 := row.MustSchema(col("id", row.KindInt))
	s2, _, _ := s1.Evolve(row.MustSchema(col("seq", row.KindInt)), row.AddNewColumns)
	w := mustOpen(t, loc, writerA)
	commitRows(t, w, 1, s1, zset.Insert(row.Make(row.Int(1))))
	commitRows(t, w, 2, s2, zset.Insert(row.Make(row.Int(2), row.Int(5))))
	if err := table.Compact(t.Context(), loc); err != nil {
		t.Fatal(err)
	}
	s, got := rowSnapshot(t, loc)
	if s.Len() != 2 || len(got) != 2 {
		t.Fatalf("snapshot = %v %v", s, got)
	}
	if hist, err := table.SchemaHistory(context.Background(), loc); err != nil || len(hist) != 2 {
		t.Fatalf("history = %v, %v", hist, err)
	}
}

func batch(s *row.Schema, b zset.Batch[row.Row]) dataflow.RowBatch {
	return dataflow.RowBatch{Schema: s, Rows: b}
}

func TestSourceKind(t *testing.T) {
	type kinder interface{ Kind() string }
	if k := any(table.Rows("t", "mem://x/t")).(kinder).Kind(); k != "table" {
		t.Fatalf("Rows Kind = %q", k)
	}
	if k := any(table.Source[int]("t", "mem://x/t")).(kinder).Kind(); k != "table" {
		t.Fatalf("Source Kind = %q", k)
	}
}

// lastCommitBytes is what the writer's last commit stored, data and log.
func lastCommitBytes(writer *table.Writer) int64 {
	stats := writer.LastCommit()
	return stats.DataBytes + stats.LogBytes
}

func TestLastCommitSize(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	loc := fileURL(dir)
	// stored returns the bytes of the data files and log entries on disk.
	stored := func() int64 {
		var n int64
		filepath.WalkDir(dir, func(p string, d os.DirEntry, err error) error {
			if err == nil && !d.IsDir() && filepath.Base(p) != "_last" && !strings.Contains(p, ".storage-tmp") {
				info, _ := d.Info()
				n += info.Size()
			}
			return nil
		})
		return n
	}
	w, err := table.OpenWriter(ctx, loc, table.WriterID{Pipeline: "p", Table: "t"})
	if err != nil {
		t.Fatal(err)
	}
	s := row.MustSchema(col("id", row.KindInt))
	commitRows(t, w, 1, s, zset.Insert(row.Make(row.Int(1)), row.Make(row.Int(2))))
	first := lastCommitBytes(w)
	if first <= 0 || first != stored() {
		t.Fatalf("the size of LastCommit after the first commit = %d, stored %d", first, stored())
	}
	// Replaying a committed epoch stores nothing.
	if _, committed, err := w.CommitRows(ctx, 1, s, zset.Insert(row.Make(row.Int(3)))); err != nil || committed {
		t.Fatalf("replay committed=%v err=%v", committed, err)
	}
	if n := lastCommitBytes(w); n != 0 {
		t.Fatalf("the size of LastCommit after a replay = %d, want 0", n)
	}
	// An empty delta stores only its log entry.
	before := stored()
	commitRows(t, w, 2, s, nil)
	if n := lastCommitBytes(w); n <= 0 || n != stored()-before {
		t.Fatalf("the size of LastCommit after an empty delta = %d, stored %d", n, stored()-before)
	}
}

func TestFeedBacklog(t *testing.T) {
	ctx := t.Context()
	loc := fileURL(t.TempDir())
	w, err := table.OpenWriter(ctx, loc, table.WriterID{Pipeline: "p", Table: "t"})
	if err != nil {
		t.Fatal(err)
	}
	s := row.MustSchema(col("id", row.KindInt))
	var data int64
	for e := range uint64(3) {
		commitRows(t, w, e+1, s, zset.Insert(row.Make(row.Int(int64(e)))))
		data += lastCommitBytes(w)
	}
	commitRows(t, w, 4, s, nil) // an empty delta: no data change
	type backlogger interface {
		Backlog(context.Context, []byte) (int, int64, time.Time, error)
	}
	src := table.Rows("t", loc, table.MaxCommitsPerEpoch(1))
	typedSrc := any(table.Source[int]("t", loc)).(backlogger)
	for _, b := range []backlogger{src, typedSrc} {
		n, size, oldest, err := b.Backlog(ctx, nil)
		if err != nil || n != 3 || size <= 0 || size >= data {
			t.Fatalf("Backlog(nil) = %d versions, %d bytes, %v; want 3 versions, under %d bytes", n, size, err, data)
		}
		// The oldest waiting version is dated from the first commit the
		// same walk counted, so versions waiting must carry a time.
		if oldest.IsZero() {
			t.Errorf("Backlog(nil) = %d versions waiting with no commit time", n)
		}
	}
	o1, err := src.Latest(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if n, _, _, err := src.Backlog(ctx, o1); err != nil || n != 2 {
		t.Fatalf("Backlog after one version = %d, %v; want 2", n, err)
	}
	o := o1
	for range 3 {
		if o, err = src.Latest(ctx, o); err != nil {
			t.Fatal(err)
		}
	}
	if n, size, _, err := src.Backlog(ctx, o); err != nil || n != 0 || size != 0 {
		t.Fatalf("Backlog when caught up = %d, %d, %v", n, size, err)
	}
	// A recreated table is an error, as for Latest.
	if err := table.Drop(ctx, loc); err != nil {
		t.Fatal(err)
	}
	commitRows(t, w, 5, s, zset.Insert(row.Make(row.Int(9))))
	if _, _, _, err := src.Backlog(ctx, o1); err == nil {
		t.Fatal("Backlog accepted an offset of a dropped table")
	}
}
