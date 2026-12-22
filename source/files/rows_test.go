package files_test

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/uhstray-io/stream/format"
	"github.com/uhstray-io/stream/internal/dataflow"
	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/source/files"
	"github.com/uhstray-io/stream/storage"
	"github.com/uhstray-io/stream/zset"
)

// epoch plans and reads one epoch.
func epoch(t *testing.T, src *files.RowsSource, from []byte) ([]byte, dataflow.RowBatch) {
	t.Helper()
	to, err := src.Latest(t.Context(), from)
	if err != nil {
		t.Fatal(err)
	}
	b, err := src.Read(t.Context(), from, to)
	if err != nil {
		t.Fatal(err)
	}
	return to, b
}

func names(s *row.Schema) string { return strings.Join(s.Names(), ",") }

// The user's scenario: a day-1 file without seq, then a day-2 file with seq.
// The schema grows, the old rows keep their identity, and the change is
// reported.
func TestRowsSchemaGrowth(t *testing.T) {
	backends(t, func(t *testing.T, url string, b storage.Bucket) {
		ctx := t.Context()
		put(t, b, "day1.jsonl", `{"id":1,"page":"home"}`+"\n"+`{"id":2,"page":"cart"}`)
		src := files.Rows("page_views", url, files.JSON)
		if s, err := src.Schema(ctx); err != nil || names(s) != "id,page" {
			t.Fatalf("inferred schema = %v, %v", s, err)
		}
		o1, b1 := epoch(t, src, nil)
		home := row.Make(row.Int(1), row.String("home"))
		if names(b1.Schema) != "id,page" || !zset.Equal(b1.Rows, zset.Insert(home, row.Make(row.Int(2), row.String("cart")))) {
			t.Fatalf("day 1 = %v %v", b1.Schema, b1.Rows)
		}

		put(t, b, "day2.jsonl", `{"id":3,"page":"pay","seq":7}`)
		o2, b2 := epoch(t, src, o1)
		if names(b2.Schema) != "id,page,seq" || b2.Schema.Column(2).Kind != row.KindInt {
			t.Fatalf("day 2 schema = %v", b2.Schema)
		}
		if !zset.Equal(b2.Rows, zset.Insert(row.Make(row.Int(3), row.String("pay"), row.Int(7)))) {
			t.Fatalf("day 2 rows = %v", b2.Rows)
		}
		// The day-1 row is the same element under the new schema.
		if !home.Get(2).IsNull() || home != row.Make(row.Int(1), row.String("home"), row.Null()) {
			t.Fatal("old row identity changed")
		}
		changes, err := src.SchemaChanges(t.Context(), o1, o2)
		if err != nil || len(changes) != 1 || changes[0].Op != row.AddColumn || changes[0].Column != "seq" || changes[0].Impact != row.ImpactAppend {
			t.Fatalf("SchemaChanges = %v, %v", changes, err)
		}
		if first, _ := src.SchemaChanges(t.Context(), nil, o1); len(first) != 2 {
			t.Fatalf("first epoch changes = %v, want every column", first)
		}
		if s, _ := src.Schema(ctx); names(s) != "id,page,seq" {
			t.Fatalf("Schema after day 2 = %v", s)
		}
		if s, _ := src.SchemaAt(ctx, o1); names(s) != "id,page" {
			t.Fatalf("SchemaAt(day 1) = %v", s)
		}
		// Nothing new.
		if o3, err := src.Latest(ctx, o2); err != nil || string(o3) != string(o2) {
			t.Fatalf("Latest with nothing new = %s, %v", o3, err)
		}
	})
}

func TestRowsEvolutionModes(t *testing.T) {
	day1 := `{"id":1,"page":"home"}`
	day2 := `{"id":2,"page":"cart","extra":{"a":true}}`
	for _, tc := range []struct {
		mode    row.Evolution
		schema  string
		row     row.Row
		failure error
	}{
		{row.AddNewColumns, "id,page,extra", row.Make(row.Int(2), row.String("cart"), row.String(`{"a":true}`)), nil},
		{row.Rescue, "id,page,_rescued_data", row.Make(row.Int(2), row.String("cart"), row.String(`{"extra":{"a":true}}`)), nil},
		{row.FailOnNewColumns, "", row.Row{}, row.ErrNewColumn},
		{row.NoEvolution, "id,page", row.Make(row.Int(2), row.String("cart")), nil},
	} {
		t.Run(tc.mode.String(), func(t *testing.T) {
			dir := t.TempDir()
			b, _ := storage.Open(t.Context(), dir)
			put(t, b, "1.jsonl", day1)
			src := files.Rows("v", dir, files.JSON, files.Evolve(tc.mode, files.EvolveSchema))
			o1, b1 := epoch(t, src, nil)
			if names(b1.Schema) != "id,page" {
				t.Fatalf("initial schema = %v (inference must add columns in every mode)", b1.Schema)
			}
			put(t, b, "2.jsonl", day2)
			if tc.failure != nil {
				if _, err := src.Latest(t.Context(), o1); !errors.Is(err, tc.failure) {
					t.Fatalf("err = %v, want %v", err, tc.failure)
				}
				return
			}
			_, b2 := epoch(t, src, o1)
			if names(b2.Schema) != tc.schema || !zset.Equal(b2.Rows, zset.Insert(tc.row)) {
				t.Fatalf("schema %v rows %v; want %s %v", b2.Schema, b2.Rows, tc.schema, tc.row)
			}
		})
	}
}

// Int widens to Float: the change is flagged as a widening, and every value
// of the epoch is a Float, whichever file it came from.
func TestRowsWiden(t *testing.T) {
	dir := t.TempDir()
	b, _ := storage.Open(t.Context(), dir)
	put(t, b, "1.jsonl", `{"amount":5}`)
	src := files.Rows("v", dir, files.JSON)
	o1, b1 := epoch(t, src, nil)
	if b1.Schema.Column(0).Kind != row.KindInt || b1.Rows[0].Row != row.Make(row.Int(5)) {
		t.Fatalf("day 1 = %v %v", b1.Schema, b1.Rows)
	}
	put(t, b, "2a.jsonl", `{"amount":7}`)
	put(t, b, "2b.jsonl", `{"amount":5.5}`)
	o2, b2 := epoch(t, src, o1)
	if b2.Schema.Column(0).Kind != row.KindFloat {
		t.Fatalf("schema = %v", b2.Schema)
	}
	if !zset.Equal(b2.Rows, zset.Insert(row.Make(row.Float(7)), row.Make(row.Float(5.5)))) {
		t.Fatalf("rows = %v, want floats only", b2.Rows)
	}
	changes, _ := src.SchemaChanges(t.Context(), o1, o2)
	if len(changes) != 1 || changes[0].Op != row.WidenColumn || changes[0].Impact != row.ImpactWiden {
		t.Fatalf("changes = %v, want a widen", changes)
	}
	// An integer in an already-Float column is a Float too.
	put(t, b, "3.jsonl", `{"amount":8}`)
	_, b3 := epoch(t, src, o2)
	if b3.Rows[0].Row != row.Make(row.Float(8)) {
		t.Fatalf("rows = %v", b3.Rows)
	}
}

// A replay after a crash (a new source instance, with more files present
// and a different sample) gives exactly the same rows and schema.
func TestRowsReplayDeterminism(t *testing.T) {
	backends(t, func(t *testing.T, url string, b storage.Bucket) {
		ctx := t.Context()
		put(t, b, "b.jsonl", `{"id":1}`)
		first := files.Rows("v", url, files.JSON, files.MaxFilesPerEpoch(1))
		o1, b1 := epoch(t, first, nil)
		put(t, b, "c.jsonl", `{"id":2,"seq":1.5}`)
		o2, err := first.Latest(ctx, o1)
		if err != nil {
			t.Fatal(err)
		}
		want, err := first.Read(ctx, o1, o2)
		if err != nil {
			t.Fatal(err)
		}

		// Crash. New files appear, including one that sorts first and would
		// change a fresh sample.
		put(t, b, "a.jsonl", `{"zzz":"first","id":"text"}`)
		put(t, b, "d.jsonl", `{"id":3,"more":true}`)
		again := files.Rows("v", url, files.JSON, files.MaxFilesPerEpoch(1))
		r1, err := again.Read(ctx, nil, o1)
		if err != nil || r1.Schema.Fingerprint() != b1.Schema.Fingerprint() || !slices.Equal(r1.Rows, b1.Rows) {
			t.Fatalf("replay of epoch 1 = %v %v, %v; want %v %v", r1.Schema, r1.Rows, err, b1.Schema, b1.Rows)
		}
		r2, err := again.Read(ctx, o1, o2)
		if err != nil || r2.Schema.Fingerprint() != want.Schema.Fingerprint() || !slices.Equal(r2.Rows, want.Rows) {
			t.Fatalf("replay of epoch 2 = %v %v, %v; want %v %v", r2.Schema, r2.Rows, err, want.Schema, want.Rows)
		}
		// The new instance continues from the pinned schema.
		if s, _ := again.Schema(ctx); s.Fingerprint() != want.Schema.Fingerprint() {
			t.Fatalf("Schema after replay = %v, want %v", s, want.Schema)
		}
		// A file changed after it was planned fails the replay.
		put(t, b, "c.jsonl", `{"id":2,"seq":"changed"}`)
		if _, err := again.Read(ctx, o1, o2); err == nil || !strings.Contains(err.Error(), "changed") {
			t.Fatalf("replay after a file change = %v, want an error", err)
		}
	})
}

func TestRowsCaseInsensitive(t *testing.T) {
	dir := t.TempDir()
	b, _ := storage.Open(t.Context(), dir)
	put(t, b, "1.jsonl", `{"ID":1}`)
	put(t, b, "2.jsonl", `{"id":2}`)
	exact := files.Rows("v", dir, files.JSON, files.SampleFiles(1))
	if _, b1 := epoch(t, exact, nil); names(b1.Schema) != "ID,id" {
		t.Fatalf("case-sensitive schema = %v", b1.Schema)
	}
	folded := files.Rows("v", dir, files.JSON, files.SampleFiles(1), files.CaseInsensitive())
	_, b2 := epoch(t, folded, nil)
	if names(b2.Schema) != "ID" || !zset.Equal(b2.Rows, zset.Insert(row.Make(row.Int(1)), row.Make(row.Int(2)))) {
		t.Fatalf("case-insensitive = %v %v", b2.Schema, b2.Rows)
	}
}

func TestRowsCSVAndOptions(t *testing.T) {
	backends(t, func(t *testing.T, url string, b storage.Bucket) {
		ctx := t.Context()
		put(t, b, "1.csv", "id,amount\n1,10\n2,x\n3,30\n")
		put(t, b, "2.csv", "id,amount,seq\n4,40,1\n")
		put(t, b, "notes.txt", "not data")

		var skipped []int
		src := files.Rows("csv", url, files.CSV, files.Glob("*.csv"), files.SampleFiles(1),
			files.IngestMode(files.Permissive),
			files.ReportSkippedTo(skipReport(func(bad *files.SkippedInput) { skipped = append(skipped, bad.Line) })),
			files.ReaderOptions(format.CSVSampleRows(1)))
		if s, err := src.Schema(ctx); err != nil {
			t.Fatal(err)
		} else if names(s) != "id,amount" {
			t.Fatalf("sampled schema = %v", s)
		}
		_, batch := epoch(t, src, nil)
		want := zset.Insert(row.Make(row.Int(1), row.Int(10)), row.Make(row.Int(3), row.Int(30)), row.Make(row.Int(4), row.Int(40), row.Int(1)))
		if names(batch.Schema) != "id,amount,seq" || !zset.Equal(batch.Rows, want) {
			t.Fatalf("csv = %v %v, want %v", batch.Schema, batch.Rows, want)
		}
		if len(skipped) != 1 || skipped[0] != 3 {
			t.Fatalf("skipped lines = %v, want [3]", skipped)
		}

		// A fixed schema: no inference, and None keeps it.
		fixed := row.MustSchema(row.Column{Name: "id", Kind: row.KindString, Nullable: true})
		src2 := files.Rows("csv2", url, files.CSV, files.Glob("2.csv"), files.WithSchema(fixed), files.Evolve(row.NoEvolution, files.EvolveSchema))
		_, b2 := epoch(t, src2, nil)
		if names(b2.Schema) != "id" || !zset.Equal(b2.Rows, zset.Insert(row.Make(row.String("4")))) {
			t.Fatalf("fixed schema = %v %v", b2.Schema, b2.Rows)
		}
	})
}

// A backlog larger than the per-epoch byte cap is read over several epochs:
// every row exactly once, and each epoch replays to the same rows.
func TestRowsBacklogSplitByBytes(t *testing.T) {
	backends(t, func(t *testing.T, url string, b storage.Bucket) {
		const n = 9
		want := zset.Batch[row.Row]{}
		for i := range n {
			line := fmt.Sprintf(`{"id":%d,"pad":"%s"}`, i, strings.Repeat("x", 80))
			put(t, b, fmt.Sprintf("f%02d.jsonl", i), line)
			want = append(want, zset.Insert(row.Make(row.Int(int64(i)), row.String(strings.Repeat("x", 80))))...)
		}
		// About two files per epoch; a single file larger than the cap is
		// still taken alone.
		opts := []files.Option{files.MaxBytesPerEpoch(200)}
		src := files.Rows("backlog", url, files.JSON, opts...)
		var got zset.Batch[row.Row]
		var offsets [][]byte
		var from []byte
		for range n + 1 {
			to, batch := epoch(t, src, from)
			if string(to) == string(from) {
				break
			}
			if len(batch.Rows) == 0 || len(batch.Rows) > 2 {
				t.Fatalf("epoch has %d rows, want 1 or 2", len(batch.Rows))
			}
			got = append(got, batch.Rows...)
			offsets = append(offsets, from, to)
			from = to
		}
		if len(offsets)/2 < n/2 {
			t.Fatalf("%d epochs, want the backlog split", len(offsets)/2)
		}
		if !zset.Equal(zset.Consolidate(got), zset.Consolidate(want)) {
			t.Fatalf("rows = %v, want each once", got)
		}
		// A new source (a restart) replays each recorded epoch identically.
		again := files.Rows("backlog", url, files.JSON, opts...)
		var replay zset.Batch[row.Row]
		for i := 0; i < len(offsets); i += 2 {
			r, err := again.Read(t.Context(), offsets[i], offsets[i+1])
			if err != nil {
				t.Fatal(err)
			}
			replay = append(replay, r.Rows...)
		}
		if !zset.Equal(zset.Consolidate(replay), zset.Consolidate(want)) {
			t.Fatalf("replay = %v", replay)
		}
	})
}

// A small preview must not retain all the changes of the last file in
// the unused tail of its result slice.
func TestJSONPreviewDropsUnusedRows(t *testing.T) {
	dir := t.TempDir()
	bucket, err := storage.Open(t.Context(), dir)
	if err != nil {
		t.Fatal(err)
	}
	put(t, bucket, "first.json", "{\"id\":1}\n")
	put(t, bucket, "second.json", strings.Repeat("{\"id\":2}\n", 1000))
	source := files.Rows("events", dir, files.JSON)
	sample, err := source.SampleRead(t.Context(), 2, 0)
	if err != nil {
		t.Fatal(err)
	}
	rows := sample.Batch.Rows
	if !sample.Truncated || len(rows) != 2 || rows[1].Row.Get(0).Int() != 2 ||
		len(sample.Spans) != 2 || sample.Spans[1].Start != 1 || sample.Spans[1].End != 2 {
		t.Fatalf("unexpected preview: %+v", sample)
	}
	for _, change := range rows[len(rows):cap(rows)] {
		if change.Row.Len() != 0 {
			t.Fatal("preview retained a row past the limit")
		}
	}
}
