package files_test

import (
	"fmt"
	"runtime"
	"slices"
	"strings"
	"testing"

	"github.com/uhstray-io/stream/internal/dataflow"
	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/source/files"
	"github.com/uhstray-io/stream/storage"
	"github.com/uhstray-io/stream/zset"
)

// The files of an epoch are decoded in parallel. The rows, the schema, the
// errors and the skipped records must be those of a decode one file after
// another, at any GOMAXPROCS, in every evolution mode. (Not parallel: it
// sets GOMAXPROCS.)
func TestRowsParallelDecodeIsSequential(t *testing.T) {
	dir := t.TempDir()
	b, err := storage.Open(t.Context(), dir)
	if err != nil {
		t.Fatal(err)
	}
	// 60 files. Most add nothing; some add a field, widen a column, give a
	// conflicting value or hold a bad line, so the schema changes in the
	// middle of an epoch and later files must be decoded again.
	for i := range 60 {
		var sb strings.Builder
		for j := range 50 {
			id := i*1000 + j
			switch {
			case i == 7 && j == 20:
				fmt.Fprintf(&sb, `{"id":%d,"page":"p","extra_%d":true}`+"\n", id, i)
			case i == 13 && j == 3:
				fmt.Fprintf(&sb, `{"id":%d,"page":"p","score":1.5}`+"\n", id)
			case i == 21 && j == 40:
				fmt.Fprintf(&sb, `{"id":"text-%d","page":"p"}`+"\n", id)
			case i == 30 && j == 0:
				sb.WriteString("{not json\n")
			case i%11 == 5 && j == 9:
				fmt.Fprintf(&sb, `{"id":%d,"page":"p","new_%d":%d}`+"\n", id, i, j)
			default:
				fmt.Fprintf(&sb, `{"id":%d,"page":"p%d","score":%d}`+"\n", id, j%7, j)
			}
		}
		put(t, b, fmt.Sprintf("f%03d.jsonl", i), sb.String())
	}
	type outcome struct {
		err     string
		schemas []string
		rows    []zset.Batch[row.Row]
		skipped []string
	}
	run := func(procs int, mode row.Evolution, skip bool) outcome {
		defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(procs))
		var o outcome
		opts := []files.Option{files.Evolve(mode, files.EvolveSchema), files.MaxFilesPerEpoch(25), files.SampleFiles(3)}
		if skip {
			opts = append(opts, files.IngestMode(files.Permissive),
				files.ReportSkippedTo(skipReport(func(bad *files.SkippedInput) { o.skipped = append(o.skipped, bad.Error()) })))
		}
		src := files.Rows("v", dir, files.JSON, opts...)
		var from []byte
		for {
			to, err := src.Latest(t.Context(), from)
			if err == nil && string(to) != string(from) {
				var batch dataflow.RowBatch
				if batch, err = src.Read(t.Context(), from, to); err == nil {
					o.schemas = append(o.schemas, batch.Schema.String()+" "+batch.Schema.Fingerprint())
					o.rows = append(o.rows, batch.Rows)
				}
			}
			if err != nil {
				o.err = err.Error()
				return o
			}
			if string(to) == string(from) {
				return o
			}
			from = to
		}
	}
	for _, mode := range []row.Evolution{row.AddNewColumns, row.Rescue, row.FailOnNewColumns, row.NoEvolution} {
		for _, skip := range []bool{false, true} {
			want := run(1, mode, skip)
			for _, procs := range []int{2, 8} {
				got := run(procs, mode, skip)
				if got.err != want.err || !slices.Equal(got.schemas, want.schemas) || !slices.Equal(got.skipped, want.skipped) ||
					!slices.EqualFunc(got.rows, want.rows, func(a, b zset.Batch[row.Row]) bool { return slices.Equal(a, b) }) {
					t.Errorf("%v skip=%v GOMAXPROCS=%d differs from GOMAXPROCS=1:\nerr %q / %q\nschemas %v / %v\nskipped %v / %v",
						mode, skip, procs, got.err, want.err, got.schemas, want.schemas, got.skipped, want.skipped)
				}
			}
			t.Logf("%v skip=%v: %d epochs, err %q, skipped %d", mode, skip, len(want.rows), want.err, len(want.skipped))
			if mode == row.AddNewColumns && skip && (want.err != "" || len(want.skipped) != 2 || len(want.rows) != 3) {
				t.Errorf("AddNewColumns with skipping: err %q, skipped %v, %d epochs; want 3 epochs and two skipped lines", want.err, want.skipped, len(want.rows))
			}
		}
	}
}

// With a backlog, the source decodes the next epoch ahead. What an epoch
// returns must not depend on it: the same as a fresh source that reads the
// same offsets, also when a file appears between two epochs (the listing
// changes and the decoded-ahead result is not used).
func TestRowsPrefetchIsTransparent(t *testing.T) {
	dir := t.TempDir()
	b, err := storage.Open(t.Context(), dir)
	if err != nil {
		t.Fatal(err)
	}
	file := func(name string, field string, n int) {
		var sb strings.Builder
		for j := range n {
			fmt.Fprintf(&sb, `{"id":%d,"%s":%d}`+"\n", j, field, j)
		}
		put(t, b, name, sb.String())
	}
	for i := range 12 {
		file(fmt.Sprintf("f%02d.jsonl", i), "a", 100)
	}
	var skipped []string
	src := files.Rows("v", dir, files.JSON, files.MaxFilesPerEpoch(4),
		files.IngestMode(files.Permissive),
		files.ReportSkippedTo(skipReport(func(bad *files.SkippedInput) { skipped = append(skipped, bad.Error()) })))
	epochs := 0
	var from []byte
	for epoch := 0; ; epoch++ {
		if epoch == 1 {
			// Sorts before the files not read yet: the epoch decoded
			// ahead no longer matches the listing.
			file("f04a.jsonl", "b", 10)
			put(t, b, "f04b.jsonl", "{bad\n{\"id\":1}\n")
		}
		to, err := src.Latest(t.Context(), from)
		if err != nil {
			t.Fatal(err)
		}
		if string(to) == string(from) {
			break
		}
		got, err := src.Read(t.Context(), from, to)
		if err != nil {
			t.Fatal(err)
		}
		fresh := files.Rows("v", dir, files.JSON, files.MaxFilesPerEpoch(4), files.IngestMode(files.Permissive))
		want, err := fresh.Read(t.Context(), from, to)
		if err != nil {
			t.Fatal(err)
		}
		if got.Schema.Fingerprint() != want.Schema.Fingerprint() || !slices.Equal(got.Rows, want.Rows) {
			t.Fatalf("epoch %d: %v %d rows, a fresh read gives %v %d rows", epoch, got.Schema, len(got.Rows), want.Schema, len(want.Rows))
		}
		epochs++
		from = to
	}
	if epochs != 4 || len(skipped) != 1 {
		t.Fatalf("%d epochs and %d skipped records (%v), want 4 and 1", epochs, len(skipped), skipped)
	}
}

// A large file in an epoch of few files is decoded in parts. The rows, the
// schema, the errors (with their line numbers) and the skipped records must
// be those of decoding the file whole, at any GOMAXPROCS, in every
// evolution mode. (Not parallel: it sets GOMAXPROCS.)
func TestRowsSplitFileIsSequential(t *testing.T) {
	dir := t.TempDir()
	b, err := storage.Open(t.Context(), dir)
	if err != nil {
		t.Fatal(err)
	}
	// Two files of about 1.5 MB. The schema changes in the middle of a
	// file, so later parts must be decoded again: a new field, a widened
	// column, a conflicting value, bad lines, blank lines, and a line
	// longer than a part.
	for i := range 2 {
		var sb strings.Builder
		for j := range 12_000 {
			id := i*100_000 + j
			switch {
			case i == 0 && j == 3001:
				fmt.Fprintf(&sb, `{"id":%d,"page":"p","extra":true}`+"\n", id)
			case i == 0 && j == 5002:
				fmt.Fprintf(&sb, `{"id":%d,"page":"p","score":2.5}`+"\n", id)
			case i == 0 && j == 7003:
				fmt.Fprintf(&sb, `{"id":"text-%d","page":"p"}`+"\n", id)
			case i == 0 && j == 8004, i == 1 && j == 11_999:
				sb.WriteString("{not json\n")
			case j%4000 == 10:
				sb.WriteString("\n")
			case i == 1 && j == 0:
				fmt.Fprintf(&sb, `{"id":%d,"page":"p","first_%d":1}`+"\n", id, i)
			case i == 1 && j == 6000:
				fmt.Fprintf(&sb, `{"id":%d,"page":"%s"}`+"\n", id, strings.Repeat("y", 600_000))
			case i == 1 && j == 9000:
				fmt.Fprintf(&sb, `{"id":%d,"page":"p","late":"x"}`+"\n", id)
			default:
				fmt.Fprintf(&sb, `{"id":%d,"page":"p%d","score":%d,"pad":"%s"}`+"\n", id, j%7, j, strings.Repeat("z", 60))
			}
		}
		put(t, b, fmt.Sprintf("f%d.jsonl", i), sb.String())
	}
	type outcome struct {
		err     string
		schema  string
		rows    zset.Batch[row.Row]
		skipped []string
	}
	run := func(procs int, mode row.Evolution, skip bool) outcome {
		defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(procs))
		var o outcome
		opts := []files.Option{files.Evolve(mode, files.EvolveSchema), files.SampleFiles(1)}
		if skip {
			opts = append(opts, files.IngestMode(files.Permissive),
				files.ReportSkippedTo(skipReport(func(bad *files.SkippedInput) { o.skipped = append(o.skipped, bad.Error()) })))
		}
		src := files.Rows("v", dir, files.JSON, opts...)
		to, err := src.Latest(t.Context(), nil)
		if err == nil {
			var batch dataflow.RowBatch
			if batch, err = src.Read(t.Context(), nil, to); err == nil {
				o.schema, o.rows = batch.Schema.String()+" "+batch.Schema.Fingerprint(), batch.Rows
			}
		}
		if err != nil {
			o.err = err.Error()
		}
		return o
	}
	for _, mode := range []row.Evolution{row.AddNewColumns, row.Rescue, row.FailOnNewColumns, row.NoEvolution} {
		for _, skip := range []bool{false, true} {
			want := run(1, mode, skip)
			for _, procs := range []int{3, 8} {
				got := run(procs, mode, skip)
				if got.err != want.err || got.schema != want.schema || !slices.Equal(got.skipped, want.skipped) || !slices.Equal(got.rows, want.rows) {
					t.Errorf("%v skip=%v GOMAXPROCS=%d differs from GOMAXPROCS=1:\nerr %q / %q\nschema %v / %v\nskipped %v / %v\nrows %d / %d",
						mode, skip, procs, got.err, want.err, got.schema, want.schema, got.skipped, want.skipped, len(got.rows), len(want.rows))
				}
			}
			t.Logf("%v skip=%v: %d rows, err %q, skipped %v", mode, skip, len(want.rows), want.err, want.skipped)
		}
	}
}
