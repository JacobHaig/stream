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
		opts := []files.Option{files.Evolve(mode), files.MaxFilesPerEpoch(25), files.SampleFiles(3)}
		if skip {
			opts = append(opts, files.SkipBadRecords(func(e *files.BadRecordError) { o.skipped = append(o.skipped, e.Error()) }))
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
	for _, mode := range []row.Evolution{row.AddNewColumns, row.Rescue, row.FailOnNewColumns, row.None} {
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
