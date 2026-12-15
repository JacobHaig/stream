package table

import (
	"bytes"
	"io"
	"runtime"
	"strings"
	"testing"

	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/storage"
	"github.com/uhstray-io/stream/table/internal/rowblock"
	"github.com/uhstray-io/stream/zset"
)

// partsBatch returns about 3.5 parts of changes, with weights of 0 (which
// are not written), negative weights and values of several kinds.
func partsBatch() (*row.Schema, zset.Batch[row.Row]) {
	s := row.MustSchema(row.Column{Name: "i", Kind: row.KindInt, Nullable: true},
		row.Column{Name: "s", Kind: row.KindString, Nullable: true}, row.Column{Name: "f", Kind: row.KindFloat, Nullable: true})
	n := 3*partRows + partRows/2
	b := make(zset.Batch[row.Row], n)
	for i := range n {
		b[i] = zset.Change[row.Row]{Row: row.Make(row.Int(int64(i)), row.String(strings.Repeat("x", i%40)), row.Float(float64(i)/3)),
			Weight: int64(i%5) - 1}
	}
	return s, b
}

// sequentialRowsFile is the data file one goroutine would write: the
// header, then one block per part.
func sequentialRowsFile(b zset.Batch[row.Row]) ([]byte, counts) {
	var wantN counts
	want := rowblock.AppendHeader(nil)
	var encoder rowblock.Encoder
	var keep zset.Batch[row.Row]
	for start := 0; start < len(b); start += partRows {
		keep = keep[:0]
		for _, c := range b[start:min(start+partRows, len(b))] {
			if c.Weight != 0 {
				keep = append(keep, c)
				wantN.add(c.Weight)
			}
		}
		if len(keep) > 0 {
			var err error
			if want, err = rowblock.AppendBlocks(want, &encoder, keep); err != nil {
				panic(err)
			}
		}
	}
	return want, wantN
}

// The data file is the same bytes whatever the number of cores, read
// with Read or with WriteTo.
func TestRowsBodyIsTheSequentialEncoding(t *testing.T) {
	s, b := partsBatch()
	want, wantN := sequentialRowsFile(b)
	for _, procs := range []int{1, 3, 8} {
		old := runtime.GOMAXPROCS(procs)
		read := newRowsBody(s, b)
		got, err := io.ReadAll(read)
		read.stop()
		var buf bytes.Buffer
		written := newRowsBody(s, b)
		_, werr := written.WriteTo(&buf)
		written.stop()
		runtime.GOMAXPROCS(old)
		if err != nil || werr != nil {
			t.Fatalf("GOMAXPROCS=%d: %v, %v", procs, err, werr)
		}
		if !bytes.Equal(got, want) || !bytes.Equal(buf.Bytes(), want) {
			t.Errorf("GOMAXPROCS=%d: the content differs from the sequential encoding", procs)
		}
		if read.n != wantN || written.n != wantN || read.size != int64(len(want)) {
			t.Errorf("GOMAXPROCS=%d: counts %+v and %+v, size %d, want %+v and %d", procs, read.n, written.n, read.size, wantN, len(want))
		}
	}
}

// A row that does not fit, in a later part, fails the write with the error
// of the first such row, and nothing is stored.
func TestRowsFileBadRowStoresNothing(t *testing.T) {
	s, b := partsBatch()
	bad := 2*partRows + 7
	b[bad].Row = row.Make(row.String("not an int"))
	b[bad+partRows/2].Row = row.Make(row.Bool(true))
	for _, procs := range []int{1, 8} {
		old := runtime.GOMAXPROCS(procs)
		st := &store{b: storage.NewMem(), loc: "mem://test"}
		_, _, err := st.writeRowsFile(t.Context(), "data/x.srb", s, b)
		runtime.GOMAXPROCS(old)
		if err == nil || !strings.Contains(err.Error(), "row (not an int)") {
			t.Errorf("GOMAXPROCS=%d: error %v, want the first row that does not fit", procs, err)
		}
		for info, err := range st.b.List(t.Context(), "") {
			t.Errorf("GOMAXPROCS=%d: stored %v (%v)", procs, info.Key, err)
		}
	}
}

// A batch with only weights of 0 writes no file.
func TestRowsFileNoChanges(t *testing.T) {
	st := &store{b: storage.NewMem(), loc: "mem://test"}
	f, n, err := st.writeRowsFile(t.Context(), "data/x.srb", row.MustSchema(), zset.Batch[row.Row]{{Row: row.Make(), Weight: 0}})
	if err != nil || f != (AddFile{}) || n != (counts{}) {
		t.Fatalf("got %+v %+v %v, want nothing", f, n, err)
	}
	for info := range st.b.List(t.Context(), "") {
		t.Errorf("stored %v", info.Key)
	}
}
