package shapes_test

import (
	"bytes"
	"encoding/csv"
	"encoding/json"
	"io"
	"runtime"
	"runtime/metrics"
	"testing"

	"github.com/uhstray-io/stream/bench/shapes"
	"github.com/uhstray-io/stream/storage"
)

// readFile reads one generated file whole.
func readFile(t *testing.T, g *shapes.Gen, i int) []byte {
	t.Helper()
	rc, err := g.Open(t.Context(), g.Key(i))
	if err != nil {
		t.Fatalf("open %s: %v", g.Key(i), err)
	}
	defer rc.Close()
	b, err := io.ReadAll(rc)
	if err != nil {
		t.Fatalf("read %s: %v", g.Key(i), err)
	}
	return b
}

func newGen(t *testing.T, seed uint64, files, rows int, f shapes.Format) *shapes.Gen {
	t.Helper()
	g, err := shapes.NewGen(seed, files, rows, shapes.DefaultWidth, f)
	if err != nil {
		t.Fatal(err)
	}
	g.Reveal(files)
	return g
}

// A file's bytes depend only on the seed and the file's index: two
// buckets with the same seed give the same bytes, reading one twice gives
// the same bytes, and another seed gives different ones.
func TestGenIsDeterministic(t *testing.T) {
	for _, f := range []shapes.Format{shapes.JSONLines, shapes.CSV} {
		t.Run(string(f), func(t *testing.T) {
			a, b := newGen(t, 7, 5, 11, f), newGen(t, 7, 5, 11, f)
			other := newGen(t, 8, 5, 11, f)
			same := true
			for i := range 5 {
				one := readFile(t, a, i)
				if !bytes.Equal(one, readFile(t, b, i)) {
					t.Fatalf("file %d differs between two buckets of seed 7", i)
				}
				if !bytes.Equal(one, readFile(t, a, i)) {
					t.Fatalf("file %d differs when it is read again", i)
				}
				if !bytes.Equal(one, readFile(t, other, i)) {
					same = false
				}
			}
			if same {
				t.Error("seed 8 gave the same bytes as seed 7")
			}
		})
	}
}

// Stat reports the size a read really delivers, and the ETag of a file
// does not change. The file source checks both before it reads, so a
// shape that got either wrong would fail the run, not the test.
func TestGenStatMatchesContent(t *testing.T) {
	for _, f := range []shapes.Format{shapes.JSONLines, shapes.CSV} {
		t.Run(string(f), func(t *testing.T) {
			g := newGen(t, 3, 4, 7, f)
			var total int64
			for i := range 4 {
				info, err := g.Stat(t.Context(), g.Key(i))
				if err != nil {
					t.Fatal(err)
				}
				data := readFile(t, g, i)
				if info.Size != int64(len(data)) {
					t.Errorf("file %d: Stat says %d bytes, a read gave %d", i, info.Size, len(data))
				}
				if info.ETag == "" {
					t.Errorf("file %d has no ETag", i)
				}
				again, _ := g.Stat(t.Context(), g.Key(i))
				if again != info {
					t.Errorf("file %d: Stat changed between calls", i)
				}
				total += info.Size
			}
			if total != g.Bytes() {
				t.Errorf("the files are %d bytes, Bytes says %d", total, g.Bytes())
			}
		})
	}
}

// The rows parse, and each file holds exactly the rows it was asked for.
func TestGenRowsParse(t *testing.T) {
	g := newGen(t, 1, 3, 9, shapes.JSONLines)
	for i := range 3 {
		n := 0
		for line := range bytes.Lines(readFile(t, g, i)) {
			var m map[string]any
			if err := json.Unmarshal(bytes.TrimSpace(line), &m); err != nil {
				t.Fatalf("file %d line %d: %v (%q)", i, n, err, line)
			}
			if len(m) != 6 {
				t.Fatalf("file %d line %d has %d fields, want 6", i, n, len(m))
			}
			n++
		}
		if n != 9 {
			t.Errorf("file %d has %d rows, want 9", i, n)
		}
	}
	c := newGen(t, 1, 2, 9, shapes.CSV)
	for i := range 2 {
		recs, err := csv.NewReader(bytes.NewReader(readFile(t, c, i))).ReadAll()
		if err != nil {
			t.Fatalf("file %d: %v", i, err)
		}
		if len(recs) != 10 || len(recs[0]) != 6 {
			t.Errorf("file %d: %d records of %d fields, want 10 of 6", i, len(recs), len(recs[0]))
		}
	}
}

// Only the revealed files exist: a listing finds exactly them, in key
// order, and the rest cannot be opened.
func TestGenReveal(t *testing.T) {
	g, err := shapes.NewGen(2, 12, 3, shapes.DefaultWidth, shapes.JSONLines)
	if err != nil {
		t.Fatal(err)
	}
	for _, n := range []int{0, 1, 5, 12} {
		g.Reveal(n)
		var keys []string
		for info, err := range g.List(t.Context(), "") {
			if err != nil {
				t.Fatal(err)
			}
			keys = append(keys, info.Key)
		}
		if len(keys) != n {
			t.Fatalf("after Reveal(%d) the listing has %d keys", n, len(keys))
		}
		for i := 1; i < len(keys); i++ {
			if keys[i-1] >= keys[i] {
				t.Fatalf("keys are not in order: %q then %q", keys[i-1], keys[i])
			}
		}
		if n < 12 {
			if _, err := g.Open(t.Context(), g.Key(n)); err == nil {
				t.Fatalf("file %d opened although it is not revealed", n)
			}
		}
	}
}

// The revision token changes when files arrive and not otherwise, which
// is what lets the file source skip a listing while nothing is new.
func TestGenRevision(t *testing.T) {
	g, err := shapes.NewGen(2, 4, 3, shapes.DefaultWidth, shapes.JSONLines)
	if err != nil {
		t.Fatal(err)
	}
	g.Reveal(2)
	a, _ := g.Revision(t.Context(), "", "")
	b, _ := g.Revision(t.Context(), "", a)
	if a == "" || a != b {
		t.Fatalf("the token changed while nothing did: %q then %q", a, b)
	}
	g.Reveal(3)
	if c, _ := g.Revision(t.Context(), "", a); c == a {
		t.Errorf("the token stayed %q after a file arrived", a)
	}
}

// The bucket is read-only: nothing can be written into it by mistake.
func TestGenIsReadOnly(t *testing.T) {
	g := newGen(t, 1, 2, 2, shapes.JSONLines)
	var b storage.Bucket = g
	if b.Put(t.Context(), "x", bytes.NewReader(nil)) == nil ||
		b.PutIfAbsent(t.Context(), "x", bytes.NewReader(nil)) == nil ||
		b.Delete(t.Context(), "x") == nil {
		t.Error("a write into the generated bucket succeeded")
	}
}

// heapNow is the bytes of heap objects, live and not yet collected.
func heapNow() uint64 {
	s := []metrics.Sample{{Name: "/memory/classes/heap/objects:bytes"}}
	metrics.Read(s)
	return s[0].Value.Uint64()
}

// The bucket holds no dataset: reading 64 MiB of files through it leaves
// the heap where it was, because it makes one row at a time and keeps
// nothing.
func TestGenHoldsNoDataset(t *testing.T) {
	const files, rows = 4096, 128
	g := newGen(t, 5, files, rows, shapes.JSONLines)
	total := g.Bytes()
	if total < 64<<20 {
		t.Fatalf("the test shape is only %d bytes; it must be large enough to show growth", total)
	}
	runtime.GC()
	before := heapNow()
	buf := make([]byte, 32<<10)
	var read int64
	for i := range files {
		rc, err := g.Open(t.Context(), g.Key(i))
		if err != nil {
			t.Fatal(err)
		}
		for {
			n, err := rc.Read(buf)
			read += int64(n)
			if err == io.EOF {
				break
			}
			if err != nil {
				t.Fatal(err)
			}
		}
		rc.Close()
	}
	if read != total {
		t.Fatalf("read %d bytes, the files are %d", read, total)
	}
	grew := int64(heapNow()) - int64(before)
	runtime.KeepAlive(g)
	if grew > total/8 {
		t.Errorf("the heap grew %d bytes while %d bytes of files were read; the bucket is keeping them", grew, total)
	}
}
