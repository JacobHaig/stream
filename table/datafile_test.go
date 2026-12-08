package table

import (
	"bufio"
	"bytes"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	"github.com/uhstray-io/stream/storage"
)

// An encode that panics after Put has started (the engine recovers panics
// from table commits) must not leave the Put goroutine blocked, a temp file
// behind, or a data file stored.
func TestDataFilePanicStopsPut(t *testing.T) {
	dir := t.TempDir()
	local, err := storage.NewLocal(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, b := range []storage.Bucket{storage.NewMem(), local} {
		s := &store{loc: "test://t", b: b}
		before := runtime.NumGoroutine()
		var recovered any
		func() {
			defer func() { recovered = recover() }()
			s.writeDataFile(t.Context(), "data/x.jsonl", func(w *bufio.Writer) (counts, error) {
				w.Write(bytes.Repeat([]byte("a"), 300<<10)) // over the buffer: Put starts
				panic("encode panicked")
			})
		}()
		if recovered != "encode panicked" {
			t.Fatalf("recovered %v, want the original panic", recovered)
		}
		deadline := time.Now().Add(2 * time.Second)
		for runtime.NumGoroutine() > before && time.Now().Before(deadline) {
			time.Sleep(10 * time.Millisecond)
		}
		if after := runtime.NumGoroutine(); after > before {
			buf := make([]byte, 1<<16)
			t.Fatalf("goroutines %d -> %d: Put leaked\n%s", before, after, buf[:runtime.Stack(buf, true)])
		}
		if _, err := b.Stat(t.Context(), "data/x.jsonl"); err == nil {
			t.Fatal("a data file was stored after the panic")
		}
	}
	// No temp file is left in the local bucket.
	var left []string
	filepath.WalkDir(dir, func(p string, d os.DirEntry, err error) error {
		if err == nil && !d.IsDir() {
			left = append(left, p)
		}
		return nil
	})
	if len(left) > 0 {
		t.Fatalf("files left behind: %v", left)
	}
}
