package storage

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// TestSyncCost splits the cost of one durable write into its parts, so the
// floor of a write path is visible: how much of a Put is the sync of the
// file, how much the sync of its directory, and how little the bytes
// matter. It is a measurement, not a check, and it is what says whether a
// change that writes fewer objects is worth making. Run it with -v.
func TestSyncCost(t *testing.T) {
	dir := t.TempDir()
	const n = 50
	timeIt := func(name string, f func(i int)) time.Duration {
		start := time.Now()
		for i := range n {
			f(i)
		}
		d := time.Since(start) / n
		t.Logf("%-40s %v", name, d)
		return d
	}

	timeIt("write a small file, no sync", func(i int) {
		p := filepath.Join(dir, fmt.Sprintf("a-%d", i))
		os.WriteFile(p, []byte("x"), 0o644)
	})
	timeIt("write a small file + fsync the file", func(i int) {
		p := filepath.Join(dir, fmt.Sprintf("b-%d", i))
		f, _ := os.Create(p)
		f.WriteString("x")
		f.Sync()
		f.Close()
	})
	timeIt("fsync the directory alone", func(int) {
		d, err := openDir(dir)
		if err != nil || d == nil {
			t.Fatalf("openDir: %v", err)
		}
		d.Sync()
		d.Close()
	})
	timeIt("rename within the directory", func(i int) {
		p := filepath.Join(dir, fmt.Sprintf("c-%d", i))
		os.WriteFile(p, []byte("x"), 0o644)
		rename(p, filepath.Join(dir, fmt.Sprintf("d-%d", i)))
	})

	// A full Local write, as the engine makes it.
	b, err := NewLocal(filepath.Join(dir, "bucket"))
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	timeIt("Local.Put, durable", func(i int) {
		if err := b.Put(ctx, fmt.Sprintf("k/%d", i), bytes.NewReader([]byte("hello"))); err != nil {
			t.Fatal(err)
		}
	})
	timeIt("Local.Put, best effort", func(i int) {
		if err := b.Put(BestEffort(ctx), fmt.Sprintf("m/%d", i), bytes.NewReader([]byte("hello"))); err != nil {
			t.Fatal(err)
		}
	})
	timeIt("Local.Put, 64 KiB, durable", func(i int) {
		if err := b.Put(ctx, fmt.Sprintf("big/%d", i), bytes.NewReader(make([]byte, 64<<10))); err != nil {
			t.Fatal(err)
		}
	})
}
