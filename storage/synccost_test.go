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
	const runs = 50
	timeIt := func(name string, work func(index int)) time.Duration {
		start := time.Now()
		for i := range runs {
			work(i)
		}
		average := time.Since(start) / runs
		t.Logf("%-40s %v", name, average)
		return average
	}

	timeIt("write a small file, no sync", func(index int) {
		path := filepath.Join(dir, fmt.Sprintf("a-%d", index))
		os.WriteFile(path, []byte("x"), 0o644)
	})
	timeIt("write a small file + fsync the file", func(index int) {
		path := filepath.Join(dir, fmt.Sprintf("b-%d", index))
		file, _ := os.Create(path)
		file.WriteString("x")
		file.Sync()
		file.Close()
	})
	timeIt("fsync the directory alone", func(int) {
		directory, err := openDir(dir)
		if err != nil || directory == nil {
			t.Fatalf("openDir: %v", err)
		}
		directory.Sync()
		directory.Close()
	})
	timeIt("rename within the directory", func(index int) {
		path := filepath.Join(dir, fmt.Sprintf("c-%d", index))
		os.WriteFile(path, []byte("x"), 0o644)
		rename(path, filepath.Join(dir, fmt.Sprintf("d-%d", index)))
	})

	// A full Local write, as the engine makes it.
	local, err := NewLocal(filepath.Join(dir, "bucket"))
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	timeIt("Local.Put, durable", func(index int) {
		if err := local.Put(ctx, fmt.Sprintf("k/%d", index), bytes.NewReader([]byte("hello"))); err != nil {
			t.Fatal(err)
		}
	})
	timeIt("Local.Put, best effort", func(index int) {
		if err := local.Put(BestEffort(ctx), fmt.Sprintf("m/%d", index), bytes.NewReader([]byte("hello"))); err != nil {
			t.Fatal(err)
		}
	})
	timeIt("Local.Put, 64 KiB, durable", func(index int) {
		if err := local.Put(ctx, fmt.Sprintf("big/%d", index), bytes.NewReader(make([]byte, 64<<10))); err != nil {
			t.Fatal(err)
		}
	})
}
