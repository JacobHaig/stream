package engine

import (
	"strings"
	"testing"

	"github.com/uhstray-io/stream/storage"
)

// TestShortNodeFileIsLoud: the manifest records the size of every node
// state file. A file that is shorter than that was cut off, and reading
// it as far as it goes restores a node from half its state: the pipeline
// then carries on from a state that never existed, and the rows the lost
// half stood for are gone with no word anywhere.
func TestShortNodeFileIsLoud(t *testing.T) {
	ctx := t.Context()
	bucket, err := storage.Open(ctx, memURL("ckpt"))
	if err != nil {
		t.Fatal(err)
	}
	if err := bucket.Put(ctx, "state/n", strings.NewReader("abc")); err != nil {
		t.Fatal(err)
	}
	runner := &runner{ckpt: checkpoints{bucket}}

	if _, err := runner.readNodeFile(ctx, "state/n", 10); err == nil {
		t.Fatal("a node file cut from 10 bytes to 3 was read as state, not as damage")
	} else if !strings.Contains(err.Error(), "10") || !strings.Contains(err.Error(), "3") {
		t.Errorf("error does not give both sizes: %v", err)
	}

	// The size in the manifest is what the file had when it was written,
	// and a reader of a newer format may find more: that is still read
	// whole.
	for _, size := range []int{0, 1, 3} {
		got, err := runner.readNodeFile(ctx, "state/n", size)
		if err != nil {
			t.Fatalf("size %d: %v", size, err)
		}
		if string(got) != "abc" {
			t.Fatalf("size %d: read %q, want the whole file", size, got)
		}
	}
}
