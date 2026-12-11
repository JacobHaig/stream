package replay

import (
	"os"
	"path/filepath"
	"testing"
)

// TestFullLoadMatchesBatched is the claim the full mode exists to test:
// loading the whole input at once and applying the same records as many
// incremental batches end in the same tables, with the same checksums and
// the same totals. Only the number of updates differs.
func TestFullLoadMatchesBatched(t *testing.T) {
	batched := runSmall(t, Config{Size: Small, Seed: 1}, nil)
	full := runSmall(t, Config{Size: Small, Seed: 1, Full: true}, nil)
	for _, failure := range full.Failures {
		t.Error("full load:", failure)
	}
	batchedSummary, fullSummary := batched.Summary, full.Summary
	if batchedSummary.Batches == fullSummary.Batches {
		t.Errorf("both runs report %d batches; the full load should take one update", batchedSummary.Batches)
	}
	batchedSummary.Batches, fullSummary.Batches = 0, 0
	if diff := DiffGolden(fullSummary, batchedSummary); diff != "" {
		t.Errorf("a full load and a batched run of the same seed differ:\n%s", diff)
	}
	if epochs := full.Batches[0].Epochs; epochs < 1 {
		t.Errorf("the full load committed %d epochs", epochs)
	}
}

// TestInputIsRemovedAsItIsRead: the run writes its input just before the
// engine needs it and deletes it once the update that read it has
// committed, so the input never piles up and the folder is empty at the
// end. This is what keeps a 1 GiB run from needing 1 GiB of input on
// disk.
func TestInputIsRemovedAsItIsRead(t *testing.T) {
	dir := t.TempDir()
	res := runSmall(t, Config{Size: Small, Seed: 1, Dir: dir}, nil)
	for _, failure := range res.Failures {
		t.Error(failure)
	}
	if res.PeakInput >= res.Summary.InputBytes/4 {
		t.Errorf("the input held at once peaked at %d bytes of %d delivered; it should be a few batches",
			res.PeakInput, res.Summary.InputBytes)
	}
	left := dirBytes(filepath.Join(dir, "landing"))
	if left != 0 {
		t.Errorf("the landing folder holds %d bytes after the run", left)
	}
}

// TestKeepInputKeepsTheFiles: with KeepInput the files stay, so a kept
// run can be opened again with the stream command.
func TestKeepInputKeepsTheFiles(t *testing.T) {
	dir := t.TempDir()
	res := runSmall(t, Config{Size: Small, Seed: 1, Dir: dir, Batches: 6, KeepInput: true}, nil)
	if res.PeakInput == 0 {
		t.Fatal("no input was written")
	}
	if left := dirBytes(filepath.Join(dir, "landing")); left != res.PeakInput {
		t.Errorf("the landing folder holds %d bytes, %d were written", left, res.PeakInput)
	}
	if _, err := os.Stat(filepath.Join(dir, "stream.yaml")); err != nil {
		t.Error(err)
	}
}

// TestInputInMemory keeps the input out of the file system, so the run's
// folder holds only the lake.
func TestInputInMemory(t *testing.T) {
	dir := t.TempDir()
	res := runSmall(t, Config{Size: Small, Seed: 1, Dir: dir, Landing: "mem://replay-test-input/landing"}, nil)
	for _, failure := range res.Failures {
		t.Error(failure)
	}
	if left := dirBytes(filepath.Join(dir, "landing")); left != 0 {
		t.Errorf("the run folder holds %d bytes of landing files; the input was meant to stay in memory", left)
	}
	// Besides the lake the folder holds only the pipeline SQL and the
	// stream.yaml, a few kilobytes.
	if res.PeakDisk-res.PeakLake > 64<<10 {
		t.Errorf("peak disk %d is %d bytes above peak lake %d, so something besides the lake went to disk",
			res.PeakDisk, res.PeakDisk-res.PeakLake, res.PeakLake)
	}
}
