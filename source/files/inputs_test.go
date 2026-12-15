package files_test

import (
	"slices"
	"testing"

	"github.com/uhstray-io/stream/lineage"
	"github.com/uhstray-io/stream/source/files"
	"github.com/uhstray-io/stream/storage"
)

// keysOf is the file keys Inputs names for the range (from, upto].
func keysOf(t *testing.T, src *files.RowsSource, from, upto []byte) []string {
	t.Helper()
	found, err := src.Inputs(t.Context(), from, upto)
	if err != nil {
		t.Fatalf("Inputs: %v", err)
	}
	keys := make([]string, 0, len(found))
	for _, file := range found {
		keys = append(keys, file.Key)
	}
	return keys
}

// Inputs names exactly the files of the epoch's range, which is what makes
// a committed version's lineage exact. The ranges here are the ones the
// engine records, so this is the same question lineage asks of a source.
func TestInputsNamesTheFilesOfTheRange(t *testing.T) {
	backends(t, func(t *testing.T, url string, bucket storage.Bucket) {
		put(t, bucket, "day1.jsonl", `{"id":1}`)
		src := files.Rows("orders", url, files.JSON, files.MaxFilesPerEpoch(1))
		first, _ := epoch(t, src, nil)
		put(t, bucket, "day2.jsonl", `{"id":2}`)
		second, _ := epoch(t, src, first)

		if got := keysOf(t, src, nil, first); !slices.Equal(got, []string{"day1.jsonl"}) {
			t.Errorf("the first epoch read %v, want [day1.jsonl]", got)
		}
		if got := keysOf(t, src, first, second); !slices.Equal(got, []string{"day2.jsonl"}) {
			t.Errorf("the second epoch read %v, want [day2.jsonl]", got)
		}
		// The whole history, which is the range a recompute reads: every
		// file once, in key order, and never a file twice.
		if got := keysOf(t, src, nil, second); !slices.Equal(got, []string{"day1.jsonl", "day2.jsonl"}) {
			t.Errorf("a read from the start named %v, want both files once", got)
		}
	})
}

// Asking twice gives the same answer, and asking after more files arrived
// gives the same answer for the old range: a replayed epoch names the files
// of its own range, not of the source as it looks now.
func TestInputsIsStableAsMoreFilesArrive(t *testing.T) {
	backends(t, func(t *testing.T, url string, bucket storage.Bucket) {
		put(t, bucket, "a.jsonl", `{"id":1}`)
		src := files.Rows("orders", url, files.JSON, files.MaxFilesPerEpoch(1))
		first, _ := epoch(t, src, nil)
		want := keysOf(t, src, nil, first)

		put(t, bucket, "b.jsonl", `{"id":2}`)
		put(t, bucket, "c.jsonl", `{"id":3}`)
		if got := keysOf(t, src, nil, first); !slices.Equal(got, want) {
			t.Errorf("the same range named %v, then %v after two files arrived", want, got)
		}
		if got := keysOf(t, src, nil, first); !slices.Equal(got, want) {
			t.Errorf("Inputs is not deterministic: %v then %v", want, got)
		}
	})
}

// An empty range names no file: an epoch that read nothing says so, rather
// than naming everything or failing.
func TestInputsOfAnEmptyRange(t *testing.T) {
	backends(t, func(t *testing.T, url string, bucket storage.Bucket) {
		put(t, bucket, "only.jsonl", `{"id":1}`)
		src := files.Rows("orders", url, files.JSON)
		at, _ := epoch(t, src, nil)
		if got := keysOf(t, src, at, at); len(got) != 0 {
			t.Errorf("an empty range named %v, want nothing", got)
		}
	})
}

// A file that arrived late, below the watermark, is still named by the
// epoch that read it. This is the case an offset range answers and a plain
// listing by modification time does not.
func TestInputsNamesALateFile(t *testing.T) {
	backends(t, func(t *testing.T, url string, bucket storage.Bucket) {
		put(t, bucket, "b.jsonl", `{"id":2}`)
		src := files.Rows("orders", url, files.JSON)
		first, _ := epoch(t, src, nil)
		// a.jsonl sorts before b.jsonl, so it arrives below the watermark
		// the first epoch left.
		put(t, bucket, "a.jsonl", `{"id":1}`)
		second, batch := epoch(t, src, first)
		if batch.Rows.Len() == 0 {
			t.Skip("this backend did not pick the late file up; the engine tests cover the rest")
		}
		got := keysOf(t, src, first, second)
		if !slices.Contains(got, "a.jsonl") {
			t.Errorf("the epoch read the late file but named %v", got)
		}
		if slices.Contains(got, "b.jsonl") {
			t.Errorf("the epoch named %v, which repeats a file the epoch before it read", got)
		}
	})
}

// Every file carries what an audit needs to identify it later.
func TestInputsCarryTheFileDetails(t *testing.T) {
	backends(t, func(t *testing.T, url string, bucket storage.Bucket) {
		put(t, bucket, "day1.jsonl", `{"id":1}`)
		src := files.Rows("orders", url, files.JSON)
		at, _ := epoch(t, src, nil)
		found, err := src.Inputs(t.Context(), nil, at)
		if err != nil {
			t.Fatal(err)
		}
		if len(found) != 1 {
			t.Fatalf("named %d files, want 1", len(found))
		}
		if found[0].Size == 0 {
			t.Errorf("file %s has no size", found[0].Key)
		}
		if found[0].ModTime.IsZero() {
			t.Errorf("file %s has no modification time", found[0].Key)
		}
	})
}

// SortFiles puts files in key order and drops a repeated key, so a version
// that two epochs contributed to names each file once.
func TestSortFilesDeduplicates(t *testing.T) {
	got := lineage.SortFiles([]lineage.File{
		{Key: "b.jsonl", Size: 2}, {Key: "a.jsonl", Size: 1}, {Key: "b.jsonl", Size: 2},
	})
	if len(got) != 2 || got[0].Key != "a.jsonl" || got[1].Key != "b.jsonl" {
		t.Errorf("SortFiles = %v, want a.jsonl then b.jsonl once each", got)
	}
}
