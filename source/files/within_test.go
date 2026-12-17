package files_test

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/source/files"
)

// fileIDs reads the epochs of src until nothing is new, the first smaller of
// them under a throttle of one file, and returns the ids of each epoch.
func fileIDs(ctx context.Context, t *testing.T, src *files.RowsSource, smaller int) []string {
	t.Helper()
	var epochs []string
	var from []byte
	for {
		latest := src.Latest
		if len(epochs) < smaller {
			latest = func(ctx context.Context, from []byte) ([]byte, error) { return src.LatestWithin(ctx, from, 1) }
		}
		upto, err := latest(ctx, from)
		if err != nil {
			t.Fatal(err)
		}
		if string(upto) == string(from) {
			return epochs
		}
		batch, err := src.Read(ctx, from, upto)
		if err != nil {
			t.Fatal(err)
		}
		var ids []string
		for _, change := range batch.Rows {
			ids = append(ids, change.Row.Get(0).String())
		}
		epochs = append(epochs, strings.Join(ids, " "))
		from = upto
	}
}

// TestLatestWithinTakesOneFile: a throttled epoch takes the next file in key
// order, and the first epoch without the throttle takes the files that are
// left, up to the source's own limit. The epoch decoded ahead of time under
// one limit must not be used for an epoch under the other.
func TestLatestWithinTakesOneFile(t *testing.T) {
	dir, bucket := localBucket(t)
	for file := range 6 {
		put(t, bucket, fmt.Sprintf("day%d.jsonl", file), fmt.Sprintf("{\"id\":%d}\n", file))
	}
	for _, test := range []struct {
		name    string
		smaller int
		opts    []files.Option
		want    string
	}{
		{"never throttled", 0, nil, "0 1 2 3 4 5"},
		{"throttled twice", 2, nil, "0|1|2 3 4 5"},
		{"throttled, then the source's own limit", 2, []files.Option{files.MaxFilesPerEpoch(3)}, "0|1|2 3 4|5"},
		{"always throttled", 9, nil, "0|1|2|3|4|5"},
	} {
		t.Run(test.name, func(t *testing.T) {
			src := files.Rows("raw", dir, files.JSON, test.opts...)
			if got := strings.Join(fileIDs(t.Context(), t, src, test.smaller), "|"); got != test.want {
				t.Errorf("the epochs read %q, want %q", got, test.want)
			}
		})
	}
}

// TestThrottleLeavesTheInitialLoadWhole: a schema that may grow only during
// the initial load takes the columns of every file that waits at the start,
// so a throttle must not leave some of them for later.
func TestThrottleLeavesTheInitialLoadWhole(t *testing.T) {
	dir, bucket := localBucket(t)
	put(t, bucket, "day1.jsonl", "{\"id\":1}\n")
	put(t, bucket, "day2.jsonl", "{\"id\":2,\"page\":\"home\"}\n")
	src := files.Rows("raw", dir, files.JSON, files.SampleFiles(1), files.Evolve(row.AddNewColumns, files.GrowSchemaOnce))
	if got := strings.Join(fileIDs(t.Context(), t, src, 9), "|"); got != "1 2" {
		t.Errorf("the epochs read %q, want both files in the initial load", got)
	}
}
