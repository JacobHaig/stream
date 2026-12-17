package files_test

import (
	"context"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/uhstray-io/stream/format"
	"github.com/uhstray-io/stream/internal/filetiming"
	"github.com/uhstray-io/stream/source/files"
	"github.com/uhstray-io/stream/storage"
	"github.com/uhstray-io/stream/typed"
)

// BenchmarkPlanOneNewFile times planning an epoch of one new file over a
// local folder that already holds a history. It counts entries with the
// same internal meter as the shapes benchmark.
//
//   - days: the history lies in finished day folders, and the file lands in
//     the current one. This is what a seal is for, and "files-listed/op"
//     should not grow with the history.
//   - months: the same, with the days inside month folders.
//   - flat: one folder holds everything. No seal is possible, so this is
//     what a seal costs where it cannot help.
//   - late: each file lands in a finished day, so every seal breaks and
//     every listing is whole. This is the most a seal can cost.
//
// A run longer than 30 seconds holds whole listings of its own, which the
// source makes on a timer.
func BenchmarkPlanOneNewFile(b *testing.B) {
	const perDay = 100
	for _, layout := range []struct {
		name string
		// day names the folder of a day of the history, and the arrivals
		// land in arrivals.
		day      func(day int) string
		arrivals string
	}{
		{"days", func(day int) string { return fmt.Sprintf("day=%04d/", day) }, "day=9999/"},
		{"months", func(day int) string { return fmt.Sprintf("month=%04d/day=%02d/", day/30, day%30) }, "month=9999/day=01/"},
		{"flat", func(int) string { return "" }, ""},
		{"late", func(day int) string { return fmt.Sprintf("day=%04d/", day) }, "day=0000/"},
	} {
		for _, history := range []int{1_000, 10_000} {
			b.Run(fmt.Sprintf("%s/history=%d", layout.name, history), func(b *testing.B) {
				ctx := context.Background()
				root := b.TempDir()
				bucket, err := storage.NewLocal(root)
				if err != nil {
					b.Fatal(err)
				}
				// Files and folders date from the past, or the source would
				// hold the watermark back and take no token for two seconds.
				changed := time.Now().Add(-24 * time.Hour)
				land := func(key string) {
					path := filepath.Join(root, filepath.FromSlash(key))
					if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
						b.Fatal(err)
					}
					if err := os.WriteFile(path, []byte(`{"id":1}`+"\n"), 0o644); err != nil {
						b.Fatal(err)
					}
					changed = changed.Add(time.Millisecond)
					if err := os.Chtimes(path, changed, changed); err != nil {
						b.Fatal(err)
					}
				}
				for index := range history {
					land(fmt.Sprintf("%sold-%06d.jsonl", layout.day(index/perDay), index))
				}
				land(layout.arrivals + "new-000000.jsonl")
				if err := filepath.WalkDir(root, func(path string, dir fs.DirEntry, err error) error {
					if err != nil || !dir.IsDir() {
						return err
					}
					return os.Chtimes(path, changed, changed)
				}); err != nil {
					b.Fatal(err)
				}

				src := files.Source[pieceRow]("landing", root, format.JSONLines[pieceRow](),
					files.Opener(func(context.Context, string) (storage.Bucket, error) { return bucket, nil }))
				src.(interface{ UseCheckpointArea(storage.Bucket) }).UseCheckpointArea(storage.NewMem())
				var offset typed.Offset
				arrived := 0
				plan := func() {
					next, err := src.Latest(ctx, offset)
					if err != nil || string(next) == string(offset) {
						b.Fatalf("planned no epoch: %v", err)
					}
					offset = next
				}
				arrive := func() {
					arrived++
					land(fmt.Sprintf("%snew-%06d.jsonl", layout.arrivals, arrived))
				}
				plan()
				for range 4 { // the watermark passes the history and a seal forms
					arrive()
					plan()
				}

				var timings filetiming.Timings
				filetiming.MeasureInto(&timings)
				defer filetiming.MeasureInto(nil)
				b.ReportAllocs()
				b.ResetTimer()
				for range b.N {
					b.StopTimer()
					arrive()
					b.StartTimer()
					plan()
				}
				b.StopTimer()
				_, _, listed := timings.List()
				b.ReportMetric(float64(listed)/float64(b.N), "files-listed/op")
			})
		}
	}
}
