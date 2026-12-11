// Command managedtable measures what maintenance does to a table that was
// written one small commit at a time.
//
// Each run builds a fresh table at a local path with -commits commits of
// -rows rows each, measures it, runs table.Maintain until nothing is left
// to do, and measures it again. It reports, for the state before and the
// state after:
//
//   - bytes on disk: every object under the table location, log included;
//   - data files: the files under data/, live or not;
//   - snapshot read: how long table.SnapshotBatch takes;
//   - table open: how long it takes a writer that has not committed yet
//     to open the table and read its last epoch. That walk reads the log
//     backwards to the latest checkpoint, so it is the cost that the log
//     length sets: what a new or long-idle pipeline pays when it starts.
//     A writer whose own commit is the latest version finds it in one
//     read however long the log is, so it is not what this measures.
//
// Each timed operation runs -repeats times and the median is reported, so
// the first touch of a file does not stand for the rest. Both reads of a
// run are warm: the files were just written, so the page cache holds
// them. What limits the two times is the number of objects a reader has
// to open: one open per live data file for a snapshot, one per log entry
// back to the latest checkpoint for an open. The figures are therefore
// the work the format makes a reader do, not the cost of reaching cold
// storage, and the difference between before and after is the work
// maintenance removed. On a machine whose file system charges a lot for
// an open (an antivirus scanner on each one, for example) both sides rise
// together and the ratio is what carries over.
//
// Timing runs need a quiet machine. Take the shared benchmark lock first.
//
//	go run ./bench/cmd/managedtable -runs 5 -commits 1000
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"time"

	"github.com/uhstray-io/stream/storage"
	"github.com/uhstray-io/stream/table"
	"github.com/uhstray-io/stream/zset"
)

// record is the row type of the table: a small JSON object, the shape a
// pipeline that appends a few rows an epoch writes.
type record struct {
	Key   int64  `json:"key"`
	Name  string `json:"name"`
	Value int64  `json:"value"`
}

// measurement is one state of a table.
type measurement struct {
	Bytes     int64         `json:"bytes"`
	DataFiles int           `json:"data_files"`
	LiveFiles int           `json:"live_files"`
	LogFiles  int           `json:"log_files"`
	Snapshot  time.Duration `json:"snapshot"`
	Open      time.Duration `json:"open"`
	Rows      int           `json:"rows"`
}

func main() {
	runs := flag.Int("runs", 5, "how many tables to build and measure")
	commits := flag.Int("commits", 1000, "commits per table")
	rowsPerCommit := flag.Int("rows", 5, "rows per commit")
	repeats := flag.Int("repeats", 5, "how often each timed operation runs; the median is reported")
	keep := flag.String("dir", "", "where to build the tables (default: a temporary folder, deleted after)")
	asJSON := flag.Bool("json", false, "print the raw measurements as JSON")
	flag.Parse()

	root := *keep
	if root == "" {
		made, err := os.MkdirTemp("", "managedtable")
		if err != nil {
			fail(err)
		}
		root = made
		defer os.RemoveAll(root)
	}

	var before, after []measurement
	for run := range *runs {
		location := filepath.Join(root, fmt.Sprintf("run%d", run))
		one, two, err := measureRun(location, *commits, *rowsPerCommit, *repeats)
		if err != nil {
			fail(err)
		}
		before = append(before, one)
		after = append(after, two)
		fmt.Fprintf(os.Stderr, "run %d of %d done\n", run+1, *runs)
	}
	if *asJSON {
		encoder := json.NewEncoder(os.Stdout)
		encoder.SetIndent("", "  ")
		if err := encoder.Encode(map[string][]measurement{"before": before, "after": after}); err != nil {
			fail(err)
		}
		return
	}
	report(*runs, *commits, *rowsPerCommit, before, after)
}

// measureRun builds one table, measures it, maintains it and measures it
// again.
func measureRun(location string, commits, rowsPerCommit, repeats int) (before, after measurement, err error) {
	ctx := context.Background()
	writer, err := table.OpenWriter(ctx, location, table.WriterID{Pipeline: "bench", Table: "events"})
	if err != nil {
		return before, after, err
	}
	for commit := range commits {
		batch := make(zset.Batch[record], 0, rowsPerCommit)
		for index := range rowsPerCommit {
			key := int64(commit*rowsPerCommit + index)
			batch = append(batch, zset.Change[record]{
				Row:    record{Key: key, Name: fmt.Sprintf("name-%d", key), Value: key * 3},
				Weight: 1,
			})
		}
		if _, _, err := writer.Commit(ctx, uint64(commit+1), rowsOf(batch)); err != nil {
			return before, after, err
		}
	}
	if before, err = measure(ctx, location, repeats); err != nil {
		return before, after, err
	}

	// Maintenance until nothing is left to do. A log cleanup only reaches
	// the versions that were already outside the window when it started,
	// so the checkpoint one pass writes is what the next pass cleans up
	// to; two passes settle a table built in one go.
	policy := table.Policy{
		Enabled:                   true,
		TargetFileSize:            table.DefaultTargetFileSize,
		MinSmallFiles:             16,
		MinSmallFileRatio:         0.5,
		MaxEntriesSinceCheckpoint: 100,
		MaxLogEntries:             100,
		MinDeadByteRatio:          0.33,
		Retention:                 0,
		ShortRetentionAllowed:     true,
	}
	for pass := range 4 {
		result, err := table.Maintain(ctx, location, policy)
		if err != nil {
			return before, after, err
		}
		if len(result.Actions) == 0 && pass > 0 {
			break
		}
	}
	after, err = measure(ctx, location, repeats)
	return before, after, err
}

// rowsOf turns a batch into the sequence Writer.Commit takes.
func rowsOf(batch zset.Batch[record]) func(func(any, int64) bool) {
	return func(yield func(any, int64) bool) {
		for _, change := range batch {
			if !yield(change.Row, change.Weight) {
				return
			}
		}
	}
}

// measure reads one state of a table.
func measure(ctx context.Context, location string, repeats int) (measurement, error) {
	var out measurement
	bucket, err := storage.Open(ctx, location)
	if err != nil {
		return out, err
	}
	for info, err := range bucket.List(ctx, "") {
		if err != nil {
			return out, err
		}
		out.Bytes += info.Size
		switch {
		case hasPrefix(info.Key, "data/"):
			out.DataFiles++
		case hasPrefix(info.Key, "_log/") && hasSuffix(info.Key, ".json"):
			out.LogFiles++
		}
	}
	stats, err := table.Measure(ctx, location, table.DefaultTargetFileSize)
	if err != nil {
		return out, err
	}
	out.LiveFiles = stats.LiveFiles

	out.Snapshot, err = repeat(repeats, func() error {
		rows, err := table.SnapshotBatch[record](ctx, location)
		out.Rows = len(rows)
		return err
	})
	if err != nil {
		return out, err
	}
	out.Open, err = repeat(repeats, func() error {
		writer, err := table.OpenWriter(ctx, location, table.WriterID{Pipeline: "newcomer", Table: "events"})
		if err != nil {
			return err
		}
		_, _, err = writer.LastEpoch(ctx)
		return err
	})
	return out, err
}

// repeat times one operation times times and returns the median. The
// first call is included: it is one sample of the same work, and the
// files were written moments before, so nothing is colder than the rest.
func repeat(times int, operation func() error) (time.Duration, error) {
	samples := make([]float64, 0, times)
	for range max(times, 1) {
		started := time.Now()
		if err := operation(); err != nil {
			return 0, err
		}
		samples = append(samples, float64(time.Since(started)))
	}
	return time.Duration(median(samples)), nil
}

func hasSuffix(key, suffix string) bool {
	return len(key) >= len(suffix) && key[len(key)-len(suffix):] == suffix
}

func hasPrefix(key, prefix string) bool {
	return len(key) >= len(prefix) && key[:len(prefix)] == prefix
}

// report prints the median and range of each figure.
func report(runs, commits, rowsPerCommit int, before, after []measurement) {
	fmt.Printf("managed tables: %d runs of %d commits of %d rows (%d rows a table)\n\n",
		runs, commits, rowsPerCommit, commits*rowsPerCommit)
	fmt.Printf("%-16s %26s %26s %10s\n", "", "before", "after", "change")
	line := func(name string, pick func(measurement) float64, unit string) {
		beforeValues := collect(before, pick)
		afterValues := collect(after, pick)
		beforeMedian, afterMedian := median(beforeValues), median(afterValues)
		change := "-"
		if afterMedian > 0 {
			change = fmt.Sprintf("%.1fx", beforeMedian/afterMedian)
		}
		fmt.Printf("%-16s %26s %26s %10s\n", name,
			summary(beforeValues, unit), summary(afterValues, unit), change)
	}
	line("bytes on disk", func(one measurement) float64 { return float64(one.Bytes) }, "B")
	line("data files", func(one measurement) float64 { return float64(one.DataFiles) }, "")
	line("live files", func(one measurement) float64 { return float64(one.LiveFiles) }, "")
	line("log entries", func(one measurement) float64 { return float64(one.LogFiles) }, "")
	line("snapshot read", func(one measurement) float64 { return one.Snapshot.Seconds() * 1e6 }, "us")
	line("table open", func(one measurement) float64 { return one.Open.Seconds() * 1e6 }, "us")
	fmt.Print("\n\"table open\" is a writer that has not committed yet: its walk reads\n" +
		"the log backwards to the latest checkpoint.\n")
	fmt.Printf("\nrows read: before %d, after %d (the contents must be the same)\n",
		before[0].Rows, after[0].Rows)
}

func collect(all []measurement, pick func(measurement) float64) []float64 {
	out := make([]float64, 0, len(all))
	for _, one := range all {
		out = append(out, pick(one))
	}
	return out
}

func median(values []float64) float64 {
	sorted := slices.Clone(values)
	slices.Sort(sorted)
	middle := len(sorted) / 2
	if len(sorted)%2 == 1 {
		return sorted[middle]
	}
	return (sorted[middle-1] + sorted[middle]) / 2
}

func summary(values []float64, unit string) string {
	sorted := slices.Clone(values)
	slices.Sort(sorted)
	if unit == "us" {
		return fmt.Sprintf("%.0f%s [%.0f..%.0f]", median(sorted), unit, sorted[0], sorted[len(sorted)-1])
	}
	return fmt.Sprintf("%.0f%s [%.0f..%.0f]", median(sorted), unit, sorted[0], sorted[len(sorted)-1])
}

func fail(err error) {
	fmt.Fprintln(os.Stderr, "managedtable:", err)
	os.Exit(1)
}
