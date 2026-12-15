package files_test

import (
	"strings"
	"testing"
	"time"

	"github.com/uhstray-io/stream/format"
	"github.com/uhstray-io/stream/source/files"
	"github.com/uhstray-io/stream/storage"
	"github.com/uhstray-io/stream/typed"
	"github.com/uhstray-io/stream/zset"
)

// row1, row12 and row123 are one file at three lengths: the writer appends
// to it under its final name instead of renaming a finished file in.
const (
	row1   = `{"id":1,"amount":10}` + "\n"
	row12  = row1 + `{"id":2,"amount":20}` + "\n"
	row123 = row12 + `{"id":3,"amount":30}` + "\n"
)

// TestGrownFileIsNeverSilentlyForgotten is the 1-of-3 repro. An epoch read
// one row of a file that was still being written and recorded the file as
// done; the two rows appended after that were never read and nothing said
// so. Whatever the trigger, that must not happen: either the rest is read,
// or the source fails.
func TestGrownFileIsNeverSilentlyForgotten(t *testing.T) {
	backends(t, func(t *testing.T, url string, store storage.Bucket) {
		put(t, store, "a.jsonl", row1)
		src := files.Source[order]("orders", url, format.JSONLines[order]())

		off1 := latest(t, src, nil)
		if got := read(t, src, nil, off1); len(got) != 1 {
			t.Fatalf("first epoch read %v, want the one row written so far", got)
		}

		// The writer appends the other two rows after the epoch committed.
		put(t, store, "a.jsonl", row123)

		offset, err := src.Latest(t.Context(), off1)
		if err != nil {
			if !strings.Contains(err.Error(), "a.jsonl changed") {
				t.Fatalf("Latest after the append = %v, want a changed-file error", err)
			}
			return // loud: the rows are not lost quietly
		}
		rest := read(t, src, off1, offset)
		if len(rest) != 2 {
			t.Fatalf("the 2 appended rows were neither read (got %v) nor reported as an error: they are lost", rest)
		}
	})
}

// TestSettleForReadsAnAppendedFileWhole: with a settle window the same
// writer works. The file is left alone while it is still being written, so
// it is read once, whole, with no error at all.
func TestSettleForReadsAnAppendedFileWhole(t *testing.T) {
	backends(t, func(t *testing.T, url string, store storage.Bucket) {
		// The window has to clear the backend's timestamp granularity: S3
		// reports whole seconds, so a file can look a second older than it
		// is (see SettleFor).
		const settle = 2 * time.Second
		src := files.Source[order]("orders", url, format.JSONLines[order](), files.SettleFor(settle))

		put(t, store, "a.jsonl", row1)
		if offset := latest(t, src, nil); len(offset) != 0 {
			t.Fatalf("Latest inside the settle window = %s, want no file yet", offset)
		}
		put(t, store, "a.jsonl", row12)
		put(t, store, "a.jsonl", row123)

		// The file stops changing, so the next listing after the window
		// takes it whole.
		var got zset.Batch[order]
		deadline := time.Now().Add(20 * time.Second)
		for {
			offset := latest(t, src, nil)
			if len(offset) != 0 {
				got = read(t, src, nil, offset)
				break
			}
			if time.Now().After(deadline) {
				t.Fatal("the file was never picked up after it stopped changing")
			}
			time.Sleep(settle / 4)
		}
		if len(got) != 3 {
			t.Fatalf("read %v, want all 3 rows in one epoch", got)
		}
	})
}

// TestTruncatedOrReplacedFileIsLoud: shrinking a processed file, or
// replacing its content, must be an error on the next listing. Silently
// going on would hide rows that were counted and rows that never will be.
func TestTruncatedOrReplacedFileIsLoud(t *testing.T) {
	for _, testCase := range []struct{ name, after string }{
		{"truncated", row1},
		{"replaced", `{"id":9,"amount":90}` + "\n" + `{"id":8,"amount":80}` + "\n" + `{"id":7,"amount":70}` + "\n"},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			backends(t, func(t *testing.T, url string, store storage.Bucket) {
				put(t, store, "a.jsonl", row123)
				src := files.Source[order]("orders", url, format.JSONLines[order]())
				offset := latest(t, src, nil)
				if got := read(t, src, nil, offset); len(got) != 3 {
					t.Fatalf("first epoch read %v, want 3 rows", got)
				}
				put(t, store, "a.jsonl", testCase.after)
				if _, err := src.Latest(t.Context(), offset); err == nil || !strings.Contains(err.Error(), "a.jsonl changed") {
					t.Fatalf("Latest after the file was %s = %v, want a changed-file error", testCase.name, err)
				}
				if _, _, _, err := src.(describer).Backlog(t.Context(), offset); err == nil {
					t.Fatalf("Backlog after the file was %s = nil, want an error", testCase.name)
				}
			})
		})
	}
}

// TestReplayAfterACrashBetweenReadAndCommit: the engine replays an epoch
// with the offsets it logged, so a crash after the rows were read but
// before the commit must read exactly the same rows again. A new source
// stands for the restarted process.
func TestReplayAfterACrashBetweenReadAndCommit(t *testing.T) {
	backends(t, func(t *testing.T, url string, store storage.Bucket) {
		put(t, store, "a.jsonl", row123)
		open := func() typed.Source[order] { return files.Source[order]("orders", url, format.JSONLines[order]()) }

		before := open()
		offset := latest(t, before, nil)
		first := read(t, before, nil, offset)
		if len(first) != 3 {
			t.Fatalf("read %v, want 3 rows", first)
		}
		// Crash here: nothing was committed, so the restarted process
		// still has the empty offset and the logged target offset.
		after := open()
		again := read(t, after, nil, offset)
		if len(again) != len(first) {
			t.Fatalf("replay read %v, want the same %v", again, first)
		}
		// Replanning from the empty offset finds the same file, so the
		// rows are read once, not twice.
		if replanned := latest(t, after, nil); string(replanned) != string(offset) {
			t.Fatalf("replanned offset %s, want %s", replanned, offset)
		}
		// If the file grew while the process was down, the replay is loud
		// rather than short.
		put(t, store, "a.jsonl", row123+`{"id":4,"amount":40}`+"\n")
		if _, err := after.Read(t.Context(), nil, offset); err == nil || !strings.Contains(err.Error(), "changed") {
			t.Fatalf("replay of a grown file = %v, want a changed-file error", err)
		}
	})
}
