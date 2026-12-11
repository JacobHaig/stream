package engine

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"strings"
	"testing"

	"github.com/uhstray-io/stream/storage"
)

// flakyPut is a bucket whose first n Puts fail.
type flakyPut struct {
	storage.Bucket
	left int
}

func (flaky *flakyPut) Put(ctx context.Context, key string, body io.Reader) error {
	if flaky.left > 0 {
		flaky.left--
		return errors.New("storage is having a moment")
	}
	return flaky.Bucket.Put(ctx, key, body)
}

// TestEventFlushKeepsWhatAWriteLost: the event log is the record of what
// a run did, and a flush used to drop its whole batch when the write
// failed. One unlucky Put and the epochs it covered were gone from the
// log for good, with nothing to say they had ever happened.
func TestEventFlushKeepsWhatAWriteLost(t *testing.T) {
	ctx := t.Context()
	bucket, err := storage.Open(ctx, memURL("ev"))
	if err != nil {
		t.Fatal(err)
	}
	flaky := &flakyPut{Bucket: bucket, left: 1}
	eventLog := &eventLog{pipeline: "p", log: slog.New(slog.DiscardHandler), run: "run", bucket: flaky}

	eventLog.emit(Event{Type: EventRunStarted, Message: "first"})
	eventLog.flush(ctx) // the write fails
	eventLog.emit(Event{Type: EventRunCompleted, Message: "second"})
	eventLog.flush(ctx) // the write works

	var got []string
	for info, err := range flaky.List(ctx, eventsDir) {
		if err != nil {
			t.Fatal(err)
		}
		readCloser, err := flaky.Open(ctx, info.Key)
		if err != nil {
			t.Fatal(err)
		}
		data, err := io.ReadAll(readCloser)
		readCloser.Close()
		if err != nil {
			t.Fatal(err)
		}
		for line := range strings.Lines(string(data)) {
			if strings.TrimSpace(line) == "" {
				continue
			}
			var event Event
			if err := json.Unmarshal([]byte(line), &event); err != nil {
				t.Fatalf("event log line %q: %v", line, err)
			}
			got = append(got, event.Message)
		}
	}
	want := []string{"first", "second"}
	if len(got) != len(want) {
		t.Fatalf("events in the log = %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("events in the log = %v, want %v", got, want)
		}
	}
}

// TestEventFlushStopsGrowing: a backend that stays broken must not grow
// the buffer without end.
func TestEventFlushStopsGrowing(t *testing.T) {
	ctx := t.Context()
	bucket, err := storage.Open(ctx, memURL("ev"))
	if err != nil {
		t.Fatal(err)
	}
	flaky := &flakyPut{Bucket: bucket, left: 1 << 30}
	eventLog := &eventLog{pipeline: "p", log: slog.New(slog.DiscardHandler), run: "run", bucket: flaky}
	for i := range maxPendingEvents + 100 {
		eventLog.emit(Event{Type: EventEpochCommitted, Epoch: uint64(i)})
	}
	for range 3 {
		eventLog.flush(ctx) // every write fails
		if len(eventLog.buf) > maxPendingEvents {
			t.Fatalf("buffered events = %d, want at most %d", len(eventLog.buf), maxPendingEvents)
		}
	}
	// What it keeps is the newest, not the oldest.
	if eventLog.buf[len(eventLog.buf)-1].Epoch != maxPendingEvents+99 {
		t.Fatalf("last buffered epoch = %d, want %d", eventLog.buf[len(eventLog.buf)-1].Epoch, maxPendingEvents+99)
	}
}
