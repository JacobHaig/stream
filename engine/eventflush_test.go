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

func (b *flakyPut) Put(ctx context.Context, key string, r io.Reader) error {
	if b.left > 0 {
		b.left--
		return errors.New("storage is having a moment")
	}
	return b.Bucket.Put(ctx, key, r)
}

// TestEventFlushKeepsWhatAWriteLost: the event log is the record of what
// a run did, and a flush used to drop its whole batch when the write
// failed. One unlucky Put and the epochs it covered were gone from the
// log for good, with nothing to say they had ever happened.
func TestEventFlushKeepsWhatAWriteLost(t *testing.T) {
	ctx := t.Context()
	b, err := storage.Open(ctx, memURL("ev"))
	if err != nil {
		t.Fatal(err)
	}
	fb := &flakyPut{Bucket: b, left: 1}
	l := &eventLog{pipeline: "p", log: slog.New(slog.DiscardHandler), run: "run", bucket: fb}

	l.emit(Event{Type: EventRunStarted, Message: "first"})
	l.flush(ctx) // the write fails
	l.emit(Event{Type: EventRunCompleted, Message: "second"})
	l.flush(ctx) // the write works

	var got []string
	for info, err := range fb.List(ctx, eventsDir) {
		if err != nil {
			t.Fatal(err)
		}
		rc, err := fb.Open(ctx, info.Key)
		if err != nil {
			t.Fatal(err)
		}
		data, err := io.ReadAll(rc)
		rc.Close()
		if err != nil {
			t.Fatal(err)
		}
		for line := range strings.Lines(string(data)) {
			if strings.TrimSpace(line) == "" {
				continue
			}
			var ev Event
			if err := json.Unmarshal([]byte(line), &ev); err != nil {
				t.Fatalf("event log line %q: %v", line, err)
			}
			got = append(got, ev.Message)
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
	b, err := storage.Open(ctx, memURL("ev"))
	if err != nil {
		t.Fatal(err)
	}
	fb := &flakyPut{Bucket: b, left: 1 << 30}
	l := &eventLog{pipeline: "p", log: slog.New(slog.DiscardHandler), run: "run", bucket: fb}
	for i := range maxPendingEvents + 100 {
		l.emit(Event{Type: EventEpochCommitted, Epoch: uint64(i)})
	}
	for range 3 {
		l.flush(ctx) // every write fails
		if len(l.buf) > maxPendingEvents {
			t.Fatalf("buffered events = %d, want at most %d", len(l.buf), maxPendingEvents)
		}
	}
	// What it keeps is the newest, not the oldest.
	if l.buf[len(l.buf)-1].Epoch != maxPendingEvents+99 {
		t.Fatalf("last buffered epoch = %d, want %d", l.buf[len(l.buf)-1].Epoch, maxPendingEvents+99)
	}
}
