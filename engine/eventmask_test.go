package engine

import (
	"io"
	"log/slog"
	"strings"
	"testing"

	"github.com/uhstray-io/stream/storage"
)

// TestEventMask checks that Mask reaches every string of an event, at any
// depth, before OnEvent and the event log file see it, and that the
// caller's values and the source offsets stay as they were.
func TestEventMask(t *testing.T) {
	const secret = "hunter22-token"
	mask := func(text string) string { return strings.ReplaceAll(text, secret, "<secret:token>") }
	ctx := t.Context()
	bucket, err := storage.Open(ctx, memURL("mask"))
	if err != nil {
		t.Fatal(err)
	}
	var seen []Event
	events := &eventLog{pipeline: "p", log: slog.New(slog.DiscardHandler), run: "run", bucket: bucket, mask: mask,
		on: func(event Event) { seen = append(seen, event) }}
	tables := []TableEvent{{Name: "t", Gates: []GateEvent{{Name: "g", Detail: "first key " + secret}},
		Expectations: []ExpectationEvent{{Name: "e"}}}}
	offset := []byte(secret)
	original := Event{Type: EventRunFailed, Error: "expectation never failed for 1 row(s), first: {x:5 token:" + secret + "}",
		Message: secret, Reason: "because " + secret, Changes: []string{"added " + secret}, Tables: tables,
		Sources: []SourceEvent{{Name: "s", From: offset}}, Budget: &BudgetEvent{Detail: secret}}
	events.emit(original)
	events.flush(ctx)

	if !strings.Contains(original.Error, secret) || !strings.Contains(tables[0].Gates[0].Detail, secret) {
		t.Fatal("masking changed the caller's event")
	}
	if len(seen) != 1 || strings.Contains(seen[0].Error, secret) || strings.Contains(seen[0].Tables[0].Gates[0].Detail, secret) ||
		strings.Contains(seen[0].Budget.Detail, secret) || string(seen[0].Sources[0].From) != secret {
		t.Fatalf("OnEvent saw %+v", seen)
	}
	for info, err := range bucket.List(ctx, "") {
		if err != nil {
			t.Fatal(err)
		}
		reader, err := bucket.Open(ctx, info.Key)
		if err != nil {
			t.Fatal(err)
		}
		data, err := io.ReadAll(reader)
		reader.Close()
		if err != nil {
			t.Fatal(err)
		}
		if strings.Contains(string(data), secret) {
			t.Errorf("%s holds the secret: %s", info.Key, data)
		}
		if strings.HasPrefix(info.Key, eventsDir) && !strings.Contains(string(data), "secret:token") {
			t.Errorf("%s does not hold the mask: %s", info.Key, data)
		}
	}
}
