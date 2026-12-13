package engine

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"

	"github.com/uhstray-io/stream/storage"
)

// maxEventLine is the longest line an event file may hold. One event with
// every node, stage and table of a wide pipeline stays far below it; the
// cap is here so that a corrupt file cannot make a reader allocate without
// end.
const maxEventLine = 64 << 20

// EventPosition says how far a reader has come through a pipeline's event
// log: Key is the event file it last read and Line how many lines of that
// file it took. An event file is written once and never changed, so a key
// the reader has passed has nothing more to give, and the files sort in
// the order they were written.
//
// The zero EventPosition is the start of the log.
type EventPosition struct {
	Key  string `json:"key"`
	Line int    `json:"line"`
}

// EventReader reads a pipeline's event log in order and remembers where it
// stopped, so that the next Read returns only what was written since. It
// is not safe for concurrent use.
type EventReader struct {
	bucket   storage.Bucket
	pipeline string
	log      *slog.Logger
	position EventPosition
	dropped  int64
}

// OpenEventReader opens the event log of a pipeline under the checkpoint
// location given to Checkpoints, positioned at the start of the log. It
// opens the location with the opener of ctx: for an engine with
// WithOpener, pass storage.WithOpener(ctx, opener). A nil logger means
// slog.Default.
func OpenEventReader(ctx context.Context, checkpointsURL, pipeline string, log *slog.Logger) (*EventReader, error) {
	root, err := storage.Open(ctx, checkpointsURL)
	if err != nil {
		return nil, fmt.Errorf("engine: %w", err)
	}
	bucket, err := storage.Sub(root, pipeline)
	if err != nil {
		return nil, fmt.Errorf("engine: %w", err)
	}
	if log == nil {
		log = slog.Default()
	}
	return &EventReader{bucket: bucket, pipeline: pipeline, log: log}, nil
}

// Position returns where the reader stopped.
func (reader *EventReader) Position() EventPosition { return reader.position }

// Seek puts the reader at a position an earlier run reported, so that the
// next Read goes on from there. A zero position reads the whole log again.
func (reader *EventReader) Seek(start EventPosition) { reader.position = start }

// SeekToEnd puts the reader past everything the log holds now, so that the
// next Read returns only what is written after this call.
func (reader *EventReader) SeekToEnd(ctx context.Context) error {
	keys, err := reader.keys(ctx)
	if err != nil {
		return err
	}
	if len(keys) == 0 {
		return nil
	}
	// Line 0 means "this whole file is done": Read takes the keys after
	// it, and takes Key itself only to skip Line lines of it.
	reader.position = EventPosition{Key: keys[len(keys)-1]}
	return nil
}

// Dropped counts the lines the reader could not decode. A crash can leave
// the last line of a file half written; the reader keeps what came before
// it and counts the line here rather than failing, because a log that
// cannot be read at all would take the whole dashboard with it.
func (reader *EventReader) Dropped() int64 { return reader.dropped }

// Read calls visit with every event written since the last Read, oldest
// first, and leaves the reader at the end of what it read. visit gets the
// event and the position it was read at; that position, given to Seek,
// makes the next Read start with the event after it.
//
// A read that fails part way leaves the reader at the last event it
// delivered, so that a later Read tries the rest again.
func (reader *EventReader) Read(ctx context.Context, visit func(Event, EventPosition)) error {
	keys, err := reader.keys(ctx)
	if err != nil {
		return err
	}
	from := reader.position // readFile moves the reader, so hold where it started
	for _, key := range keys {
		skip := 0
		switch {
		case key < from.Key:
			continue
		case key == from.Key:
			if from.Line == 0 {
				continue // the whole file is read
			}
			skip = from.Line
		}
		if err := reader.readFile(ctx, key, skip, visit); err != nil {
			return err
		}
	}
	return nil
}

// keys lists the event files of the pipeline, in the order they were
// written.
func (reader *EventReader) keys(ctx context.Context) ([]string, error) {
	var keys []string
	for info, err := range reader.bucket.List(ctx, eventsDir) {
		if err != nil {
			return nil, fmt.Errorf("engine: list the event log of %s: %w", reader.pipeline, err)
		}
		if strings.HasSuffix(info.Key, ".jsonl") {
			keys = append(keys, info.Key)
		}
	}
	return keys, nil
}

// readFile reads one event file, skipping its first skip lines.
func (reader *EventReader) readFile(ctx context.Context, key string, skip int, visit func(Event, EventPosition)) error {
	content, err := reader.bucket.Open(ctx, key)
	if errors.Is(err, storage.ErrNotExist) {
		// Listed and then deleted: a retention sweep may run while the
		// log is read, and the events are gone either way.
		return nil
	}
	if err != nil {
		return fmt.Errorf("engine: read the event log of %s: %w", reader.pipeline, err)
	}
	defer content.Close()
	lines := bufio.NewScanner(content)
	lines.Buffer(nil, maxEventLine)
	line := 0
	for lines.Scan() {
		line++
		if line <= skip {
			continue
		}
		var event Event
		if err := json.Unmarshal(lines.Bytes(), &event); err != nil {
			reader.dropped++
			reader.log.Warn("engine: unreadable line in the event log",
				"pipeline", reader.pipeline, "key", key, "line", line, "error", err)
			continue
		}
		reader.position = EventPosition{Key: key, Line: line}
		visit(event, reader.position)
	}
	if err := lines.Err(); err != nil {
		return fmt.Errorf("engine: event file %s of %s: %w", key, reader.pipeline, err)
	}
	// The file is read to its end, torn last line included: it will not
	// grow, so nothing is to be gained by coming back to it.
	reader.position = EventPosition{Key: key}
	return nil
}

// ReadEvents reads the event log of a pipeline from the checkpoint location
// given to Checkpoints, oldest first. It opens the location with the opener
// of ctx: for an engine with WithOpener, pass storage.WithOpener(ctx, o).
//
// A line that cannot be decoded, which a crash can leave at the end of a
// file, is skipped with a warning rather than failing the read.
func ReadEvents(ctx context.Context, checkpointsURL, pipeline string) ([]Event, error) {
	reader, err := OpenEventReader(ctx, checkpointsURL, pipeline, nil)
	if err != nil {
		return nil, err
	}
	var events []Event
	if err := reader.Read(ctx, func(event Event, _ EventPosition) { events = append(events, event) }); err != nil {
		return nil, err
	}
	return events, nil
}
