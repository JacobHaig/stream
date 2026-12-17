package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"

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
// The engine later merges event files into larger ones and deletes events
// past their retention (see EventRetention). A position stays good through
// both: it names the file the events were first written to, whether or not
// that file is still there.
//
// The zero EventPosition is the start of the log.
type EventPosition struct {
	Key  string `json:"key"`
	Line int    `json:"line"`
}

// covers reports whether a line is at or before the position. Line 0 is
// the whole of a file.
func (position EventPosition) covers(at EventPosition) bool {
	if at.Key != position.Key {
		return at.Key < position.Key
	}
	return position.Line == 0 || at.Line != 0 && at.Line <= position.Line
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
	// budgets makes Read deliver the events that only the totals of a
	// budget still need (see chunkHeader).
	budgets bool
	// expired is the end of the last update that retention is deleting.
	// What is left of those updates is not delivered.
	expired EventPosition
	listing eventListing // the last one
}

// OpenEventReader opens the event log of a pipeline under the checkpoint
// location given to Checkpoints, positioned at the start of the log. It
// opens the location with the opener of ctx: for an engine with
// Opener, pass storage.WithOpener(ctx, opener). A nil logger means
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
	if err := reader.list(ctx); err != nil {
		return err
	}
	objects := reader.listing.objects
	if len(objects) == 0 {
		return nil
	}
	// Line 0 means "this whole file is done": Read takes what comes after
	// it, and takes Key itself only to skip Line lines of it.
	reader.position = EventPosition{Key: objects[len(objects)-1].last}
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
	var missing map[string]bool
	for {
		if err := reader.list(ctx); err != nil {
			return err
		}
		moved := ""
		for index, object := range reader.listing.objects {
			if missing[object.key] || reader.passed(EventPosition{Key: object.last}) {
				continue
			}
			if index == 0 {
				reader.expired = reader.listing.index.Expired
			}
			object.late = slices.DeleteFunc(slices.Clone(object.late), func(late eventObject) bool { return missing[late.key] })
			err := reader.readObject(ctx, object, visit)
			if gone := (*openError)(nil); errors.As(err, &gone) && errors.Is(err, storage.ErrNotExist) {
				moved = gone.key
				break
			}
			if err != nil {
				return fmt.Errorf("engine: event file %s of %s: %w", object.key, reader.pipeline, err)
			}
		}
		if moved == "" {
			return nil
		}
		// Listed and then deleted: the engine merged it into a segment
		// while the log was read, or its events expired. List again: the
		// index names the segment before the files it replaces are gone. An
		// object a second listing still names and nothing can open is
		// left out, so that the loop ends.
		if missing == nil {
			missing = map[string]bool{}
		}
		missing[moved] = true
	}
}

// list lists the event log of the pipeline.
func (reader *EventReader) list(ctx context.Context) error {
	listing, err := listEventLog(ctx, reader.bucket, reader.listing)
	if err != nil {
		return fmt.Errorf("engine: list the event log of %s: %w", reader.pipeline, err)
	}
	reader.listing = listing
	return nil
}

// passed reports whether the reader has taken the line at a position, or
// with line 0, the whole file.
func (reader *EventReader) passed(at EventPosition) bool { return reader.position.covers(at) }

// readObject reads what the reader has not passed of one object.
func (reader *EventReader) readObject(ctx context.Context, object eventObject, visit func(Event, EventPosition)) error {
	err := scanEventObject(ctx, reader.bucket, object, func(line eventLine) error {
		if reader.passed(line.at) || !reader.budgets && (line.budgetOnly || reader.expired.covers(line.at)) {
			return nil
		}
		var event Event
		if err := json.Unmarshal(line.text, &event); err != nil {
			reader.dropped++
			reader.log.Warn("engine: unreadable line in the event log",
				"pipeline", reader.pipeline, "key", line.at.Key, "line", line.at.Line, "error", err)
			return nil
		}
		reader.position = line.at
		visit(event, line.at)
		return nil
	})
	if err != nil {
		return err
	}
	// The object is read to its end, torn last line included: it will not
	// grow, so nothing is to be gained by coming back to it.
	reader.position = EventPosition{Key: object.last}
	return nil
}

// ReadEvents reads the event log of a pipeline from the checkpoint location
// given to Checkpoints, oldest first. It opens the location with the opener
// of ctx: for an engine with Opener, pass storage.WithOpener(ctx, o).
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
