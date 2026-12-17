package engine

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"time"

	"github.com/uhstray-io/stream/storage"
)

// Event segments
//
// A flush of the event log writes one small file, because an object store
// cannot append. A run of ten thousand epochs so writes ten thousand
// files. The engine copies them, a batch at a time, into segments, and
// deletes the files it copied (see eventHistory). A segment is
//
//	events/<first file>_<last file>_<random id>.segment
//
// and holds the lines of every event file from the first to the last, in
// order, each still known by the file and line it was written at. A reader
// therefore keeps one kind of position, the one it would have had if no
// file had ever moved, and goes on from it whether the events after it are
// in files or in a segment.
//
// The content is JSON Lines. The first line is a segmentHeader. A
// chunkHeader says where the lines after it came from. The extension is
// not .jsonl, so a reader that does not know segments does not take a
// header for an event.
//
// A segment counts only once an index names it (see eventIndex). Its name is
// never used twice, so no write can change one that counts.

const (
	eventFileSuffix    = ".jsonl"
	eventSegmentSuffix = ".segment"
	// segmentVersion is the version of the segment format. A reader
	// refuses any other.
	segmentVersion = 1
	// eventTimeLayout writes the times in the names of event files and
	// segments: UTC, and sorted by time when sorted as text.
	eventTimeLayout = "20060102T150405.000000000Z"
)

// segmentHeader is the first line of a segment.
type segmentHeader struct {
	Version int `json:"segment_version"`
}

// updateEnds holds where the last two updates that ended did so.
type updateEnds []EventPosition

// endMark is in the line of every event that ends an update, and in few
// others. A quote inside a JSON string is escaped, so no text matches it.
var endMark = []byte(`"type":"run_`)

// see takes the next line of the log.
func (ends *updateEnds) see(line eventLine) {
	if line.budgetOnly || !bytes.Contains(line.text, endMark) {
		return
	}
	var event storedEvent
	if json.Unmarshal(line.text, &event) == nil && event.Type.endsUpdate() {
		*ends = append((*ends)[max(0, len(*ends)-1):], line.at)
	}
}

// endsUpdate reports whether an event of this type is the last of its update.
func (kind EventType) endsUpdate() bool {
	return kind == EventRunCompleted || kind == EventRunFailed || kind == EventRunStopped
}

func newEventLines(content io.Reader) *bufio.Scanner {
	lines := bufio.NewScanner(content)
	lines.Buffer(nil, maxEventLine)
	return lines
}

// checkSegmentHeader reads the first line of a segment, and refuses a
// segment of another version.
func checkSegmentHeader(lines *bufio.Scanner) error {
	var header segmentHeader
	if !lines.Scan() {
		return errors.Join(lines.Err(), errors.New("the segment is empty"))
	}
	if err := json.Unmarshal(lines.Bytes(), &header); err != nil {
		return fmt.Errorf("the segment has no header: %w", err)
	}
	if header.Version != segmentVersion {
		return fmt.Errorf("the segment has format version %d, and this version of stream reads version %d",
			header.Version, segmentVersion)
	}
	return nil
}

// chunkHeader comes before a run of lines of one event file.
type chunkHeader struct {
	// File is the key of the event file the lines were written to, and
	// Line the number of the next line in that file. The lines after it
	// count on from there.
	File string `json:"segment_file"`
	Line int    `json:"line"`
	// BudgetOnly is set on events that are past the retention and kept
	// only because the totals of a budget are worked out from them. They
	// belong to updates the log no longer holds, so only a reader of
	// budgets sees them.
	BudgetOnly bool `json:"budget_only,omitempty"`
}

// chunkPrefix starts every chunk header and no event: an event starts with
// its time.
var chunkPrefix = []byte(`{"segment_file":`)

// eventObject is one object of the event log: an event file, or a segment
// that took the place of several.
type eventObject struct {
	key string
	// first and last are the keys of the first and the last event file
	// the object stands for. They are both key for an event file.
	first, last string
	segment     bool
	size        int64
	// newest is not before the time of the newest event in the object.
	newest time.Time
	// ends says where the last updates that ended in the object did so, once
	// endsKnown. A segment has two of them at most.
	ends      updateEnds
	endsKnown bool
	// late holds the event files inside the range of a segment that are not
	// in it. An engine that lost the checkpoints while it was held up can
	// still write its last events, when the engine that took them has
	// merged the files before and after. The lines of late files are read
	// in their place among those of the segment, and go into the next
	// segment that replaces this one.
	late []eventObject
}

// newSegmentKey names a segment that holds the event files from first to last.
func newSegmentKey(first, last string) string {
	stem := func(key string) string {
		return strings.TrimSuffix(strings.TrimPrefix(key, eventsDir), eventFileSuffix)
	}
	return fmt.Sprintf("%s%s_%s_%s%s", eventsDir, stem(first), stem(last), randomID(), eventSegmentSuffix)
}

// eventLine is one line of the event log.
type eventLine struct {
	// at is where the line was first written: the event file and the line
	// in it, from 1.
	at         EventPosition
	budgetOnly bool
	// text is the line without its end. It is only valid during the call
	// it was given to.
	text []byte
}

// scanEventObject calls visit with every line of an object, in order, those
// of its late files included. An error of visit ends the scan and is
// returned as it is.
func scanEventObject(ctx context.Context, bucket storage.Bucket, object eventObject, visit func(eventLine) error) error {
	if len(object.late) == 0 {
		return scanStoredObject(ctx, bucket, object, visit)
	}
	visit = inOrder(visit)
	var late []eventLine // the lines not visited yet
	for _, file := range object.late {
		if err := scanStoredObject(ctx, bucket, file, func(line eventLine) error {
			line.text = bytes.Clone(line.text)
			late = append(late, line)
			return nil
		}); err != nil {
			return err
		}
	}
	err := scanStoredObject(ctx, bucket, object, func(line eventLine) error {
		for len(late) > 0 && late[0].at.Key < line.at.Key {
			if err := visit(late[0]); err != nil {
				return err
			}
			late = late[1:]
		}
		return visit(line)
	})
	for ; err == nil && len(late) > 0; late = late[1:] {
		err = visit(late[0])
	}
	return err
}

// inOrder calls visit only with lines that come after the ones before them.
// An object store can carry out a write it was sent twice after the file was
// merged and deleted. The file then looks late, and its lines are in the
// segment already.
func inOrder(visit func(eventLine) error) func(eventLine) error {
	var last EventPosition
	return func(line eventLine) error {
		if last.Key != "" && last.covers(line.at) {
			return nil
		}
		last = line.at
		return visit(line)
	}
}

// openError says which object of the log could not be opened.
type openError struct {
	key   string
	cause error
}

func (failed *openError) Error() string { return "open " + failed.key + ": " + failed.cause.Error() }
func (failed *openError) Unwrap() error { return failed.cause }

// scanStoredObject is scanEventObject without the late files.
func scanStoredObject(ctx context.Context, bucket storage.Bucket, object eventObject, visit func(eventLine) error) error {
	content, err := bucket.Open(ctx, object.key)
	if err != nil {
		return &openError{key: object.key, cause: err}
	}
	defer content.Close()
	lines := newEventLines(content)
	line := eventLine{at: EventPosition{Key: object.key}}
	if object.segment {
		if err := checkSegmentHeader(lines); err != nil {
			return err
		}
	}
	for lines.Scan() {
		line.text = lines.Bytes()
		if object.segment && bytes.HasPrefix(line.text, chunkPrefix) {
			var chunk chunkHeader
			if err := json.Unmarshal(line.text, &chunk); err != nil {
				return fmt.Errorf("the segment has an unreadable chunk header: %w", err)
			}
			line.at, line.budgetOnly = EventPosition{Key: chunk.File, Line: chunk.Line - 1}, chunk.BudgetOnly
			continue
		}
		line.at.Line++
		if err := visit(line); err != nil {
			return err
		}
	}
	return lines.Err()
}

// segmentWriter builds a segment in memory. A segment is a few megabytes,
// and an object store needs its whole content to send it anyway.
type segmentWriter struct {
	ends    updateEnds
	content bytes.Buffer // the lines after the header
	last    eventLine    // the last line written, without its text
}

// add writes a line, with a chunk header before it unless it follows the
// line before it in the same event file.
func (writer *segmentWriter) add(line eventLine) error {
	follows := EventPosition{Key: writer.last.at.Key, Line: writer.last.at.Line + 1}
	if line.at != follows || line.budgetOnly != writer.last.budgetOnly {
		header, err := json.Marshal(chunkHeader{File: line.at.Key, Line: line.at.Line, BudgetOnly: line.budgetOnly})
		if err != nil {
			return err
		}
		writer.content.Write(header)
		writer.content.WriteByte('\n')
	}
	writer.content.Write(line.text)
	writer.content.WriteByte('\n')
	writer.ends.see(line)
	writer.last = eventLine{at: line.at, budgetOnly: line.budgetOnly}
	return nil
}

// empty reports whether no line was added.
func (writer *segmentWriter) empty() bool { return writer.content.Len() == 0 }

// finish returns the content of the segment.
func (writer *segmentWriter) finish() ([]byte, error) {
	header, err := json.Marshal(segmentHeader{Version: segmentVersion})
	if err != nil {
		return nil, err
	}
	return slices.Concat(header, []byte("\n"), writer.content.Bytes()), nil
}
