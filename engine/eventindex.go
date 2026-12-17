package engine

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/uhstray-io/stream/storage"
)

// The index of the event log
//
// An index says which segments the log is made of. Each step of housekeeping
// writes the next one, events/index-<number>.json, and the one with the
// highest number counts. A segment that it does not name is not part of the
// log, and an event file that it does not name as replaced always is.
//
// An index is created only if its number is free. Two engines that go on from
// the same index, because one of them lost the checkpoints and does not know,
// therefore cannot both succeed: the second one finds the number taken and
// changes nothing. That holds however late a write lands, where the check of
// the hold does not. A segment that lands late was never named. An index that
// lands late finds its number taken, or a higher one in force.
//
// The name of an index sorts after those of the event files. A listing so
// comes to the index last, and the index it shows is not older than the files
// it shows.

const (
	eventIndexPrefix = eventsDir + "index-"
	eventIndexSuffix = ".json"
	// eventIndexVersion is the version of the index format. A reader
	// refuses any other.
	eventIndexVersion = 1
)

// errLogChanged ends a step that another engine got ahead of.
var errLogChanged = errors.New("another engine changed the event log")

// eventIndex is the content of an index.
type eventIndex struct {
	Version  int              `json:"index_version"`
	Segments []indexedSegment `json:"segments"` // oldest first; their ranges do not overlap
	// Replaced holds the keys of objects that are not part of the log any
	// more and are still to be deleted. They are gone before the next index.
	Replaced []string `json:"replaced,omitempty"`
	// Expired is the end of the last update that retention deletes. It
	// deletes a large update in several steps, and a reader leaves out what
	// is still there of it, so that nobody sees half an update.
	Expired EventPosition `json:"expired_to,omitzero"`
}

// indexedSegment is what an index says about a segment (see eventObject).
type indexedSegment struct {
	Key    string          `json:"key"`
	First  string          `json:"first"`
	Last   string          `json:"last"`
	Size   int64           `json:"size"`
	Newest time.Time       `json:"newest"`
	Ends   []EventPosition `json:"update_ends,omitempty"`
}

func eventIndexKey(number uint64) string {
	return fmt.Sprintf("%s%020d%s", eventIndexPrefix, number, eventIndexSuffix)
}

// parseEventIndexKey returns the number of an index, or false for the key of
// something else.
func parseEventIndexKey(key string) (uint64, bool) {
	digits, isIndex := strings.CutPrefix(key, eventIndexPrefix)
	digits, isJSON := strings.CutSuffix(digits, eventIndexSuffix)
	number, err := strconv.ParseUint(digits, 10, 64)
	return number, isIndex && isJSON && err == nil
}

// eventListing is what a listing of the event log found.
type eventListing struct {
	number uint64 // of the index in force, 0 for none
	index  eventIndex
	// objects is the log, in the order it was written.
	objects []eventObject
	// unnamed holds the segments the index does not know, and older the
	// indexes before the one in force.
	unnamed, older []string
	// unseen holds the segments that the index names and the listing did not
	// show. They can be younger than the part of the listing they belong in.
	unseen []string
}

// listEventLog lists the event log. known is the result of an earlier listing:
// an index never changes, so it is not read again.
func listEventLog(ctx context.Context, bucket storage.Bucket, known eventListing) (eventListing, error) {
	for attempt := 0; ; attempt++ {
		listing, err := listEventLogOnce(ctx, bucket, known)
		// An index that went since it was listed has a successor.
		if !errors.Is(err, storage.ErrNotExist) || attempt == 8 {
			return listing, err
		}
	}
}

func listEventLogOnce(ctx context.Context, bucket storage.Bucket, known eventListing) (eventListing, error) {
	var listing eventListing
	var files []eventObject
	var segments, indexes []string
	for info, err := range bucket.List(ctx, eventsDir) {
		if err != nil {
			return listing, err
		}
		if number, isIndex := parseEventIndexKey(info.Key); isIndex {
			indexes = append(indexes, info.Key)
			listing.number = max(listing.number, number)
		} else if strings.HasSuffix(info.Key, eventSegmentSuffix) {
			segments = append(segments, info.Key)
		} else if strings.HasSuffix(info.Key, eventFileSuffix) {
			files = append(files, eventObject{key: info.Key, first: info.Key, last: info.Key, size: info.Size, newest: info.ModTime})
		}
	}
	if listing.number > 0 {
		listing.index = known.index
		if listing.number != known.number {
			index, err := readEventIndex(ctx, bucket, listing.number)
			if err != nil {
				return listing, fmt.Errorf("%s: %w", eventIndexKey(listing.number), err)
			}
			listing.index = index
		}
	}
	replaced := map[string]bool{}
	for _, key := range listing.index.Replaced {
		replaced[key] = true
	}
	named := map[string]bool{}
	for _, segment := range listing.index.Segments {
		named[segment.Key] = true
		listing.objects = append(listing.objects, eventObject{key: segment.Key, first: segment.First, last: segment.Last, segment: true,
			size: segment.Size, newest: segment.Newest, ends: segment.Ends, endsKnown: true})
	}
	for _, file := range files {
		if replaced[file.key] {
			continue
		}
		covering := slices.IndexFunc(listing.objects, func(object eventObject) bool {
			return object.segment && object.first <= file.key && file.key <= object.last
		})
		if covering < 0 {
			listing.objects = append(listing.objects, file)
			continue
		}
		segment := &listing.objects[covering]
		segment.late = append(segment.late, file)
		if file.newest.After(segment.newest) {
			segment.newest = file.newest
		}
	}
	slices.SortStableFunc(listing.objects, func(left, right eventObject) int { return cmp.Compare(left.first, right.first) })
	for key := range named {
		if !slices.Contains(segments, key) {
			listing.unseen = append(listing.unseen, key)
		}
	}
	for _, key := range segments {
		if !named[key] && !replaced[key] {
			listing.unnamed = append(listing.unnamed, key)
		}
	}
	for _, key := range indexes {
		if key != eventIndexKey(listing.number) {
			listing.older = append(listing.older, key)
		}
	}
	return listing, nil
}

func readEventIndex(ctx context.Context, bucket storage.Bucket, number uint64) (eventIndex, error) {
	var index eventIndex
	content, err := bucket.Open(ctx, eventIndexKey(number))
	if err != nil {
		return index, err
	}
	defer content.Close()
	text, err := io.ReadAll(content)
	if err != nil {
		return index, err
	}
	if err := json.Unmarshal(text, &index); err != nil {
		return index, err
	}
	if index.Version != eventIndexVersion {
		return index, fmt.Errorf("the index has format version %d, and this version of stream reads version %d", index.Version, eventIndexVersion)
	}
	return index, nil
}

// newEventIndex returns the index of a log that consists of objects.
func newEventIndex(objects []eventObject, replaced []string, expired EventPosition) eventIndex {
	index := eventIndex{Version: eventIndexVersion, Segments: []indexedSegment{}, Replaced: replaced, Expired: expired}
	for _, object := range objects {
		if object.segment {
			index.Segments = append(index.Segments, indexedSegment{Key: object.key, First: object.first, Last: object.last,
				Size: object.size, Newest: object.newest, Ends: object.ends})
		}
	}
	return index
}
