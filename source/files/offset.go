package files

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path"
	"slices"
	"strings"
	"time"

	"github.com/uhstray-io/stream/storage"
	"github.com/uhstray-io/stream/typed"
)

// The offset of a files source is a watermark, a summary of what lies at or
// below it, and the exact entries of the files read above it.
//
// The offset it replaced listed every file ever read, so it grew without
// bound and every epoch rewrote the whole list: an update cost time
// proportional to the whole history. This one is the size of one or two
// epochs, whatever the history.
//
// Files are ordered by position: the backend's modification time first,
// then the key. The watermark (Through) is a position, and the invariant is
// that every matching file at or below it has been read. A file written now
// has the modification time of now, so it sorts above the watermark and is
// read -- including one whose key sorts before every file read so far,
// which is why the order is by time and not by key.
//
// What the watermark cannot hold file by file, the summary holds in two
// numbers: how many matching files a listing finds at or below the
// watermark, and the sum of their identity digests. A file added below the
// watermark raises the count. A file changed below the watermark moves the
// sum. Neither can be named -- naming them is the state the watermark
// gives up -- but neither passes unnoticed: the listing fails, as it does
// for a file changed anywhere else. See walk.checkBelow.

// position is where a file sorts for the watermark: the backend's
// modification time, then the key. The zero position is below every real
// file, because no key is empty, so it means "the watermark has not moved".
type position struct {
	ModTime time.Time `json:"mtime,omitzero"`
	Key     string    `json:"key,omitempty"`
}

func positionOf(info storage.ObjectInfo) position {
	return position{ModTime: info.ModTime.UTC(), Key: info.Key}
}

// compare returns a negative number when left sorts below right, zero when
// they are the same position, and a positive number otherwise.
func (left position) compare(right position) int {
	if order := left.ModTime.Compare(right.ModTime); order != 0 {
		return order
	}
	return strings.Compare(left.Key, right.Key)
}

func (left position) atOrBelow(right position) bool { return left.compare(right) <= 0 }

// summary is what the offset keeps about the files at or below the
// watermark: how many a listing finds and the sum of their digests. Both
// are recomputed from every complete listing and compared with what the
// offset recorded (walk.checkBelow).
type summary struct {
	Count  int64  `json:"count"`
	Digest uint64 `json:"digest"`
}

// readState is a files source's offset: what it has read.
type readState struct {
	// Through is the watermark: every matching file at or below it has
	// been read.
	Through position `json:"through,omitzero"`
	// Below summarises the files at or below Through.
	Below summary `json:"below,omitzero"`
	// Read is how many files the source has read in all. It only rises,
	// so a dashboard can subtract two offsets to get a backlog.
	Read int64 `json:"read,omitempty"`
	// Recent holds the files read above the watermark, sorted by key. The
	// files of the epoch that ended at this offset are always among them:
	// the watermark only moves over files an earlier offset already
	// covered, so Read(from, to) can still name the epoch's files.
	Recent []fileEntry `json:"recent,omitempty"`
}

// covers reports whether the state records the file as read.
func (state *readState) covers(entry fileEntry) bool {
	if entry.position().atOrBelow(state.Through) {
		return true
	}
	return contains(state.Recent, entry.Key)
}

// watermarkGuard is how far below the newest modification time a file's own
// must be before the watermark may pass it.
//
// Without it the watermark could reach the moment the last listing ran, and
// a file written in the same tick of the backend's clock, with a key that
// sorts lower, would land below the watermark and never be read. S3 stamps
// whole seconds, so that tick can be a whole second wide. Two seconds of
// room means a file that ties with a swallowed one was already written when
// the listing ran, so the listing saw it, so the watermark stopped below
// it. storage.Revision keeps its own distance from the clock for the same
// reason.
const watermarkGuard = 2 * time.Second

// fileEntry is one file the offset records: its key, and the size and
// version it had when it was read.
type fileEntry struct {
	Key  string `json:"key"`
	Size int64  `json:"size"`
	// ETag is the backend's version tag, empty where it has none.
	ETag string `json:"etag,omitempty"`
	// ModTime is the backend's modification time. It is what the watermark
	// orders by, and it is the version tag of a backend that has no ETag.
	ModTime time.Time `json:"mtime,omitzero"`
}

func entryOf(info storage.ObjectInfo) fileEntry {
	return fileEntry{Key: info.Key, Size: info.Size, ETag: info.ETag, ModTime: info.ModTime.UTC()}
}

func (entry fileEntry) position() position {
	return position{ModTime: entry.ModTime, Key: entry.Key}
}

// sameFile reports whether two records of one file describe the same
// content: the key, the size and the version tag. The version tag is the
// ETag where the backend has one and the modification time where it has
// none, so a backend that restates a modification time it already gave is
// not mistaken for a writer that changed the file.
func sameFile(was, now fileEntry) bool {
	if was.Key != now.Key || was.Size != now.Size || was.ETag != now.ETag {
		return false
	}
	return was.ETag != "" || was.ModTime.Equal(now.ModTime)
}

// The FNV-1a 64-bit constants. The digest goes into stored offsets, so it
// must give the same number in every release: it is spelled out here rather
// than taken from a hash the standard library may tune.
const (
	fnvStart = 14695981039346656037
	fnvPrime = 1099511628211
)

func fnvText(hash uint64, text string) uint64 {
	for i := range len(text) {
		hash = (hash ^ uint64(text[i])) * fnvPrime
	}
	return hash
}

func fnvNumber(hash uint64, number uint64) uint64 {
	for range 8 {
		hash = (hash ^ (number & 0xff)) * fnvPrime
		number >>= 8
	}
	return hash
}

// digestOf is a stable 64-bit summary of one file's identity: its key, its
// size and its version tag. The summary of the files below the watermark
// adds these up, so adding, removing or changing one of them moves the sum.
func digestOf(entry fileEntry) uint64 {
	hash := fnvNumber(fnvText(fnvStart, entry.Key), uint64(entry.Size))
	if entry.ETag != "" {
		return fnvText(hash, entry.ETag)
	}
	return fnvNumber(hash, uint64(entry.ModTime.UnixNano()))
}

// contains reports whether the entries, sorted by key, hold key.
func contains(entries []fileEntry, key string) bool {
	_, found := recorded(entries, key)
	return found
}

// recorded returns what the entries, sorted by key, hold for key.
func recorded(entries []fileEntry, key string) (fileEntry, bool) {
	index, found := indexOf(entries, key)
	if !found {
		return fileEntry{}, false
	}
	return entries[index], true
}

func indexOf(entries []fileEntry, key string) (int, bool) {
	return slices.BinarySearchFunc(entries, key, func(entry fileEntry, target string) int {
		return strings.Compare(entry.Key, target)
	})
}

// tracked is one entry of the offset's recent set while a listing runs:
// what the offset recorded, whether this listing found the file, and where
// it sorts. A file the listing did not find was removed; the watermark may
// still pass it, and it then counts for nothing in the summary.
type tracked struct {
	entry   fileEntry
	seen    bool
	sortsAt position
}

// walk is one pass over a listing, measured against an offset. It says
// which files the epoch may read, and it works out the offset that follows.
type walk struct {
	cfg    config
	state  readState
	errorf func(string, ...any) error
	now    time.Time

	recent []tracked

	belowCount  int64
	belowDigest uint64
	newest      time.Time
	// lowest is the lowest position this listing leaves unread, and held
	// says one of those files is still inside its settle window.
	lowest    position
	hasUnread bool
	held      bool
	// complete says the loop reached the end of the listing. A listing cut
	// short by a per-epoch limit has not seen every file, so it can neither
	// check the summary nor move the watermark.
	complete bool

	// started is the seal this listing began after, if any: the files at
	// or below it are not listed, and what they come to is carried in
	// belowCount and belowDigest (see seal.go).
	started seal
	// The seal this listing is working out. run* follows every matching
	// file that had already been read, and seal* is the run as it stood
	// where the last folder ended, which is the only place a boundary may
	// be.
	sealing    bool
	folder     string
	runKey     string
	runCount   int64
	runDigest  uint64
	sealAt     string
	sealCount  int64
	sealDigest uint64
}

func newWalk(cfg config, state readState, started seal, errorf func(string, ...any) error, now time.Time) *walk {
	scan := &walk{cfg: cfg, state: state, errorf: errorf, now: now,
		recent: make([]tracked, len(state.Recent))}
	for i, entry := range state.Recent {
		scan.recent[i] = tracked{entry: entry, sortsAt: entry.position()}
	}
	// The files the listing skips are below the watermark and were read,
	// so they count towards the summary and towards the run this listing
	// goes on extending.
	scan.started = started
	scan.belowCount, scan.belowDigest = started.count, started.digest
	scan.sealing = true
	scan.sealAt, scan.sealCount, scan.sealDigest = started.after, started.count, started.digest
	scan.runKey, scan.runCount, scan.runDigest = started.after, started.count, started.digest
	return scan
}

// sealKey follows the run of already-read files at the low end of the
// listing, which is what the next listing may start after. read says the
// file is at or below the watermark, and so has been read.
func (scan *walk) sealKey(info storage.ObjectInfo, read bool) {
	if !scan.sealing {
		return
	}
	if folder := topFolder(info.Key); folder != scan.folder {
		// Everything before this folder is a whole number of folders in
		// which every file had been read, so the boundary may go to the
		// last key of the one that just ended.
		scan.folder = folder
		scan.sealAt, scan.sealCount, scan.sealDigest = scan.runKey, scan.runCount, scan.runDigest
	}
	if !read {
		scan.sealing = false
		return
	}
	scan.runKey, scan.runCount = info.Key, scan.runCount+1
	scan.runDigest += digestOf(entryOf(info))
}

// sealOf is the boundary this listing leaves for the next one. A listing
// cut short by a limit seals nothing: it has not seen the whole folder, so
// it cannot say where the run of already-read files ends.
func (scan *walk) sealOf() seal {
	if !scan.complete || scan.sealAt == "" {
		return seal{}
	}
	return seal{after: scan.sealAt, count: scan.sealCount, digest: scan.sealDigest}
}

// consider classifies one listed object. take says it is input this epoch
// may read.
//
// A file the offset records has been read, so its content must not change.
// If it no longer matches, the listing fails: bytes appended to a recorded
// file would never be read, because the source skips a file by key, and
// content that replaced it would make a replay return different rows. The
// per-read check in fetch covers only the window between planning an epoch
// and reading it; this is the same check for the rest of the file's life,
// and it is what keeps the loss from being silent. Below the watermark the
// same check is the summary's, which sees that a file changed but cannot
// say which one.
func (scan *walk) consider(info storage.ObjectInfo) (take bool, err error) {
	if ignored(info.Key) || !scan.cfg.matches(info.Key) {
		return false, nil
	}
	sortsAt := positionOf(info)
	if sortsAt.ModTime.After(scan.newest) {
		scan.newest = sortsAt.ModTime
	}
	read := sortsAt.atOrBelow(scan.state.Through)
	scan.sealKey(info, read)
	if read {
		scan.belowCount++
		scan.belowDigest += digestOf(entryOf(info))
		return false, nil
	}
	if index, found := indexOf(scan.state.Recent, info.Key); found {
		was := scan.state.Recent[index]
		if current := entryOf(info); !sameFile(was, current) {
			return false, changed(scan.errorf, was, current)
		}
		scan.recent[index].seen, scan.recent[index].sortsAt = true, sortsAt
		return false, nil
	}
	if scan.cfg.settle > 0 && scan.now.Sub(info.ModTime) < scan.cfg.settle {
		scan.held = true
		scan.leftUnread(sortsAt)
		return false, nil
	}
	return true, nil
}

// leftUnread records a matching file this listing does not read. The
// watermark must stop below it, or it would be counted as read.
func (scan *walk) leftUnread(sortsAt position) {
	if !scan.hasUnread || sortsAt.compare(scan.lowest) < 0 {
		scan.lowest, scan.hasUnread = sortsAt, true
	}
}

// checkBelow compares what a complete listing found at or below the
// watermark with what the offset recorded.
//
// More files than the offset counted means one was added below the
// watermark: a writer that back-dates a file's modification time, which no
// bounded offset can place file by file. An equal count with a different
// digest means a file below the watermark changed, which is the same error
// as a file changed anywhere else. Fewer files means some were removed
// after they were read, which is allowed and leaves nothing to check: the
// offset takes the new count and digest.
func (scan *walk) checkBelow() error {
	if !scan.complete {
		return nil
	}
	switch {
	case scan.belowCount > scan.state.Below.Count:
		return scan.errorf("%d files lie at or below the read watermark (%s, %s), but %d were read: a file was added below it, which happens when a writer gives a new file an old modification time. Files must appear with a current modification time; rebuild the pipeline from the start of its sources (engine.FullRefresh) to take this one in",
			scan.belowCount, scan.state.Through.ModTime.Format(time.RFC3339Nano), scan.state.Through.Key, scan.state.Below.Count)
	case scan.belowCount == scan.state.Below.Count && scan.belowDigest != scan.state.Below.Digest:
		return scan.errorf("a file at or below the read watermark (%s, %s) changed after it was read: files must be immutable once visible. Rebuild the pipeline from the start of its sources (engine.FullRefresh) once the file is right",
			scan.state.Through.ModTime.Format(time.RFC3339Nano), scan.state.Through.Key)
	}
	return nil
}

// next returns the offset that follows this listing, with added read. The
// watermark moves over the files the offset at the start of the epoch
// already covered, never over added: Read(from, to) names an epoch's files
// from to, so they have to stay named there until a later offset covers
// them.
func (scan *walk) next(added []fileEntry) readState {
	after := readState{Through: scan.state.Through, Read: scan.state.Read + int64(len(added))}
	if !scan.complete {
		after.Below = scan.state.Below
		after.Recent = merge(scan.state.Recent, added)
		return after
	}
	after.Below = summary{Count: scan.belowCount, Digest: scan.belowDigest}
	order := make([]int, len(scan.recent))
	for i := range order {
		order[i] = i
	}
	slices.SortFunc(order, func(left, right int) int {
		return scan.recent[left].sortsAt.compare(scan.recent[right].sortsAt)
	})
	swallowed := 0
	for _, index := range order {
		entry := scan.recent[index]
		if !scan.canSwallow(entry.sortsAt) {
			break
		}
		after.Through = entry.sortsAt
		if entry.seen {
			after.Below.Count++
			after.Below.Digest += digestOf(entry.entry)
		}
		swallowed++
	}
	kept := make([]fileEntry, 0, len(scan.recent)-swallowed+len(added))
	for _, index := range order[swallowed:] {
		kept = append(kept, scan.recent[index].entry)
	}
	after.Recent = merge(kept, added)
	return after
}

// canSwallow reports whether the watermark may move to sortsAt: the file
// must be older than the guard allows, and it must sort below every file
// this listing left unread.
func (scan *walk) canSwallow(sortsAt position) bool {
	cutoff := scan.now
	if scan.newest.After(cutoff) {
		cutoff = scan.newest
	}
	if sortsAt.ModTime.After(cutoff.Add(-watermarkGuard)) {
		return false
	}
	return !scan.hasUnread || sortsAt.compare(scan.lowest) < 0
}

// merge returns the entries of both, sorted by key.
func merge(kept, added []fileEntry) []fileEntry {
	timings, started := measuring()
	all := append(slices.Clone(kept), added...)
	slices.SortFunc(all, func(left, right fileEntry) int { return strings.Compare(left.Key, right.Key) })
	timings.addOffset(started, 0) // no JSON here: the bytes are counted where it is encoded
	return all
}

// epochFiles returns the files the epoch (from, upto] reads: those upto
// records and from does not, in key order. named is false when upto records
// files below its watermark that from does not cover, which the entries
// alone cannot name: replayFiles lists the folder for those.
//
// It fails when from is not a prefix of upto, which would make the epoch
// meaningless.
func epochFiles(from, upto readState, errorf func(string, ...any) error) (files []fileEntry, named bool, err error) {
	notASubset := func() error { return errorf("read range: the from offset is not a subset of the to offset") }
	if from.Through.compare(upto.Through) > 0 || from.Read > upto.Read {
		return nil, false, notASubset()
	}
	for _, entry := range from.Recent {
		if !upto.covers(entry) {
			return nil, false, notASubset()
		}
	}
	var out []fileEntry
	for _, entry := range upto.Recent {
		if !from.covers(entry) {
			out = append(out, entry)
		}
	}
	// Read counts every file the source ever read, so the difference is
	// exactly how many this epoch reads. The entries name them all when an
	// epoch follows the one before it, because the watermark only moves
	// over files an earlier offset already covered.
	return out, int64(len(out)) == upto.Read-from.Read, nil
}

// replayFiles returns the same files as epochFiles by listing the folder:
// every matching file that upto records as read and from does not. It is the
// path a recompute takes, replaying a source's whole history from the empty
// offset, because the watermark does not name the files below it -- that
// they were read is what the watermark says.
//
// The listing must still hold what the offset recorded below the watermark.
// A file missing there means the history cannot be replayed, which the
// engine reports as such; a file added or changed there is the same error
// as anywhere else.
func replayFiles(ctx context.Context, bucket storage.Bucket, cfg config, from, upto readState, errorf func(string, ...any) error) ([]fileEntry, error) {
	if cfg.glob != "" {
		if _, err := path.Match(cfg.glob, ""); err != nil {
			return nil, errorf("glob %q: %w", cfg.glob, err)
		}
	}
	timings, started := measuring()
	var seen, count int64
	var digest uint64
	var out []fileEntry
	for info, err := range bucket.List(ctx, "") {
		if err != nil {
			timings.addList(started, seen)
			return nil, errorf("list: %w", err)
		}
		seen++
		if ignored(info.Key) || !cfg.matches(info.Key) {
			continue
		}
		entry := entryOf(info)
		if !entry.position().atOrBelow(upto.Through) {
			continue // above the watermark: the offset names these itself
		}
		count++
		digest += digestOf(entry)
		if !from.covers(entry) {
			out = append(out, entry)
		}
	}
	timings.addList(started, seen)
	switch {
	case count < upto.Below.Count:
		return nil, errorf("%d of the %d files at or below the read watermark are gone: %w",
			upto.Below.Count-count, upto.Below.Count, storage.ErrNotExist)
	case count > upto.Below.Count:
		return nil, errorf("%d files lie at or below the read watermark, but the offset recorded %d: a file was added below it", count, upto.Below.Count)
	case digest != upto.Below.Digest:
		return nil, errorf("a file at or below the read watermark changed after it was read: files must be immutable once visible")
	}
	for _, entry := range upto.Recent {
		if !from.covers(entry) {
			out = append(out, entry)
		}
	}
	slices.SortFunc(out, func(left, right fileEntry) int { return strings.Compare(left.Key, right.Key) })
	if want := upto.Read - from.Read; int64(len(out)) != want {
		return nil, errorf("replay of the read range found %d files, but the offsets say %d", len(out), want)
	}
	return out, nil
}

// offsetDoc is the JSON of an offset. "files" is the format of releases
// before the watermark: every file ever read, sorted by key. It is read and
// converted, never written (see offsetDoc.state).
type offsetDoc struct {
	Through position    `json:"through,omitzero"`
	Below   summary     `json:"below,omitzero"`
	Read    int64       `json:"read,omitempty"`
	Recent  []fileEntry `json:"recent,omitempty"`
	Files   []fileEntry `json:"files,omitempty"`
}

func docOf(state readState) offsetDoc {
	return offsetDoc{Through: state.Through, Below: state.Below, Read: state.Read, Recent: state.Recent}
}

// state returns what the document says was read. An offset in the old
// format becomes one whose watermark has not moved and whose recent set is
// every file it listed; the first epoch after that moves the watermark over
// them.
func (doc offsetDoc) state() (readState, error) {
	if doc.Files != nil {
		if err := sortedByKey(doc.Files); err != nil {
			return readState{}, err
		}
		return readState{Read: int64(len(doc.Files)), Recent: doc.Files}, nil
	}
	if err := sortedByKey(doc.Recent); err != nil {
		return readState{}, err
	}
	return readState{Through: doc.Through, Below: doc.Below, Read: doc.Read, Recent: doc.Recent}, nil
}

func sortedByKey(entries []fileEntry) error {
	for i := 1; i < len(entries); i++ {
		if entries[i-1].Key >= entries[i].Key {
			return errors.New("invalid offset: files are not sorted by key, or repeat")
		}
	}
	return nil
}

func encodeOffset(state readState) (typed.Offset, error) {
	timings, started := measuring()
	data, err := json.Marshal(docOf(state))
	timings.addOffset(started, int64(len(data)))
	if err != nil {
		return nil, err
	}
	return typed.Offset(data), nil
}

// decodeOffset returns what an offset says was read; the zero state for the
// beginning.
func decodeOffset(offset typed.Offset) (readState, error) {
	if len(offset) == 0 {
		return readState{}, nil
	}
	timings, started := measuring()
	defer func() { timings.addOffset(started, int64(len(offset))) }()
	var doc offsetDoc
	if err := json.Unmarshal(offset, &doc); err != nil {
		return readState{}, fmt.Errorf("invalid offset: %w", err)
	}
	return doc.state()
}
