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

	"github.com/uhstray-io/stream/internal/filetiming"
	"github.com/uhstray-io/stream/storage"
	"github.com/uhstray-io/stream/typed"
)

// The offset of a files source is a watermark, a summary of what lies at or
// below it, and the exact entries of the files read above it.
//
// The offset it replaced listed every file ever read, so it grew without
// bound and every epoch rewrote the whole list: an update cost time
// proportional to the whole history. With a checkpoint area, the offset
// holds the current epoch, at most a handful of other recent entries,
// and the references to the compacted read set.
//
// Files are ordered by position: the backend's modification time first,
// then the key. This puts most new files above the watermark even if
// their keys sort before every key already read.
//
// What the watermark cannot hold file by file, the summary holds in two
// numbers: how many matching files a listing finds at or below the
// watermark, and the sum of their identity digests. A file added below the
// watermark raises the count. A file changed below the watermark moves the
// sum. So nothing below the watermark passes unnoticed, and the summary is
// what says when to look closer.
//
// Looking closer is the read set (readset.go): the exact keys of the files
// read at or below the watermark, kept beside the pipeline's checkpoints
// in immutable segments, with only the segment names in the offset. It
// turns "something below the watermark changed" into "these files arrived
// late, and this one changed", so a file that arrives with an old
// modification time is read in this epoch instead of failing the pipeline.
// A complete, matching summary with no removals avoids loading the set.
// See newWalk, walk.checkLimited and walk.settle.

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
	// Partial means a limit stopped the listing that compacted the
	// offset. There may still be unread keys below Through. Consult
	// the exact set until a complete listing restores the summary.
	Partial bool `json:"partial,omitempty"`
	// Through is the watermark. The summary or exact set distinguishes
	// previously read files from late arrivals at or below it.
	Through position `json:"through,omitzero"`
	// Below summarises the files at or below Through.
	Below summary `json:"below,omitzero"`
	// Read is how many files the source has read in all. It only rises,
	// so a dashboard can subtract two offsets to get a backlog.
	Read int64 `json:"read,omitempty"`
	// Recent holds the files read that the watermark has not passed,
	// sorted by key. The files of the epoch that ended at this offset are
	// always among them: the watermark only moves over files an earlier
	// offset already covered, so Read(from, to) can still name the epoch's
	// files. A file that arrived below the watermark is here too, until
	// the next listing passes the watermark over it.
	Recent []fileEntry `json:"recent,omitempty"`
	// Segments names the read set: the files read at or below the
	// watermark, which the watermark itself cannot name (see readset.go).
	Segments []segmentRef `json:"segments,omitempty"`
}

// covers reports whether the state records the file as read. Below the
// watermark it takes the watermark's word, which is what the offset says
// on its own; coverage asks the read set instead.
func (state *readState) covers(entry fileEntry) bool {
	if entry.position().atOrBelow(state.Through) {
		return true
	}
	return contains(state.Recent, entry.Key)
}

// readSetCovers reports whether the state's segments name every file at or
// below its watermark. They do while the watermark has not moved, and once
// it has moved with a read set to write to. They do not for an offset
// written before the read set existed, or by a source that had nowhere to
// keep one; such an offset has to fall back on the summary alone.
func (state *readState) readSetCovers() bool {
	return state.Through.Key == "" || len(state.Segments) > 0
}

// coverage answers whether a state records a file as read, with the read
// set for the files below the watermark. known is nil when the set could
// not be read, and then the watermark's word is all there is.
type coverage struct {
	state readState
	known map[string]uint64
}

func (cover coverage) covers(entry fileEntry) bool {
	if contains(cover.state.Recent, entry.Key) {
		return true
	}
	if !entry.position().atOrBelow(cover.state.Through) {
		return false
	}
	if cover.known == nil {
		return true
	}
	_, read := cover.known[entry.Key]
	return read
}

// holds reports whether the state records the key as read, for a file
// that is no longer there to say where it sorts. A key the state does not
// hold may still be one it covers by its watermark, so holds is only an
// answer for a state whose read set was loaded.
func (cover coverage) holds(key string) bool {
	if contains(cover.state.Recent, key) {
		return true
	}
	_, read := cover.known[key]
	return read
}

// watermarkGuard is how far below the newest modification time a file's own
// must be before the watermark may pass it.
//
// A second file written in the same tick with a lower key can land below
// the watermark. A source without a read set cannot identify it there. S3 stamps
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
	set    *readSet
	errorf func(string, ...any) error
	now    time.Time

	known  map[string]uint64 // exact coverage while draining a partial listing
	recent []tracked
	// recentBelow says the recent set names a file at or below the
	// watermark, which happens only between the epoch that reads an
	// arrival and the listing that passes the watermark over it. While it
	// is false -- almost always -- a file below the watermark cannot be
	// in the recent set, and consider skips the lookup for every one of
	// them. That lookup costs a binary search per listed file, which on a
	// folder of any size is the difference between this listing and the
	// one before the read set existed.
	recentBelow bool

	// arrivals are the files this listing found at or below the watermark
	// that the read set does not hold: files that arrived with an old
	// modification time, which this epoch reads.
	arrivals []fileEntry
	// adopt are the files at or below the watermark of an offset that
	// names no read set, which the next offset takes as its first segment.
	adopt []fileEntry

	belowCount  int64
	belowDigest uint64
	newest      time.Time
	// lowest is the lowest position this listing leaves unread, and held
	// says one of those files is still inside its settle window.
	lowest    position
	hasUnread bool
	held      bool
	// complete says the loop reached the end of the listing. A listing cut
	// short by a per-epoch limit cannot check the summary.
	complete bool

	// seals works out where the next listing may start (see seal.go).
	// What the listing skipped is carried in belowCount and belowDigest.
	seals sealRun
	// agreed says the files found below the watermark are the ones the
	// offset recorded there.
	agreed bool
}

func newWalk(ctx context.Context, cfg config, state readState, set *readSet, sealed seal, errorf func(string, ...any) error, now time.Time) (*walk, error) {
	scan := &walk{cfg: cfg, state: state, set: set, errorf: errorf, now: now,
		belowCount: sealed.Count, belowDigest: sealed.Digest, seals: sealRunFrom(sealed),
		recent: make([]tracked, len(state.Recent))}
	for i, entry := range state.Recent {
		scan.recent[i] = tracked{entry: entry, sortsAt: entry.position()}
		if scan.recent[i].sortsAt.atOrBelow(state.Through) {
			scan.recentBelow = true
		}
	}
	// If a file disappeared in a previous epoch, its name remains
	// reserved even if it comes back above the watermark.
	removed := state.Read-int64(len(state.Recent)) > state.Below.Count
	if state.Partial || removed && len(state.Segments) > 0 && set.ready() {
		known, err := set.keys(ctx, state.Segments)
		if err != nil {
			return nil, errorf("offset needs its read set: %w. Run a full refresh (engine.FullRefresh)", err)
		}
		scan.known = known
	}
	return scan, nil
}

// sealOf is the boundary this listing leaves for the next one. A listing
// cut short by a limit seals nothing: it has not seen the whole folder. One
// that found the files below the watermark other than the offset recorded
// them seals nothing either, because an arrival waiting there is counted by
// the run and has not been read.
func (scan *walk) sealOf() seal {
	if !scan.complete || !scan.agreed {
		return seal{}
	}
	return scan.seals.boundary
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
// summary says that something changed and the read set says what (settle).
//
// The recent set is looked up first, because a file that arrived below the
// watermark is read into it and stays there until the next listing passes
// the watermark over it: while it is there it is a recent file, not one of
// the files the summary counts.
// seeRecent marks a file the offset's recent set names as seen by this
// listing, and fails when it has changed since it was read. found is
// false when the recent set does not name it.
func (scan *walk) seeRecent(info storage.ObjectInfo, sortsAt position) (found bool, err error) {
	index, named := indexOf(scan.state.Recent, info.Key)
	if !named {
		return false, nil
	}
	was := scan.state.Recent[index]
	if current := entryOf(info); !sameFile(was, current) {
		return true, changed(scan.errorf, was, current)
	}
	scan.recent[index].seen, scan.recent[index].sortsAt = true, sortsAt
	return true, nil
}

func (scan *walk) consider(info storage.ObjectInfo) (take bool, err error) {
	if ignored(info.Key) || !scan.cfg.matches(info.Key) {
		return false, nil
	}
	sortsAt := positionOf(info)
	if sortsAt.ModTime.After(scan.newest) {
		scan.newest = sortsAt.ModTime
	}
	if scan.known != nil {
		// The listing can stop at the next epoch limit, so classify each
		// file here instead of waiting to compare summaries in settle.
		if was, read := scan.known[info.Key]; read {
			if was != digestOf(entryOf(info)) {
				return false, scan.changedBelow(info.Key)
			}
			scan.seals.follow(info, true)
			scan.belowCount++
			scan.belowDigest += was
			return false, nil
		}
	} else if sortsAt.atOrBelow(scan.state.Through) {
		// A file the recent set names has been read, so it is none of the
		// summary of what lies below the watermark. Only an arrival read
		// in the last epoch can be both, so when none is the lookup is
		// skipped for every file down here, which is most of the folder.
		if scan.recentBelow {
			if found, err := scan.seeRecent(info, sortsAt); found || err != nil {
				scan.seals.follow(info, false) // read, but not in the summary
				return false, err
			}
		}
		scan.seals.follow(info, true)
		scan.belowCount++
		scan.belowDigest += digestOf(entryOf(info))
		return false, nil
	}
	scan.seals.follow(info, false)
	if found, err := scan.seeRecent(info, sortsAt); found || err != nil {
		return false, err
	}
	if scan.cfg.settle > 0 && scan.now.Sub(info.ModTime) < scan.cfg.settle {
		scan.held = true
		scan.leftUnread(sortsAt)
		return false, nil
	}
	return true, nil
}

// checkLimited catches an overwritten file whose new timestamp put it
// above the watermark. A short listing cannot rely on settle to notice
// the missing original. If the covered prefix was all present, or we
// already checked each key, no segment read is needed.
func (scan *walk) checkLimited(ctx context.Context, added []fileEntry) error {
	if scan.known != nil || len(scan.state.Segments) == 0 || !scan.set.ready() ||
		scan.belowCount == scan.state.Below.Count && scan.belowDigest == scan.state.Below.Digest {
		return nil
	}
	known, err := scan.set.keys(ctx, scan.state.Segments)
	if err != nil {
		return scan.errorf("%w", err)
	}
	for _, entry := range added {
		if _, read := known[entry.Key]; read {
			return scan.changedBelow(entry.Key)
		}
	}
	return nil
}

// leftUnread records a matching file this listing does not read. The
// watermark must stop below it unless we can look up the exact keys.
func (scan *walk) leftUnread(sortsAt position) {
	if !scan.hasUnread || sortsAt.compare(scan.lowest) < 0 {
		scan.lowest, scan.hasUnread = sortsAt, true
	}
}

// settle finishes a complete listing by comparing what it found at or
// below the watermark with what the offset recorded, and, where the two
// differ, reading the read set to say exactly which files those are.
//
// More files than the offset counted means one was added below the
// watermark: a writer that keeps a file's old modification time, which is
// what cp -p, rsync -t, tar -x and a git checkout into a landing folder
// do. An equal count with a different digest means a file below the
// watermark changed, or that one was added while another was removed.
// Fewer files means some were removed after they were read, which is
// allowed.
//
// The read set names every file read at or below the watermark, so one
// more pass over the listing separates those cases: a key the set does not
// hold arrived late, and this epoch reads it; a key it holds with another
// digest changed, and that is the error a changed file is anywhere else,
// now with the file's name in it.
//
// Without a read set -- an offset written before there was one, or a
// source with nowhere to keep one -- the old error stands. When the
// summary agrees with the listing, such an offset gets its read set here:
// the files below the watermark are then exactly the files that were read.
func (scan *walk) settle(ctx context.Context, bucket storage.Bucket) error {
	if !scan.complete {
		return nil
	}
	scan.agreed = scan.belowCount == scan.state.Below.Count && scan.belowDigest == scan.state.Below.Digest
	if scan.known != nil {
		// Exact membership has already accounted for every file. As
		// usual, a seal must also describe the starting offset.
		scan.agreed = scan.agreed && !scan.state.Partial
		return nil
	}
	if scan.agreed {
		if scan.state.readSetCovers() || !scan.set.ready() || scan.belowCount == 0 {
			return nil
		}
		return scan.belowWatermark(ctx, bucket, nil, func(entry fileEntry) error {
			scan.adopt = append(scan.adopt, entry)
			return nil
		})
	}
	if !scan.state.readSetCovers() || !scan.set.ready() {
		return scan.belowError()
	}
	known, err := scan.set.keys(ctx, scan.state.Segments)
	if err != nil {
		if errors.Is(err, errNoReadSet) {
			return scan.belowError()
		}
		return scan.errorf("%w", err)
	}
	// Count again from this pass. The first one may have started at a seal,
	// and what it took for the part it skipped may be what is wrong.
	scan.belowCount, scan.belowDigest = 0, 0
	err = scan.belowWatermark(ctx, bucket, known, func(entry fileEntry) error {
		was, read := known[entry.Key]
		switch {
		case !read:
			// A file that arrived is read, not covered by the watermark,
			// so it stays out of the summary either way: one counted here
			// but not read would make the next listing agree with the
			// summary and never look again. That holds for a file a
			// per-epoch limit leaves behind, and for one still inside its
			// settle window, which waits as any other unsettled file does.
			if scan.cfg.settle > 0 && scan.now.Sub(entry.ModTime) < scan.cfg.settle {
				scan.held = true
				return nil
			}
			scan.arrivals = append(scan.arrivals, entry)
		case was != digestOf(entry):
			return scan.changedBelow(entry.Key)
		default:
			scan.belowCount++
			scan.belowDigest += was
		}
		return nil
	})
	if err != nil {
		return err
	}
	slices.SortFunc(scan.arrivals, func(left, right fileEntry) int { return strings.Compare(left.Key, right.Key) })
	return nil
}

func (scan *walk) changedBelow(key string) error {
	return scan.errorf("file %s, at or below the read watermark, changed after it was read: files must be immutable once visible. Run a full refresh (engine.FullRefresh) once the file is right", key)
}

// belowWatermark lists the folder again and calls visit for every matching
// file at or below the watermark that the offset's recent set does not
// name. It is the second pass settle takes, and only settle takes it.
func (scan *walk) belowWatermark(ctx context.Context, bucket storage.Bucket, known map[string]uint64, visit func(fileEntry) error) error {
	timings, started := filetiming.Start()
	var seen int64
	for info, err := range bucket.List(ctx, "") {
		if err != nil {
			timings.AddList(started, seen)
			return scan.errorf("list: %w", err)
		}
		seen++
		if ignored(info.Key) || !scan.cfg.matches(info.Key) || contains(scan.state.Recent, info.Key) {
			continue
		}
		entry := entryOf(info)
		if !entry.position().atOrBelow(scan.state.Through) {
			// Replacing a read file can move its timestamp above Through.
			// It must not become new input just because its position moved.
			if _, read := known[entry.Key]; read {
				timings.AddList(started, seen)
				return scan.changedBelow(entry.Key)
			}
			continue
		}
		if err := visit(entry); err != nil {
			timings.AddList(started, seen)
			return err
		}
	}
	timings.AddList(started, seen)
	return nil
}

// belowError is what a source with no read set can say about a file below
// the watermark: that one was added or changed, but not which.
func (scan *walk) belowError() error {
	if scan.belowCount > scan.state.Below.Count {
		return scan.errorf("%d files lie at or below the read watermark (%s, %s), but %d were read: a file was added below it, which happens when a writer gives a new file an old modification time. This source keeps no read set, so the file cannot be named; rebuild the pipeline from the start of its sources (engine.FullRefresh) to take it in",
			scan.belowCount, scan.state.Through.ModTime.Format(time.RFC3339Nano), scan.state.Through.Key, scan.state.Below.Count)
	}
	return scan.errorf("a file at or below the read watermark (%s, %s) changed after it was read: files must be immutable once visible. This source keeps no read set, so the file cannot be named; rebuild the pipeline from the start of its sources (engine.FullRefresh) once the file is right",
		scan.state.Through.ModTime.Format(time.RFC3339Nano), scan.state.Through.Key)
}

// Batch rapid writes into a segment instead of writing a segment for
// every file or keeping two seconds of arbitrary throughput in JSON.
const recentLimit = 8

// next returns the offset that follows this listing, with added read, and
// the files the read set has to take in: the ones the watermark passed in
// this listing, plus the ones an offset with no read set is adopting.
//
// The watermark moves over the files the offset at the start of the epoch
// already covered, never over added: Read(from, to) names an epoch's files
// from to, so they have to stay named there until a later offset covers
// them. It never moves down either, because a file that arrived below it
// is in the recent set, and passing it is what puts it in the read set.
func (scan *walk) next(added []fileEntry) (readState, []readSetEntry) {
	after := readState{Through: scan.state.Through, Read: scan.state.Read + int64(len(added)),
		Segments: scan.state.Segments}
	// An exact read set can distinguish even a same-tick arrival
	// below the watermark. Without one keep the clock guard.
	compact := len(scan.recent) > 0 && len(scan.recent)+len(added) > recentLimit && scan.state.readSetCovers() && scan.set.ready()
	if !scan.complete && !compact {
		after.Partial = scan.state.Partial
		after.Below = scan.state.Below
		after.Recent = merge(scan.state.Recent, added)
		return after, nil
	}
	after.Partial = !scan.complete
	after.Below = summary{Count: scan.belowCount, Digest: scan.belowDigest}
	order := make([]int, len(scan.recent))
	for i := range order {
		order[i] = i
	}
	slices.SortFunc(order, func(left, right int) int {
		return scan.recent[left].sortsAt.compare(scan.recent[right].sortsAt)
	})
	passed := make([]readSetEntry, 0, len(scan.recent)+len(scan.adopt))
	swallowed := 0
	for _, index := range order {
		entry := scan.recent[index]
		if !compact && !scan.canSwallow(entry.sortsAt) {
			break
		}
		if entry.sortsAt.compare(after.Through) > 0 {
			after.Through = entry.sortsAt
		}
		if entry.seen {
			after.Below.Count++
			after.Below.Digest += digestOf(entry.entry)
		}
		passed = append(passed, entryRead(entry.entry))
		swallowed++
	}
	kept := make([]fileEntry, 0, len(scan.recent)-swallowed+len(added))
	for _, index := range order[swallowed:] {
		kept = append(kept, scan.recent[index].entry)
	}
	if after.Partial {
		after.Below = summary{} // A prefix count must never stand for the whole listing.
	}
	after.Recent = merge(kept, added)
	for _, entry := range scan.adopt {
		passed = append(passed, entryRead(entry))
	}
	return after, passed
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
	timings, started := filetiming.Start()
	all := append(slices.Clone(kept), added...)
	slices.SortFunc(all, func(left, right fileEntry) int { return strings.Compare(left.Key, right.Key) })
	timings.AddOffset(started, 0) // no JSON here: the bytes are counted where it is encoded
	return all
}

// epochFiles returns the files the epoch (from, upto] reads: those upto
// records and from does not, in key order. named is false when the range is
// longer than one epoch and the watermark has since passed some of its
// files, so that the entries cannot name them: replayFiles lists the folder
// for those.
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
	// A file stays among the recent ones until the watermark passes it and
	// never comes back, so one that from does not name was read after it.
	// Where the file sorts says nothing: one that arrived late is read from
	// below the watermark of from.
	var out []fileEntry
	for _, entry := range upto.Recent {
		if !contains(from.Recent, entry.Key) {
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
func replayFiles(ctx context.Context, bucket storage.Bucket, cfg config, set *readSet, from, upto readState, errorf func(string, ...any) error) ([]fileEntry, error) {
	if cfg.glob != "" {
		if _, err := path.Match(cfg.glob, ""); err != nil {
			return nil, errorf("glob %q: %w", cfg.glob, err)
		}
	}
	fromCover, uptoCover := coverage{state: from}, coverage{state: upto}
	if upto.readSetCovers() && set.ready() {
		known, err := set.keys(ctx, upto.Segments)
		if err != nil && !errors.Is(err, errNoReadSet) {
			return nil, errorf("%w", err)
		}
		uptoCover.known = known
		if from.readSetCovers() {
			if known, err = set.keys(ctx, from.Segments); err != nil && !errors.Is(err, errNoReadSet) {
				return nil, errorf("%w", err)
			}
			fromCover.known = known
		}
	}
	if from.Partial && fromCover.known == nil || upto.Partial && uptoCover.known == nil {
		return nil, errorf("offset needs its read set: run a full refresh (engine.FullRefresh)")
	}
	timings, started := filetiming.Start()
	var seen, count int64
	var digest uint64
	var out []fileEntry
	found := make(map[string]bool, len(uptoCover.known))
	for info, err := range bucket.List(ctx, "") {
		if err != nil {
			timings.AddList(started, seen)
			return nil, errorf("list: %w", err)
		}
		seen++
		if ignored(info.Key) || !cfg.matches(info.Key) {
			continue
		}
		entry := entryOf(info)
		if !entry.position().atOrBelow(upto.Through) || contains(upto.Recent, entry.Key) {
			// Above the watermark, or named by the offset itself: a file
			// that arrived below the watermark is read into the recent set
			// and stays there until a later listing passes the watermark
			// over it. The loop over Recent below takes both.
			continue
		}
		if was, read := uptoCover.known[entry.Key]; read {
			found[entry.Key] = true
			if was != digestOf(entry) {
				timings.AddList(started, seen)
				return nil, errorf("file %s, at or below the read watermark, changed after it was read: files must be immutable once visible", entry.Key)
			}
		}
		count++
		digest += digestOf(entry)
		if uptoCover.covers(entry) && !fromCover.covers(entry) {
			out = append(out, entry)
		}
	}
	timings.AddList(started, seen)
	if uptoCover.known != nil {
		// A file removed after it was read is allowed, and leaves nothing
		// to replay. One the range still needs is another matter: the
		// history cannot be replayed without it, which is what a recompute
		// from the beginning of the source runs into.
		gone, needed := 0, 0
		for key := range uptoCover.known {
			if fromCover.holds(key) {
				continue
			}
			needed++
			if !found[key] {
				gone++
			}
		}
		if gone > 0 {
			return nil, errorf("%d of the %d files the read range needs at or below the read watermark are gone: %w",
				gone, needed, storage.ErrNotExist)
		}
	} else {
		switch {
		case count < upto.Below.Count:
			return nil, errorf("%d of the %d files at or below the read watermark are gone: %w",
				upto.Below.Count-count, upto.Below.Count, storage.ErrNotExist)
		case count > upto.Below.Count:
			return nil, errorf("%d files lie at or below the read watermark, but the offset recorded %d: a file was added below it", count, upto.Below.Count)
		case digest != upto.Below.Digest:
			return nil, errorf("a file at or below the read watermark changed after it was read: files must be immutable once visible")
		}
	}
	for _, entry := range upto.Recent {
		if !fromCover.covers(entry) {
			out = append(out, entry)
		}
	}
	slices.SortFunc(out, func(left, right fileEntry) int { return strings.Compare(left.Key, right.Key) })
	if want := upto.Read - from.Read; int64(len(out)) != want {
		return nil, errorf("replay of the read range found %d files, but the offsets say %d", len(out), want)
	}
	return out, nil
}

const offsetVersion = 1

// offsetDoc is the JSON of an offset.
type offsetDoc struct {
	Version  int          `json:"version"`
	Partial  bool         `json:"partial,omitempty"`
	Through  position     `json:"through,omitzero"`
	Below    summary      `json:"below,omitzero"`
	Read     int64        `json:"read,omitempty"`
	Recent   []fileEntry  `json:"recent,omitempty"`
	Segments []segmentRef `json:"segments,omitempty"`

	// Files was the whole of an offset before the watermark: every file
	// ever read, sorted by key. Nothing writes it and nothing reads it.
	// It is named here only so that an offset in that layout is refused
	// by name, because every other field would be missing from it and it
	// would otherwise pass for an offset that has read nothing, which
	// would read the whole source again.
	Files json.RawMessage `json:"files,omitempty"`
}

func docOf(state readState) offsetDoc {
	return offsetDoc{Version: offsetVersion, Partial: state.Partial, Through: state.Through, Below: state.Below, Read: state.Read,
		Recent: state.Recent, Segments: state.Segments}
}

// state returns what the document says was read.
func (doc offsetDoc) state() (readState, error) {
	if len(doc.Files) > 0 {
		return readState{}, errors.New(
			"invalid offset: this is the layout from before the read watermark, which this release does not read; " +
				"run a full refresh (engine.FullRefresh) to delete the pipeline's offsets and read the source again from the start")
	}
	// The unversioned watermark has identical fields and always
	// described a complete summary. The next advance writes version 1.
	if doc.Version != offsetVersion && doc.Version != 0 {
		return readState{}, fmt.Errorf("invalid offset version %d: run a full refresh (engine.FullRefresh)", doc.Version)
	}
	if doc.Partial && (doc.Version == 0 || len(doc.Segments) == 0) {
		return readState{}, fmt.Errorf("invalid offset version %d or missing partial read set: run a full refresh (engine.FullRefresh)", doc.Version)
	}
	if err := sortedByKey(doc.Recent); err != nil {
		return readState{}, err
	}
	return readState{Partial: doc.Partial, Through: doc.Through, Below: doc.Below, Read: doc.Read,
		Recent: doc.Recent, Segments: doc.Segments}, nil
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
	timings, started := filetiming.Start()
	data, err := json.Marshal(docOf(state))
	timings.AddOffset(started, int64(len(data)))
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
	timings, started := filetiming.Start()
	defer func() { timings.AddOffset(started, int64(len(offset))) }()
	var doc offsetDoc
	if err := json.Unmarshal(offset, &doc); err != nil {
		return readState{}, fmt.Errorf("invalid offset: %w", err)
	}
	return doc.state()
}
