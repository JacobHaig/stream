package files

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/uhstray-io/stream/internal/filetiming"
	"github.com/uhstray-io/stream/storage"
)

// The read set is the exact set of files a source has read at or below its
// watermark: one key and one identity digest for each of them.
//
// The watermark cannot say which files below it were read, so a file that
// appears there -- what cp -p, rsync -t, tar -x and a git checkout into a
// landing folder all produce -- used to fail the listing and send the
// operator to a full refresh. The set names those files, so a listing can
// tell a file that arrived late from one it has already read, and read the
// late one in this epoch.
//
// Keeping that set in the offset is what the watermark replaced: the
// offset grew with the history, and every epoch rewrote the whole of it.
// So the set lives beside the pipeline's checkpoints instead, as immutable
// segments:
//
//   - an epoch appends one segment, holding the keys the watermark passed
//     in it, so an update writes one small file whatever the history;
//   - a segment is named by the hash of its content, so a segment written
//     by an attempt that then crashed is named by no offset and read by
//     nobody. Writing one is safe at any point, and writing the same one
//     twice costs nothing;
//   - the segments of a level are merged into one segment of the next when
//     the level holds readSetFanout of them, the way internal/spine
//     compacts its runs. The number of segments stays near the logarithm
//     of the files read, and a key is rewritten that many times over the
//     whole history, not once per epoch;
//   - the offset keeps only the segment names, a few hundred bytes that do
//     not grow with the history.
//
// The set is loaded only when a complete listing's count and digest of the
// files below the watermark differ from what the offset recorded, which is
// to say only when something below the watermark was added, changed or
// removed. The common path never reads a segment. The one pass that is
// not bounded by the epoch is the first for an offset written before the
// set existed: it holds the keys below the watermark while it writes
// them, once, where the offset it replaces held them always.
//
// Nothing here is silent. A segment that cannot be read, or does not
// decode, fails the listing as a changed file does; and what a lost
// segment can cost is a file read twice, never one that is never read,
// because a key the set does not hold is a key this epoch reads.

// readSetFanout is how many segments one level holds before they are
// merged into one segment of the next level. internal/spine uses the same
// number for its runs.
const readSetFanout = 4

// segmentRef names one segment of the read set in an offset.
type segmentRef struct {
	// ID is the hash of the segment's bytes, and the name of its file.
	ID string `json:"id"`
	// Level is how many merges the segment is the result of. Level 0 is a
	// segment one epoch wrote.
	Level int `json:"level,omitempty"`
	// Keys is how many files the segment holds.
	Keys int64 `json:"keys"`
}

// readSetEntry is one file of the read set: its key and the digest of its
// identity when it was read (see digestOf).
type readSetEntry struct {
	Key    string
	Digest uint64
}

func entryRead(entry fileEntry) readSetEntry {
	return readSetEntry{Key: entry.Key, Digest: digestOf(entry)}
}

// Read-set segment format, version 1. Everything is little-endian.
//
//	header   16 bytes
//	            0  4  magic "STRR"
//	            4  1  format version (1)
//	            5  3  reserved (0)
//	            8  8  entry count
//	entries  sorted by key, each: uvarint key length, the key bytes,
//	         8 bytes identity digest
//	footer   8 bytes
//	            0  4  crc32c of every byte before it
//	            4  4  magic "STRR"
//
// The format holds nothing but the set, so two epochs that read the same
// keys write the same bytes and so the same segment.
const (
	segmentMagic    = "STRR"
	segmentVersion  = 1
	segmentHeadSize = 16
	segmentFootSize = 8
	segmentSuffix   = ".seg"
)

var segmentCRC = crc32.MakeTable(crc32.Castagnoli)

// encodeSegment returns the bytes of a segment holding entries, which must
// be sorted by key and hold each key once.
func encodeSegment(entries []readSetEntry) []byte {
	out := make([]byte, segmentHeadSize, segmentHeadSize+len(entries)*32+segmentFootSize)
	copy(out, segmentMagic)
	out[4] = segmentVersion
	binary.LittleEndian.PutUint64(out[8:], uint64(len(entries)))
	var number [binary.MaxVarintLen64]byte
	for _, entry := range entries {
		out = append(out, number[:binary.PutUvarint(number[:], uint64(len(entry.Key)))]...)
		out = append(out, entry.Key...)
		out = binary.LittleEndian.AppendUint64(out, entry.Digest)
	}
	out = binary.LittleEndian.AppendUint32(out, crc32.Checksum(out, segmentCRC))
	return append(out, segmentMagic...)
}

// decodeSegment returns the entries of a segment, in key order.
func decodeSegment(data []byte) ([]readSetEntry, error) {
	if len(data) < segmentHeadSize+segmentFootSize {
		return nil, fmt.Errorf("read-set segment: %d bytes, too short to hold one", len(data))
	}
	if string(data[:4]) != segmentMagic || string(data[len(data)-4:]) != segmentMagic {
		return nil, errors.New("read-set segment: not a segment (bad magic)")
	}
	if data[4] != segmentVersion {
		return nil, fmt.Errorf("read-set segment: format version %d, want %d", data[4], segmentVersion)
	}
	body := data[:len(data)-segmentFootSize]
	want := binary.LittleEndian.Uint32(data[len(data)-segmentFootSize:])
	if got := crc32.Checksum(body, segmentCRC); got != want {
		return nil, fmt.Errorf("read-set segment: checksum %08x, want %08x", got, want)
	}
	count := binary.LittleEndian.Uint64(data[8:])
	if count > uint64(len(body)) {
		return nil, fmt.Errorf("read-set segment: says it holds %d keys, which %d bytes cannot", count, len(body))
	}
	entries := make([]readSetEntry, 0, count)
	rest := body[segmentHeadSize:]
	for range count {
		length, used := binary.Uvarint(rest)
		if used <= 0 || uint64(len(rest)-used) < length+8 {
			return nil, errors.New("read-set segment: an entry runs past the end")
		}
		rest = rest[used:]
		entries = append(entries, readSetEntry{Key: string(rest[:length]), Digest: binary.LittleEndian.Uint64(rest[length:])})
		rest = rest[length+8:]
	}
	if len(rest) != 0 {
		return nil, fmt.Errorf("read-set segment: %d bytes after the last of its %d keys", len(rest), count)
	}
	return entries, nil
}

// segmentName is the file name of a segment: the first half of the SHA-256
// of its bytes, which is more than enough that two different segments
// never share a name.
func segmentName(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:16]) + segmentSuffix
}

// readSet reads and writes one source's read set, in a bucket of its own
// beside the pipeline's checkpoints.
//
// A source with no bucket -- one used outside the engine -- keeps no read
// set, and then a file added below the watermark is the error it was
// before: the listing fails and names engine.FullRefresh. An offset whose
// watermark has moved without a read set says so by naming no segment
// (readState.readSetCovers), and the first complete listing that agrees
// with its summary adopts the files below the watermark as the first
// segment.
type readSet struct {
	mutex  sync.Mutex
	bucket storage.Bucket
	// loaded is what cache was built from: a listing that resolves the
	// same offset twice reads the segments once.
	loaded []segmentRef
	cache  map[string]uint64
	// retiring holds the segments this process has superseded but not yet
	// deleted, and when each stopped being named. See retire.
	retiring map[string]time.Time
	// swept says the one full pass over the directory has run. It finds
	// what retiring cannot know about: segments left by a process that
	// crashed, and by epochs that were planned and never committed.
	swept bool
}

// use gives the set the bucket it keeps its segments in. The engine calls
// it once per run, with a directory of this source's own under the
// pipeline's checkpoints.
func (set *readSet) use(bucket storage.Bucket) {
	set.mutex.Lock()
	defer set.mutex.Unlock()
	if set.bucket != bucket {
		set.bucket, set.loaded, set.cache = bucket, nil, nil
		set.retiring, set.swept = nil, false
	}
}

// ready reports whether the set has somewhere to keep its segments.
func (set *readSet) ready() bool {
	set.mutex.Lock()
	defer set.mutex.Unlock()
	return set.bucket != nil
}

func (set *readSet) store() storage.Bucket {
	set.mutex.Lock()
	defer set.mutex.Unlock()
	return set.bucket
}

// errNoReadSet says the source cannot read its read set, so a file below
// the watermark cannot be placed. Callers turn it into the error that
// names a full refresh.
var errNoReadSet = errors.New("no read set")

// keys returns the key and the identity digest of every file the segments
// hold. It fails with errNoReadSet when the source keeps no read set.
func (set *readSet) keys(ctx context.Context, refs []segmentRef) (map[string]uint64, error) {
	bucket := set.store()
	if bucket == nil {
		return nil, errNoReadSet
	}
	set.mutex.Lock()
	if set.cache != nil && slices.Equal(set.loaded, refs) {
		cached := set.cache
		set.mutex.Unlock()
		return cached, nil
	}
	set.mutex.Unlock()
	total := int64(0)
	for _, ref := range refs {
		total += ref.Keys
	}
	known := make(map[string]uint64, total)
	for _, ref := range refs {
		entries, err := set.read(ctx, bucket, ref)
		if err != nil {
			return nil, err
		}
		for _, entry := range entries {
			known[entry.Key] = entry.Digest
		}
	}
	set.mutex.Lock()
	set.loaded, set.cache = slices.Clone(refs), known
	set.mutex.Unlock()
	return known, nil
}

// read returns the entries of one segment.
func (set *readSet) read(ctx context.Context, bucket storage.Bucket, ref segmentRef) ([]readSetEntry, error) {
	timings, started := filetiming.Start()
	reader, err := bucket.Open(ctx, ref.ID)
	if err != nil {
		return nil, fmt.Errorf("read set: open segment %s, which the offset names: %w. Rebuild the pipeline from the start of its sources (engine.FullRefresh) to read the folder again", ref.ID, err)
	}
	defer reader.Close()
	data, err := io.ReadAll(reader)
	timings.AddOffset(started, int64(len(data)))
	if err != nil {
		return nil, fmt.Errorf("read set: read segment %s: %w", ref.ID, err)
	}
	entries, err := decodeSegment(data)
	if err != nil {
		return nil, fmt.Errorf("read set: segment %s: %w", ref.ID, err)
	}
	return entries, nil
}

// extend writes added as a new segment after refs, merges the levels that
// are now full, and returns the segments the offset should name. It
// returns no segment when the source keeps no read set, so that the offset
// says the set does not cover its watermark.
//
// The segment is written before the offset that names it, so an offset
// that survives a crash always has its segments. The other way round costs
// nothing: a segment no offset names is never opened, and the next
// compaction deletes it.
func (set *readSet) extend(ctx context.Context, refs []segmentRef, added []readSetEntry) ([]segmentRef, error) {
	bucket := set.store()
	if bucket == nil {
		return nil, nil
	}
	if len(added) == 0 {
		return refs, nil
	}
	sortEntries(added)
	if err := set.sweepOnce(ctx, bucket, refs); err != nil {
		return nil, err
	}
	ref, err := set.write(ctx, bucket, added, 0)
	if err != nil {
		return nil, err
	}
	out := append(slices.Clone(refs), ref)
	compacted, err := set.compact(ctx, bucket, out)
	if err != nil {
		return nil, err
	}
	if len(compacted) != len(out) {
		if err := set.retire(ctx, bucket, out, compacted); err != nil {
			return nil, err
		}
	}
	return compacted, nil
}

// retire deletes the segments a compaction left behind. It is given the
// segments named before it ran and after, and deletes by name: the
// alternative, listing the directory, costs what the directory holds, and
// an epoch that takes a fraction of a second leaves every segment it
// writes inside the guard below, so that directory is as long as the
// pipeline's history. Listing it once a compaction would put the history
// back into the cost of an update, which is the whole point of keeping
// the read set out of the offset.
//
// A segment is not deleted the moment it stops being named. Another
// caller -- the scheduler and the engine both ask a source for its latest
// offset -- may be part way through reading the set the previous offset
// named, so a segment waits sweepGuard after it falls out of use. Until
// then it sits in retiring, which holds only segments this process
// superseded, and is as long as one guard window of compactions.
func (set *readSet) retire(ctx context.Context, bucket storage.Bucket, before, after []segmentRef) error {
	named := make(map[string]bool, len(after))
	for _, ref := range after {
		named[ref.ID] = true
	}
	now := time.Now()
	set.mutex.Lock()
	if set.retiring == nil {
		set.retiring = make(map[string]time.Time)
	}
	for _, ref := range before {
		if !named[ref.ID] {
			if _, waiting := set.retiring[ref.ID]; !waiting {
				set.retiring[ref.ID] = now
			}
		}
	}
	var dead []string
	for id, since := range set.retiring {
		if named[id] {
			// A content-addressed segment can come back: the same keys
			// merged again give the same bytes and the same name.
			delete(set.retiring, id)
			continue
		}
		if now.Sub(since) >= sweepGuard {
			dead = append(dead, id)
		}
	}
	for _, id := range dead {
		delete(set.retiring, id)
	}
	// The guard above is a length of time, and an epoch can be much
	// shorter than it: a pipeline that takes a file a millisecond leaves
	// every segment of the last minute undeleted, so the directory grows
	// with the history, and every write into it costs what it holds.
	// Keeping at most retiringMost of them bounds the directory by the
	// work in flight rather than by the clock. The oldest go first, so
	// what a reader beside this one is most likely to still want stays.
	if extra := len(set.retiring) - retiringMost; extra > 0 {
		waiting := make([]string, 0, len(set.retiring))
		for id := range set.retiring {
			waiting = append(waiting, id)
		}
		slices.SortFunc(waiting, func(left, right string) int {
			if when := set.retiring[left].Compare(set.retiring[right]); when != 0 {
				return when
			}
			return strings.Compare(left, right)
		})
		for _, id := range waiting[:extra] {
			delete(set.retiring, id)
			dead = append(dead, id)
		}
	}
	set.mutex.Unlock()

	slices.Sort(dead)
	for _, id := range dead {
		if err := bucket.Delete(ctx, id); err != nil && !errors.Is(err, storage.ErrNotExist) {
			return fmt.Errorf("read set: delete segment %s: %w", id, err)
		}
	}
	return nil
}

// sortEntries puts entries in key order and drops a repeated key.
func sortEntries(entries []readSetEntry) []readSetEntry {
	slices.SortFunc(entries, func(left, right readSetEntry) int { return strings.Compare(left.Key, right.Key) })
	return slices.CompactFunc(entries, func(left, right readSetEntry) bool { return left.Key == right.Key })
}

// write stores one segment and returns the reference to it. The name is
// the hash of the bytes, so storing a segment that is already there is not
// a write at all.
func (set *readSet) write(ctx context.Context, bucket storage.Bucket, entries []readSetEntry, level int) (segmentRef, error) {
	entries = sortEntries(entries)
	data := encodeSegment(entries)
	name := segmentName(data)
	timings, started := filetiming.Start()
	err := bucket.PutIfAbsent(ctx, name, bytes.NewReader(data))
	timings.AddOffset(started, int64(len(data)))
	if err != nil && !errors.Is(err, storage.ErrExists) {
		return segmentRef{}, fmt.Errorf("read set: write segment %s: %w", name, err)
	}
	return segmentRef{ID: name, Level: level, Keys: int64(len(entries))}, nil
}

// compact merges a level into the next while the level holds
// readSetFanout segments. The merged segment takes the place of the first
// of them, so the segments stay in the order they were written and a key
// written twice keeps the newer digest.
func (set *readSet) compact(ctx context.Context, bucket storage.Bucket, refs []segmentRef) ([]segmentRef, error) {
	for level := 0; ; level++ {
		var atLevel []int
		for index, ref := range refs {
			if ref.Level == level {
				atLevel = append(atLevel, index)
			}
		}
		if len(atLevel) < readSetFanout {
			if level > maxLevel(refs) {
				return refs, nil
			}
			continue
		}
		merged := map[string]uint64{}
		var order []string
		for _, index := range atLevel {
			entries, err := set.read(ctx, bucket, refs[index])
			if err != nil {
				return nil, err
			}
			for _, entry := range entries {
				if _, seen := merged[entry.Key]; !seen {
					order = append(order, entry.Key)
				}
				merged[entry.Key] = entry.Digest
			}
		}
		entries := make([]readSetEntry, 0, len(order))
		for _, key := range order {
			entries = append(entries, readSetEntry{Key: key, Digest: merged[key]})
		}
		ref, err := set.write(ctx, bucket, entries, level+1)
		if err != nil {
			return nil, err
		}
		kept := make([]segmentRef, 0, len(refs)-len(atLevel)+1)
		for index, old := range refs {
			switch {
			case index == atLevel[0]:
				kept = append(kept, ref)
			case old.Level == level:
			default:
				kept = append(kept, old)
			}
		}
		refs = kept
	}
}

func maxLevel(refs []segmentRef) int {
	highest := 0
	for _, ref := range refs {
		highest = max(highest, ref.Level)
	}
	return highest
}

// sweepGuard is how recently a segment must have been written to be left
// alone by a sweep. A check of a source (schedule) calls Latest as the
// engine does, so a segment of an offset that is never committed can be
// written at any moment; the guard keeps a sweep from deleting one that a
// call running beside it is about to name.
const sweepGuard = time.Minute

// retiringMost is how many superseded segments may wait for the guard at
// once. It is the count that bounds the directory when epochs are faster
// than sweepGuard; a few compactions' worth, which is far more than the
// one previous offset a reader beside the engine can hold.
const retiringMost = 4 * readSetFanout

// sweepOnce runs sweep the first time this process extends the set, and
// not again: what a later compaction leaves behind, retire deletes by
// name, without reading the directory.
func (set *readSet) sweepOnce(ctx context.Context, bucket storage.Bucket, named []segmentRef) error {
	set.mutex.Lock()
	first := !set.swept
	set.swept = true
	set.mutex.Unlock()
	if !first {
		return nil
	}
	return set.sweep(ctx, bucket, named, nil)
}

// sweep deletes the segments of the source's directory that neither the
// offset the epoch started at nor the offset it ends at names. Those are
// the segments of epochs that were planned and never committed, and what
// a process that stopped before it could delete them left behind.
func (set *readSet) sweep(ctx context.Context, bucket storage.Bucket, before, after []segmentRef) error {
	live := make(map[string]bool, len(before)+len(after))
	for _, ref := range before {
		live[ref.ID] = true
	}
	for _, ref := range after {
		live[ref.ID] = true
	}
	cutoff := time.Now().Add(-sweepGuard)
	var dead []string
	for info, err := range bucket.List(ctx, "") {
		if err != nil {
			return fmt.Errorf("read set: list segments: %w", err)
		}
		if !strings.HasSuffix(info.Key, segmentSuffix) || live[info.Key] || info.ModTime.After(cutoff) {
			continue
		}
		dead = append(dead, info.Key)
	}
	for _, key := range dead {
		if err := bucket.Delete(ctx, key); err != nil && !errors.Is(err, storage.ErrNotExist) {
			return fmt.Errorf("read set: delete segment %s: %w", key, err)
		}
	}
	return nil
}
