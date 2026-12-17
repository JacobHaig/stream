// Package files is a stream source that reads files from a directory or an
// object-store prefix, in the style of Databricks Auto Loader: it lists the
// prefix, and reads each new file exactly once.
//
//	orders := files.Source[Order]("orders", "s3://landing/orders/", format.JSONLines[Order]())
//	raw := p.Read(orders)
//
// The URL is anything storage.Open accepts: a local path, file://, mem:// or
// s3:// (package storage/s3 is imported, so s3:// always works). s3:// URLs
// take credentials from the AWS_* environment, unless the context carries an
// opener (storage.WithOpener) or the source has one (Opener), for
// example from s3.Opener with explicit settings.
//
// # Files
//
// Files must be immutable once visible: once a file appears under the
// prefix, its content must not change, and it must stay until it has been
// processed (a replay reads it again). Write each file atomically (write
// elsewhere, then rename; an S3 PUT is atomic). The offset records each
// file's size and ETag (or modification time where the backend has no
// ETag).
//
// A file that no longer matches what the offset recorded for it is an
// error, and stays an error: Read fails rather than return different rows
// on a replay, and every later listing fails too. That second check is
// what makes a broken writer loud. The source skips a processed file by
// key, so bytes appended to it after it was read would otherwise never be
// read and nothing would say so. The way out is to make the file match
// again, or to rebuild the pipeline from the start of its sources
// (engine.FullRefresh).
//
// SettleFor is for a writer that cannot rename and appends to the file
// under its final name: the source then leaves a file alone until it has
// stopped changing, so it is read once and whole instead of halfway.
//
// Keys with a segment that starts with '.' or '_' (for example "_SUCCESS"
// or ".part-0.tmp") are ignored. A file that appears later is picked up
// even if its key sorts before files already read.
//
// # Offsets
//
// The offset is a read watermark, a summary of what lies at or below it,
// and the files read above it, as JSON: {"through": {"mtime": ..., "key":
// ...}, "below": {"count": ..., "digest": ...}, "read": ..., "recent":
// [{"key": ..., "size": ..., "etag": ..., "mtime": ...}, ...]}. Files are
// ordered by modification time, then key, and every matching file at or
// below the watermark has been read. A file written now sorts above the
// watermark whatever its key, so a file that appears later is picked up
// even if its key sorts before files already read.
//
// The watermark lags one epoch behind: the files an epoch read are always
// in "recent", so Read(from, to) can name them. The offset is therefore the
// size of an epoch or two. Listing costs depend on how files are arranged.
//
// Each epoch (Latest) adds up to MaxFilesPerEpoch new keys, in key order.
// Read(from, to) reads the files in to that are not in from, in key order,
// so a replay of the same range returns the same batch.
//
// An offset written before the watermark ({"files": [...]}, every file ever
// read) is refused by name. Before 1.0 nothing promises to read an older
// layout (ADR-0023), and this one has no field in common with the offset a
// source writes now, so reading it as one would say the source had read
// nothing and ingest every file a second time.
//
// # Files that arrive with an old modification time
//
// cp -p, rsync -t, tar -x and a git checkout all keep a file's own
// modification time, so a file can appear in the landing folder below the
// watermark, where the offset is too small to say whether it was read.
// The read set is what answers that: the exact keys read at or below the
// watermark, kept beside the pipeline's checkpoints rather than in the
// offset, so an update still writes one small file whatever the history.
//
// An epoch appends one segment, holding the keys the watermark passed in
// it; segments are merged into one when a level holds four of them, so
// their number stays near the logarithm of the files read; and the offset
// names the segments and nothing else. The set is read only when a
// listing's count and digest of the files below the watermark differ from
// what the offset recorded, so the common path never touches it. A file
// the set does not hold arrived late and is read in the next epoch, in
// key order, before the files above the watermark. A file it holds with
// another identity changed, and that is the error a changed file is
// anywhere else, with the file's name in it.
//
// The engine gives each source a directory of its own under the
// pipeline's checkpoints, and a full refresh drops it with the offsets. A
// source used outside the engine has nowhere to put a read set, and then
// a file below the watermark is an error that asks for a full refresh, as
// it was before the set existed. An offset written before the set existed
// says so by naming no segment, and the first listing that agrees with
// its summary takes the files below the watermark as its first segment.
//
// # Checking for new files
//
// Latest and Backlog are called on every trigger tick, and most of those
// calls find nothing new. Listing the folder to learn that costs a stat per
// file, so the source avoids it: once a listing has found no file outside
// the offset, it keeps the backend's revision token (storage.Revisioner),
// and while that token stays the same it reports "nothing new" without
// listing. For a local folder the token is the modification time of each
// directory, which a file system updates when an entry is added, so a check
// costs one stat whatever the number of files. A backend without a cheap
// check, S3 among them, lists as before. The source lists anyway every 30
// seconds, which bounds how late a file is noticed on a file system whose
// directory times lag.
//
// A check that does have to list need not list the folders it is finished
// with. After a complete listing the source notes the end of the last
// folder up to which every matching file had been read, and asks the
// backend for a token covering the keys at or below it
// (storage.RangeRevisioner). While that token holds, the next listing
// starts after that boundary (storage.RangeLister) and carries the summary
// of what it skipped, so for a local folder the finished part costs one
// stat per folder instead of one per file.
//
// The token is what makes that safe, and not the watermark. A late arrival
// for an old partition has a low key, whether it is dated now or carries
// an old modification time, and nothing in the offset rules it out. The
// token moves whenever anything is added or removed at or below the
// boundary -- beside the files already there, in a folder that was empty,
// or in a folder that did not exist -- and the source then lists the whole
// prefix again and reads what it finds. A backend that offers no such
// token, S3 among them, lists the whole prefix every time.
//
// A seal is dropped on the same 30-second timer as the cheap check, and for
// the same reasons: a file system may be slow to move a directory's time,
// and a file changed in place moves none.
//
// A flat landing folder seals nothing, because its one folder changes
// whenever a file arrives, so its checks go on costing a stat per file
// ever read. Partition the landing folder, by day or by batch and at
// any depth, to let the source check older folders without listing each file.
//
// None of this is in the offset: it is worked out again after a restart,
// and a missing seal only ever means a longer listing.
//
// # Measuring where the time goes
//
// The engine times an epoch in five steps, and none of them is "listing"
// or "decoding": a Rows source does most of its work in Latest, which the
// engine counts as planning. MeasureInto makes the source add up, by
// itself, the time it spends listing the folder, fetching file bytes,
// decoding them, and encoding and decoding its offset. It is off by
// default and costs nothing when off (one atomic load per operation, no
// clock readings), and it is for the harnesses in bench/, not for
// production. See Timings.
//
// # Files larger than the node
//
// A file is read whole, into one buffer, when it fits the memory the node
// may use. That is the fast path, and it is the quickest way to read a
// file. A file that does not fit is read in chunks instead, each ending at
// a record boundary. The engine runs them through the pipeline one after
// another inside one epoch, and holds one chunk at a time. The rows are the
// rows of a whole-file read, in the same order.
//
// Nothing has to be configured for this. The bound comes from GOMEMLIMIT,
// or from the machine's memory where that is not set. MemoryBound sets it
// per node when a node has other work on it, and it is also how a test
// makes a small file large.
//
// A file is taken in whole or not at all, whatever its size: every table
// downstream shows all of it from one commit on, and nothing of it before.
// A failure anywhere in the file commits nothing, and the retry starts the
// file again. ADR-0025 records the design and what it costs.
//
// A recompute is the exception to the bound, not to the commit: it reads
// the history it needs in one go (see the engine package).
//
// Chunks need a format whose records are separated by newlines, which is
// both formats this package reads. A CSV chunk is decoded with the file's
// header record in front of it, and line numbers in errors count from the
// start of the file.
//
// # Bad input
//
// Strict is the default: any record that cannot be read fails the whole
// epoch, so nothing of it is committed. Permissive (IngestMode) takes in
// everything that reads and leaves out the record, the chunk or the file
// the failure is in (SkipBad), counts it (SkipReporter) and hands it to a
// Quarantine if one is set. A chunk or a file that fails is read again
// before the ingestion gives up on it (ChunkRetries). Input that the schema
// cannot take fails the ingestion in both modes.
//
// WithSchemaPolicy says how much the schema may change: on any ingestion,
// only during the initial load, or not at all once it is defined.
//
// Every row is a change with weight +1: the source is append-only.
package files

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"path"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/uhstray-io/stream/format"
	"github.com/uhstray-io/stream/internal/nodemem"
	"github.com/uhstray-io/stream/internal/readsize"
	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/storage"
	_ "github.com/uhstray-io/stream/storage/s3" // so that s3:// URLs always work
	"github.com/uhstray-io/stream/typed"
	"github.com/uhstray-io/stream/zset"
)

// Option configures Source.
type Option func(*config)

type config struct {
	maxFiles int
	maxBytes int64
	bound    nodemem.Bound
	settle   time.Duration
	glob     string
	open     storage.Opener
	onSkip   func(*BadRecordError)

	// What the ingestion does with input it cannot read (ingest.go).
	ingestMode Mode
	skipMode   SkipMode
	retries    int
	retriesSet bool
	quarantine Quarantine
	// How much the schema may change (schemapolicy.go). Rows only.
	policy SchemaPolicy

	// Rows only.
	mode       row.Evolution
	fold       bool
	schema     *row.Schema
	sample     int
	readerOpts []format.RowsOption
}

// MaxFilesPerEpoch limits how many new files one epoch reads. n <= 0 means
// no limit. The default is no limit for Source and 1000 for Rows.
func MaxFilesPerEpoch(n int) Option { return func(c *config) { c.maxFiles = n } }

// MaxBytesPerEpoch limits the total size of the new files one epoch reads,
// so that a large backlog is processed in several epochs instead of being
// held in memory at once. An epoch always takes at least one file, even a
// larger one. n <= 0 means no limit. The default is no limit for Source and
// DefaultMaxBytesPerEpoch for Rows.
//
// Splitting a backlog does not affect exactly-once processing: each epoch's
// files are recorded in its offset, and later epochs take the files that no
// offset holds yet.
func MaxBytesPerEpoch(n int64) Option { return func(c *config) { c.maxBytes = n } }

// DefaultMaxBytesPerEpoch is the MaxBytesPerEpoch default of Rows.
const DefaultMaxBytesPerEpoch = 128 << 20

// MemoryBound sets how many bytes of source data this node may hold at
// once. It is the ceiling on everything the per-epoch limits allow, and it
// is what decides whether a file is read whole or in chunks: a file that
// fits the bound is read in one go, which is the fast path, and a file that
// does not is read in chunks of at most this many bytes, one after another
// in one epoch, so that a file far larger than the node is still committed
// as one (see the package documentation, "Files larger than the node").
//
// With no bound set the node's own memory decides it (nodemem.Detect), so
// a source larger than memory is read correctly with nothing configured. A
// number below one byte is no bound at all and becomes nodemem's floor.
//
// The bound belongs to the node, not to the source: give every source on
// one node the same number. It is here, as an option, because there is no
// cluster yet; when there is, a scheduler sets it per node and picks the
// node a workload fits.
func MemoryBound(bytes int64) Option {
	return func(cfg *config) { cfg.bound = nodemem.Of(bytes) }
}

// SettleFor leaves a file alone until it has not been modified for d, so
// that a writer which appends to a file under its final name is read once,
// whole, rather than caught halfway. d <= 0, the default, reads a file as
// soon as it is listed, which is right for a writer that renames each
// finished file into place.
//
// A file read halfway is never lost quietly: whatever the window, a file
// that no longer matches what the offset recorded for it fails the next
// listing (see the package documentation). The window is what turns that
// failure into an ordinary read for a writer that cannot rename.
//
// d is compared with the backend's modification time for the file, so it
// is only as good as that clock. Make it comfortably larger than the
// backend's timestamp granularity and than the difference between the two
// clocks: S3 reports whole seconds, so a file there can look up to a
// second older than it is, which takes a second off the window.
func SettleFor(window time.Duration) Option { return func(cfg *config) { cfg.settle = window } }

// Opener makes the source open its URL with open (for example one built
// by s3.Opener with explicit credentials) instead of storage.Open. It takes
// precedence over an opener carried by the context (see storage.Opener).
func Opener(open storage.Opener) Option { return func(c *config) { c.open = open } }

// openBucket opens url with the configured opener, or else storage.Open,
// which honours an opener carried by ctx.
func (c *config) openBucket(ctx context.Context, url string) (storage.Bucket, error) {
	if c.open != nil {
		return c.open(ctx, url)
	}
	return storage.Open(ctx, url)
}

// Glob reads only files whose key, relative to the source prefix, matches
// pattern with path.Match. '*' does not match '/': use "*.jsonl" for files
// directly under the prefix and "*/*.jsonl" for one level of subdirectories.
// A malformed pattern makes Latest fail.
func Glob(pattern string) Option { return func(c *config) { c.glob = pattern } }

// SkipBadRecords makes the source skip records that cannot be decoded,
// instead of failing the epoch (the default). onSkip, if not nil, is called
// for each skipped record; use it to log them. It can be called from
// several goroutines, and again for the same record when the engine replays
// an epoch.
//
// A skipped record is lost data, so the source always counts it, callback
// or not: the source implements SkipReporter, whose Skipped method reports
// how many records the last epoch dropped, how many were dropped in all,
// and the last of them. The count is what makes a dropped record impossible
// to miss; the callback is for the detail of each one.
//
// A skipped record is the line where the decode error starts: the source
// blanks that line and decodes the file again. This suits JSON Lines and CSV
// records on one line. An error that has no line number, and for CSV an
// error on the first line of the file (the header), still fails the epoch.
func SkipBadRecords(onSkip func(*BadRecordError)) Option {
	return func(cfg *config) {
		cfg.ingestMode, cfg.skipMode, cfg.onSkip = Permissive, SkipRecord, onSkip
	}
}

// BadRecordError reports a record that could not be decoded: the file, the
// 1-based line where the record starts (0 if unknown) and the cause, which
// is usually a *format.DecodeError.
type BadRecordError struct {
	File string
	Line int
	Err  error
}

func (e *BadRecordError) Error() string {
	return fmt.Sprintf("files: %s: %v", e.File, e.Err)
}

func (e *BadRecordError) Unwrap() error { return e.Err }

// Source returns a source that reads the files under url with codec. See the
// package documentation.
//
// name keys the source's offsets in checkpoints. It is required, and it must
// stay the same when the landing location moves: with a new name, every
// file would be read again.
func Source[T comparable](name, url string, codec format.Codec[T], opts ...Option) typed.Source[T] {
	var cfg config
	for _, o := range opts {
		o(&cfg)
	}
	return &source[T]{name: name, url: url, codec: codec, cfg: cfg}
}

type source[T comparable] struct {
	name  string
	url   string
	codec format.Codec[T]
	cfg   config

	idle  idleCache
	seals sealCache
	skips skipTally
	read  readsize.Last
	set   readSet

	mu sync.Mutex
	b  storage.Bucket
}

// UseCheckpointArea implements the engine's optional interface for a
// source that keeps state of its own: the source puts its read set in
// bucket, a directory of its own under the pipeline's checkpoints. A
// source without one keeps no read set (see readset.go).
func (src *source[T]) UseCheckpointArea(bucket storage.Bucket) { src.set.use(bucket) }

var (
	_ typed.AppendOnlySource   = (*source[int])(nil)
	_ typed.ChunkedSource[int] = (*source[int])(nil)
	_ SkipReporter             = (*source[int])(nil)
)

func (s *source[T]) Name() string { return s.name }

// Skipped implements SkipReporter: the records SkipBadRecords dropped.
func (src *source[T]) Skipped() SkipStats { return src.skips.stats() }

// AppendOnly implements stream.AppendOnlySource: file rows are only added.
func (s *source[T]) AppendOnly() bool { return true }

// Kind returns "files", the kind of this source.
func (s *source[T]) Kind() string { return "files" }

// Path returns the URL the source reads, with the Glob pattern, if any,
// joined to its path.
func (s *source[T]) Path() string { return SourcePath(s.url, s.cfg.glob) }

// Backlog returns how many matching files are not yet read past the offset
// from, how many bytes they hold, and when the oldest of them was last
// written: the landing time a freshness backlog age counts from. It lists
// the folder once and reads no file.
//
// oldest is the zero time when no file waits, and also when the store does
// not give modification times. The count tells those apart: no files
// waiting means the source is current, while files waiting with no time
// means it cannot say how old they are.
func (reader *source[T]) Backlog(ctx context.Context, from []byte) (files int, bytes int64, oldest time.Time, err error) {
	found, err := reader.waiting(ctx, from)
	if err != nil {
		return 0, 0, time.Time{}, err
	}
	return found.files, found.bytes, found.oldest, nil
}

func (s *source[T]) bucket(ctx context.Context) (storage.Bucket, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.b == nil {
		b, err := s.cfg.openBucket(ctx, s.url)
		if err != nil {
			return nil, fmt.Errorf("files %s: %w", s.url, err)
		}
		s.b = b
	}
	return s.b, nil
}

func (s *source[T]) Latest(ctx context.Context, from typed.Offset) (typed.Offset, error) {
	return s.latest(ctx, from, s.cfg)
}

// latest applies this epoch's file limit without changing the source settings.
func (src *source[T]) latest(ctx context.Context, from typed.Offset, limited config) (typed.Offset, error) {
	bucket, err := src.bucket(ctx)
	if err != nil {
		return nil, err
	}
	done, err := decodeOffset(from)
	if err != nil {
		return nil, src.errorf("%w", err)
	}
	rev, same := src.idle.unchanged(ctx, bucket, from)
	if same {
		return from, nil
	}
	start := src.seals.start(ctx, bucket, from)
	added, scan, err := listNew(ctx, bucket, limited, done, &src.set, start.seal, src.errorf)
	if err != nil {
		return from, err
	}
	plan := planEpoch(limited, src.codec.Name(), added)
	src.idle.listed(rev, from, len(added) == 0 && !scan.held, start.since)
	if len(plan.files) == 0 {
		src.seals.finish(from, from, start, scan.sealOf())
		return from, nil
	}
	// A file read in pieces is still read whole by the epoch this offset
	// ends, so the offset records it as read like any other file. Where
	// the pieces fall is settled when the epoch is read and never kept.
	after, passed := scan.next(plan.files)
	if after.Segments, err = src.set.extend(ctx, after.Segments, passed); err != nil {
		return from, src.errorf("%w", err)
	}
	upto, err := encodeOffset(after)
	if err != nil {
		return from, err
	}
	src.seals.finish(from, upto, start, scan.sealOf())
	return upto, nil
}

// listNew lists the files under the prefix that match the options and are
// not yet read, in key order, up to MaxFilesPerEpoch and MaxBytesPerEpoch.
// It returns the walk as well, which holds what the offset after this epoch
// needs. sealed is where the listing starts, the zero seal for the
// beginning.
func listNew(ctx context.Context, bucket storage.Bucket, cfg config, state readState, set *readSet, sealed seal, errorf func(string, ...any) error) ([]fileEntry, *walk, error) {
	added, _, scan, err := listNewMore(ctx, bucket, cfg, state, set, sealed, errorf)
	return added, scan, err
}

// listNewMore is listNew that also reports whether a limit left new files
// out (more files wait for the next epoch).
func listNewMore(ctx context.Context, bucket storage.Bucket, cfg config, state readState, set *readSet, sealed seal, errorf func(string, ...any) error) (added []fileEntry, more bool, scan *walk, err error) {
	scan = newWalk(cfg, state, set, sealed, errorf, time.Now())
	if cfg.glob != "" {
		if _, err := path.Match(cfg.glob, ""); err != nil {
			return nil, false, scan, errorf("glob %q: %w", cfg.glob, err)
		}
	}
	timings, started := measuring()
	var size, seen int64
	full := false
	for info, err := range storage.ListFrom(ctx, bucket, "", sealed.after) {
		if err != nil {
			timings.addList(started, seen)
			return nil, false, scan, errorf("list: %w", err)
		}
		seen++
		take, err := scan.consider(info)
		if err != nil {
			timings.addList(started, seen)
			return nil, false, scan, err
		}
		if !take {
			continue
		}
		if full || len(added) > 0 && size+info.Size > cfg.epochBytes() {
			// A limit stops the listing here. The walk has not seen the
			// rest of the folder, so it leaves the watermark where it is.
			timings.addList(started, seen)
			return added, true, scan, nil
		}
		added = append(added, entryOf(info))
		size += info.Size
		full = cfg.maxFiles > 0 && len(added) >= cfg.maxFiles
	}
	scan.complete = true
	timings.addList(started, seen)
	if err := scan.settle(ctx, bucket); err != nil {
		return nil, false, scan, err
	}
	if len(scan.arrivals) == 0 {
		return added, false, scan, nil
	}
	return withArrivals(scan, added)
}

// withArrivals puts the files that arrived below the watermark at the head
// of the epoch, in key order, and applies the per-epoch limits to the whole
// of it. They go first because they are the oldest files there are, so an
// epoch that cannot take everything takes the input in the order it was
// written.
//
// A limit that leaves an arrival out leaves the listing incomplete, so the
// watermark stays where it is and the summary is not rewritten: the next
// listing sees the rest of them again.
func withArrivals(scan *walk, added []fileEntry) ([]fileEntry, bool, *walk, error) {
	whole := append(slices.Clone(scan.arrivals), added...)
	var size int64
	for taken, file := range whole {
		over := scan.cfg.maxFiles > 0 && taken >= scan.cfg.maxFiles ||
			taken > 0 && size+file.Size > scan.cfg.epochBytes()
		if over {
			scan.complete = false
			return whole[:taken], true, scan, nil
		}
		size += file.Size
	}
	return whole, false, scan, nil
}

// backlog counts the files under the prefix that match the options and are
// not yet read, their total size, and when the oldest of them was last
// written, from one listing without reading any file. The per-epoch limits
// do not apply: this is everything waiting. oldest is the zero time when
// nothing waits.
func backlog(ctx context.Context, bucket storage.Bucket, cfg config, state readState, set *readSet, sealed seal, errorf func(string, ...any) error) (files int, bytes int64, oldest time.Time, held bool, err error) {
	scan := newWalk(cfg, state, set, sealed, errorf, time.Now())
	if cfg.glob != "" {
		if _, err := path.Match(cfg.glob, ""); err != nil {
			return 0, 0, time.Time{}, false, errorf("glob %q: %w", cfg.glob, err)
		}
	}
	landed := func(when time.Time) {
		if !when.IsZero() && (oldest.IsZero() || when.Before(oldest)) {
			oldest = when
		}
	}
	timings, started := measuring()
	var seen int64
	for info, err := range storage.ListFrom(ctx, bucket, "", sealed.after) {
		if err != nil {
			timings.addList(started, seen)
			return 0, 0, time.Time{}, false, errorf("list: %w", err)
		}
		seen++
		take, err := scan.consider(info)
		if err != nil {
			timings.addList(started, seen)
			return 0, 0, time.Time{}, false, err
		}
		if !take {
			continue
		}
		files++
		bytes += info.Size
		landed(info.ModTime)
	}
	scan.complete = true
	timings.addList(started, seen)
	if err := scan.settle(ctx, bucket); err != nil {
		return 0, 0, time.Time{}, false, err
	}
	// A file that arrived below the watermark is waiting too.
	for _, arrival := range scan.arrivals {
		files++
		bytes += arrival.Size
		landed(arrival.ModTime)
	}
	return files, bytes, oldest, scan.held, nil
}

// waiting is what one listing found after the committed offset: the files
// and bytes not yet read, and when the oldest of them was last written.
type waiting struct {
	files  int
	bytes  int64
	oldest time.Time
}

// waiting lists the folder once and reports what is not yet read.
func (reader *source[T]) waiting(ctx context.Context, from []byte) (waiting, error) {
	bucket, err := reader.bucket(ctx)
	if err != nil {
		return waiting{}, err
	}
	done, err := decodeOffset(from)
	if err != nil {
		return waiting{}, reader.errorf("%w", err)
	}
	revision, same := reader.idle.unchanged(ctx, bucket, from)
	if same {
		return waiting{}, nil
	}
	start := reader.seals.start(ctx, bucket, from)
	files, bytes, oldest, held, err := backlog(ctx, bucket, reader.cfg, done, &reader.set, start.seal, reader.errorf)
	if err != nil {
		return waiting{}, err
	}
	reader.idle.listed(revision, from, files == 0 && !held, start.since)
	return waiting{files: files, bytes: bytes, oldest: oldest}, nil
}

// SourcePath returns url with the glob pattern, if any, joined to its path
// (before any query string): the files a source made with Glob(glob)
// reads, as its Path method reports it. Wrappers can use it to describe a
// source without opening it.
func SourcePath(url, glob string) string {
	if glob == "" {
		return url
	}
	base, query, hasQuery := strings.Cut(url, "?")
	out := strings.TrimSuffix(base, "/") + "/" + glob
	if hasQuery {
		out += "?" + query
	}
	return out
}

func (s *source[T]) errorf(format string, args ...any) error {
	return fmt.Errorf("files source %s (%s): "+format, append([]any{s.name, s.url}, args...)...)
}

func (c config) matches(key string) bool {
	if c.glob == "" {
		return true
	}
	ok, _ := path.Match(c.glob, key)
	return ok
}

// ignored reports whether a key has a hidden segment ('.' or '_' first).
func ignored(key string) bool {
	for seg := range strings.SplitSeq(key, "/") {
		if strings.HasPrefix(seg, ".") || strings.HasPrefix(seg, "_") {
			return true
		}
	}
	return false
}

// Read returns the whole epoch's changes. A caller that cannot hold a
// large epoch at once uses ReadChunked instead; the two give the same
// changes.
func (s *source[T]) Read(ctx context.Context, from, to typed.Offset) (zset.Batch[T], error) {
	var out zset.Batch[T]
	err := s.readEpoch(ctx, from, to, func(piece zset.Batch[T]) error {
		out = append(out, piece...)
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// ReadsInPieces implements typed.ChunkedSource.
func (src *source[T]) ReadsInPieces(from, upto typed.Offset) (bool, error) {
	done, err := decodeOffset(from)
	if err != nil {
		return false, src.errorf("%w", err)
	}
	target, err := decodeOffset(upto)
	if err != nil {
		return false, src.errorf("%w", err)
	}
	return readsInPieces(src.cfg, src.codec.Name(), done, target, src.errorf)
}

// ReadChunked implements typed.ChunkedSource: it gives the epoch a piece
// at a time, so that a file larger than the node is still one epoch.
func (src *source[T]) ReadChunked(ctx context.Context, from, upto typed.Offset, each func(zset.Batch[T]) error) error {
	return src.readEpoch(ctx, from, upto, each)
}

func (src *source[T]) readEpoch(ctx context.Context, from, upto typed.Offset, emit func(zset.Batch[T]) error) error {
	done, err := decodeOffset(from)
	if err != nil {
		return src.errorf("%w", err)
	}
	target, err := decodeOffset(upto)
	if err != nil {
		return src.errorf("%w", err)
	}
	files, named, err := epochFiles(done, target, src.errorf)
	if err != nil {
		return err
	}
	bucket, err := src.bucket(ctx)
	if err != nil {
		return err
	}
	if !named {
		if files, err = replayFiles(ctx, bucket, src.cfg, &src.set, done, target, src.errorf); err != nil {
			return err
		}
	}
	src.read.Record(from, upto, sizeOf(files))
	if len(files) == 0 {
		return nil
	}
	skips := skipCounter{onSkip: src.cfg.onSkip}
	skips.reportRecordsTo(ctx, src.cfg, &src.skips, src.name)
	for len(files) > 0 {
		plan := nextReadPlan(src.cfg, src.codec.Name(), files)
		if plan.split {
			err = src.readPieces(ctx, bucket, plan, &skips, emit)
		} else {
			err = src.readWholeFiles(ctx, bucket, plan.files, &skips, emit)
		}
		if err != nil {
			return err
		}
		files = files[len(plan.files):]
	}
	// The epoch is named by the offset it ends at, so reading it again
	// (a replay after a crash) does not count its records twice.
	src.skips.record(upto, skips.dropped, skips.last)
	return nil
}

// nextReadPlan takes the next part of a read off the front of its files: one
// large file, or a run of small ones.
//
// A replay can span several epochs. Each large file is read in its original
// pieces, so SkipSegment drops only the damaged piece and SkipFile keeps the
// pieces before it. Small files are decoded together, as many as an epoch
// would take (see epochBytes): a recompute reads the whole history in one
// go, and a history of many small files may be far more than memory holds.
func nextReadPlan(cfg config, formatName string, files []fileEntry) epochPlan {
	var size int64
	for index, file := range files {
		size += file.Size
		if index > 0 && (size > cfg.epochBytes() || cfg.splits(file.Size, formatName)) {
			files = files[:index]
			break
		}
		if index == 0 && cfg.splits(file.Size, formatName) {
			return epochPlan{files: files[:1], split: true}
		}
	}
	return epochPlan{files: files}
}

func (src *source[T]) readWholeFiles(ctx context.Context, bucket storage.Bucket, files []fileEntry,
	skips *skipCounter, emit func(zset.Batch[T]) error) error {
	// The files are independent: decode them in parallel, and keep their
	// rows, errors and skipped records in key order (see decodeOrdered).
	type fileRows struct {
		rows    []T
		skipped []*BadRecordError
		// dropped is set for a file a permissive ingestion left out whole.
		dropped error
	}
	var out zset.Batch[T]
	workers := decodeWorkers(len(files))
	cfg := orderedConfig{workers: workers, window: 4 * workers, budget: src.cfg.epochBytes(),
		cost: func(i int) int64 { return files[i].Size }}
	_, err := decodeOrdered(ctx, len(files), cfg, struct{}{}, func(struct{}, struct{}) bool { return true },
		func(ctx context.Context, i int, _ struct{}) unitResult[struct{}, fileRows] {
			var fr fileRows
			err := readUnit(ctx, src.cfg, &src.skips, func() (err error) {
				fr.rows, fr.skipped = nil, nil
				fr.rows, err = src.readFile(ctx, bucket, files[i], func(bad *BadRecordError) { fr.skipped = append(fr.skipped, bad) })
				return err
			})
			if err != nil && src.cfg.skipsUnit(ctx, err) {
				// A file read in one piece is one segment, so SkipSegment
				// and SkipFile both leave out the file.
				return unitResult[struct{}, fileRows]{out: fileRows{dropped: err}}
			}
			return unitResult[struct{}, fileRows]{out: fr, err: err}
		},
		func(index int, rows fileRows) error {
			if rows.dropped != nil {
				return skipWholeFile(ctx, src.cfg, &src.skips, src.name, files[index], rows.dropped)
			}
			for _, bad := range rows.skipped {
				skips.add(bad)
			}
			for _, r := range rows.rows {
				out = append(out, zset.Change[T]{Row: r, Weight: 1})
			}
			return skips.err
		})
	if err != nil {
		return err
	}
	return emit(out)
}

// readPieces reads the plan's one large file a piece at a time, giving
// each piece's changes to emit as it is decoded, so that the node holds
// one piece and not the file. The pieces one after another are exactly
// what reading the file whole gives.
//
// A permissive ingestion gives up on the rest of the file when it cannot
// read a piece's bytes, because where the piece ends is not known and so
// the piece after it cannot be found, and when SkipFile asks it to.
func (src *source[T]) readPieces(ctx context.Context, bucket storage.Bucket, plan epochPlan, skips *skipCounter,
	emit func(zset.Batch[T]) error) error {
	cursor := readCursor{File: plan.files[0]}
	err := plan.pieces(ctx, bucket, src.cfg, src.codec.Name(), &src.skips, src.errorf, func(rng fileRange, body []byte) error {
		cursor = readCursor{File: rng.file, Done: rng.start, Lines: rng.lines}
		out, err := src.readPiece(ctx, bucket, rng, body, skips)
		if err != nil {
			return err
		}
		return fromCaller(emit(out))
	})
	if err != nil && src.cfg.skipsUnit(ctx, err) {
		if report := skipRestOfFile(ctx, src.cfg, &src.skips, src.name, &cursor, err); report != nil {
			return report
		}
		err = nil
	}
	if err != nil {
		return err
	}
	return skips.err
}

// readPiece decodes one piece of a file too large to read whole, with the
// bad-record policy applied as it is for a whole file. Line numbers in
// errors and in skipped records count from the start of the file, not
// from the start of the piece.
func (src *source[T]) readPiece(ctx context.Context, bucket storage.Bucket, rng fileRange, body []byte,
	skips *skipCounter) (zset.Batch[T], error) {
	data, shift, err := chunkData(ctx, bucket, src.cfg, rng, src.codec.Name(), body, src.errorf)
	if err != nil {
		return nil, err
	}
	cfg := src.cfg
	cfg.onSkip = func(bad *BadRecordError) {
		shiftLines(bad, int(shift))
		skips.add(bad)
	}
	var rows []T
	timings, started := measuring()
	err = readUnit(ctx, src.cfg, &src.skips, func() error {
		rows = nil
		err := decodeSkipping(rng.file.Key, data, src.codec.Name() == "csv", cfg, func(data []byte) error {
			var err error
			rows, err = decodeAll(src.codec, data)
			return err
		})
		if err != nil {
			shiftLines(err, int(shift))
		}
		return err
	})
	timings.addDecode(started, int64(len(data)))
	if err == nil {
		err = skips.err
	}
	if err != nil {
		if !src.cfg.skipsUnit(ctx, err) || src.cfg.skipMode == SkipFile {
			return nil, err // SkipFile leaves out the rest of the file: see readPieces
		}
		// A permissive ingestion leaves this piece out and reads the rest
		// of the file. Nothing of the epoch is committed until the file
		// is read, so a replay leaves the same piece out.
		if report := skipSegment(ctx, src.cfg, &src.skips, src.name, rng, err); report != nil {
			return nil, report
		}
		rows = nil
	}
	out := make(zset.Batch[T], 0, len(rows))
	for _, decoded := range rows {
		out = append(out, zset.Change[T]{Row: decoded, Weight: 1})
	}
	return out, nil
}

// readFile decodes every row of one file, applying the bad-record policy;
// skipped records go to skipped. It fails if the file no longer matches the
// size and version in the offset.
func (s *source[T]) readFile(ctx context.Context, b storage.Bucket, f fileEntry, skipped func(*BadRecordError)) ([]T, error) {
	data, err := fetch(ctx, b, f, s.errorf, nil)
	if err != nil {
		return nil, err
	}
	cfg := s.cfg
	cfg.onSkip = skipped
	var rows []T
	timings, started := measuring()
	err = decodeSkipping(f.Key, data, s.codec.Name() == "csv", cfg, func(data []byte) error {
		var err error
		rows, err = decodeAll(s.codec, data)
		return err
	})
	timings.addDecode(started, int64(len(data)))
	return rows, err
}

// fetch is fetchBytes, timed when a harness asked for it (MeasureInto).
func fetch(ctx context.Context, b storage.Bucket, f fileEntry, errorf func(string, ...any) error, buf []byte) ([]byte, error) {
	timings, started := measuring()
	data, err := fetchBytes(ctx, b, f, errorf, buf)
	timings.addFetch(started, int64(len(data)))
	return data, err
}

// fetchBytes reads a whole file after checking that it still matches its
// offset entry (size and ETag or modification time). The file is read
// into buf[:size] when buf is large enough, else into a new buffer.
func fetchBytes(ctx context.Context, bucket storage.Bucket, file fileEntry, errorf func(string, ...any) error, buf []byte) ([]byte, error) {
	info, err := bucket.Stat(ctx, file.Key)
	if err != nil {
		return nil, errorf("%w", err)
	}
	if now := entryOf(info); !sameFile(file, now) {
		return nil, changed(errorf, file, now)
	}
	rc, err := bucket.Open(ctx, file.Key)
	if err != nil {
		return nil, errorf("%w", err)
	}
	defer rc.Close()
	// Read exactly the recorded size into one buffer of that size, then
	// make sure the file does not go on.
	var data []byte
	if int64(cap(buf)) >= file.Size {
		data = buf[:file.Size]
	} else {
		data = make([]byte, file.Size)
	}
	n, err := io.ReadFull(rc, data)
	if errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, io.EOF) && file.Size > 0 {
		now := file
		now.Size = int64(n)
		return nil, changed(errorf, file, now)
	}
	if err != nil {
		return nil, errorf("read %s: %w", file.Key, err)
	}
	var more [1]byte
	if m, _ := io.ReadFull(rc, more[:]); m > 0 {
		now := file
		now.Size = file.Size + 1 // at least
		return nil, changed(errorf, file, now)
	}
	return data, nil
}

// decodeSkipping runs decode on data. On a decode error it applies the
// bad-record policy: by default the error is returned as a *BadRecordError;
// with SkipBadRecords the bad line is blanked and decode runs again on the
// whole file. header says the first line of the file is a header (CSV),
// whose errors are never skipped. Errors that are not about one record
// (no line number, or a new column under FailOnNewColumns) are never
// skipped either.
func decodeSkipping(key string, data []byte, header bool, cfg config, decode func([]byte) error) error {
	for {
		err := decode(data)
		if err == nil {
			return nil
		}
		bad := &BadRecordError{File: key, Err: err}
		var de *format.DecodeError
		if errors.As(err, &de) {
			bad.Line = de.Line
		}
		if !cfg.skipsRecords() || bad.Line <= 0 || errors.Is(err, row.ErrNewColumn) || (header && bad.Line == firstLine(data)) {
			return bad
		}
		var ok bool
		if data, ok = blankLine(data, bad.Line); !ok {
			return bad
		}
		if cfg.onSkip != nil {
			cfg.onSkip(bad)
		}
	}
}

// changed is the error for a file that differs from what its offset entry
// recorded.
func changed(errorf func(string, ...any) error, was, now fileEntry) error {
	return errorf("file %s changed after it was planned (was size %d etag %q mtime %v, now size %d etag %q mtime %v): files must be immutable once visible",
		was.Key, was.Size, was.ETag, was.ModTime, now.Size, now.ETag, now.ModTime)
}

func decodeAll[T any](codec format.Codec[T], data []byte) ([]T, error) {
	var rows []T
	for row, err := range codec.Decode(bytes.NewReader(data)) {
		if err != nil {
			return nil, err
		}
		rows = append(rows, row)
	}
	return rows, nil
}

// firstLine returns the 1-based number of the first non-blank line.
func firstLine(data []byte) int {
	n := 1
	for l := range bytes.Lines(data) {
		if len(bytes.TrimSpace(l)) > 0 {
			return n
		}
		n++
	}
	return 0
}

// blankLine returns data with the content of line n (1-based) removed and
// its newline kept, so that later lines keep their numbers. It reports false
// if the line does not exist or is already blank (no progress possible).
func blankLine(data []byte, n int) ([]byte, bool) {
	start := 0
	for i := 1; i < n; i++ {
		j := bytes.IndexByte(data[start:], '\n')
		if j < 0 {
			return nil, false
		}
		start += j + 1
	}
	end := len(data)
	if j := bytes.IndexByte(data[start:], '\n'); j >= 0 {
		end = start + j
	}
	if len(bytes.TrimSpace(data[start:end])) == 0 {
		return nil, false
	}
	out := make([]byte, 0, len(data)-(end-start))
	out = append(out, data[:start]...)
	return append(out, data[end:]...), true
}
